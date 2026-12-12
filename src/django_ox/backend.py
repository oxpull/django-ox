from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, NamedTuple, cast

from django.apps import apps
from django.conf import settings
from django.core import checks
from django.core.exceptions import ImproperlyConfigured, ValidationError
from django.db import connections, router, transaction
from django.utils import timezone

from .compat import (
    BaseTaskBackend,
    Task,
    TaskResult,
    TaskResultDoesNotExist,
    normalize_json,
    task_enqueued,
)
from .metadata import (
    DEFAULT_MAX_BYTES,
    MAX_BYTES_LIMIT,
    CleanMetadata,
    max_bytes_problem,
)
from .tasks import (
    MAX_ATTEMPTS_LIMIT,
    PolicyTask,
    clean_task_metadata,
    task_policy,
    validate_policy,
)

if TYPE_CHECKING:
    from datetime import datetime

    from .models import OxTask

# The most rows one INSERT of enqueue_many() carries; see django_ox.bulk for
# the reasoning, and _rows_per_insert() for a task that carries metadata.
INSERT_CHUNK_SIZE = 1000

#: The most bytes of metadata one INSERT of enqueue_many() may send, counted
#: at _WIRE_BYTES_PER_BYTE for each byte of the compact text. It is the most
#: one value may take, MAX_BYTES_LIMIT, so a bulk INSERT never sends more
#: metadata than one enqueue() of the largest value the option admits.
_METADATA_BYTES_PER_INSERT = MAX_BYTES_LIMIT

#: How many bytes of SQL one byte of the compact text can become, rounded up.
#: Django writes JSON with ensure_ascii and spaced separators, so a two-byte
#: character is sent as a six-byte escape, and MySQL's drivers escape the
#: backslash, and every quote, again: "é" goes out as \\u00e9, seven bytes for
#: two, and four-byte characters likewise. PostgreSQL and SQLite take the
#: escaped JSON without the second escaping.
_WIRE_BYTES_PER_BYTE = 4

#: What every row adds besides its metadata, for the same sum.
_ROW_BYTES = 1024

#: The largest budget each database stored for MAX_ATTEMPTS before the option
#: was validated, by connection vendor. 1.4.0 converted the option with int()
#: and wrote whatever came out into a PositiveSmallIntegerField: a signed
#: smallint on PostgreSQL, a smallint UNSIGNED on MySQL, and on SQLite an
#: INTEGER with no upper bound short of the signed 64 bits sqlite3 itself
#: refuses to pass. Above these every enqueue failed at the INSERT, so there is
#: no working configuration to keep. A vendor not listed has no known ceiling,
#: and its budgets above MAX_ATTEMPTS_LIMIT are deprecated rather than refused.
_STORED_UP_TO = {"postgresql": 32767, "mysql": 65535, "sqlite": 2**63 - 1}
_VENDOR_NAMES = {"postgresql": "PostgreSQL", "mysql": "MySQL", "sqlite": "SQLite"}

_MAX_ATTEMPTS_WANTED = f"an integer from 1 to {MAX_ATTEMPTS_LIMIT} that is not a bool"


class _MaxAttempts(NamedTuple):
    """What OPTIONS['MAX_ATTEMPTS'] gives a row, and what check() says of it."""

    budget: int
    #: django_ox.E011: a value no row could ever store. Refused on use.
    error: str | None = None
    #: django_ox.W004: a value 1.4.0 converted and ran. Still used as it was.
    deprecation: str | None = None


def _max_attempts_option(value: object, vendor: Callable[[], str]) -> _MaxAttempts:
    """
    Sort OPTIONS['MAX_ATTEMPTS'] into valid, deprecated and refused.

    The rule for new code is the task field's: an int from 1 to
    MAX_ATTEMPTS_LIMIT that is not a bool. The option is older than that
    rule. 1.4.0 passed it through int(), so a string from an environment
    variable, a float, a bool, zero and, on SQLite and MySQL, a budget above
    32767 all ran, each with a behaviour someone may depend on. Those keep
    the conversion and draw a deprecation warning, as the stability policy
    requires of a change a minor release makes. Only what never worked is
    refused now: a value int() cannot convert, which stopped the backend
    being built at all, a negative budget, which no column stores, and a
    budget above what the database the rows are written to stores.

    ``vendor`` is called only for a budget above MAX_ATTEMPTS_LIMIT, the one
    bucket that depends on the database, so a valid value never touches the
    router.
    """
    where = "OPTIONS['MAX_ATTEMPTS']"
    if (
        isinstance(value, int)
        and not isinstance(value, bool)
        and 1 <= value <= MAX_ATTEMPTS_LIMIT
    ):
        return _MaxAttempts(value)
    try:
        # The conversion 1.4.0 applied, whatever the type: the deprecated
        # values keep exactly the budget they had.
        budget = int(value)  # type: ignore[call-overload]
    except (TypeError, ValueError, ArithmeticError):
        return _MaxAttempts(
            0,
            error=(
                f"{where} must be {_MAX_ATTEMPTS_WANTED}, got {value!r}, which "
                "int() cannot convert."
            ),
        )
    if budget < 0:
        return _MaxAttempts(
            0,
            error=(
                f"{where} must be {_MAX_ATTEMPTS_WANTED}, got {value!r}. No "
                "database stores a negative budget, so every enqueue would fail."
            ),
        )
    sentences = [
        f"{where} is {value!r}"
        + ("" if type(value) is int else f", which int() converts to {budget}")
        + "."
    ]
    if budget == 0:
        sentences.append("A budget of 0 gives each task one attempt, as 1 does.")
    elif budget > MAX_ATTEMPTS_LIMIT:
        database = vendor()
        ceiling = _STORED_UP_TO.get(database)
        if ceiling is not None and budget > ceiling:
            return _MaxAttempts(
                0,
                error=(
                    f"{where} must be {_MAX_ATTEMPTS_WANTED}, got {value!r}. "
                    f"The max_attempts column holds at most {ceiling} on "
                    f"{_VENDOR_NAMES[database]}, so every enqueue would fail."
                ),
            )
        sentences.append(
            f"A budget above {MAX_ATTEMPTS_LIMIT} is more than the max_attempts "
            "column holds on PostgreSQL."
        )
    sentences.append(
        "This is deprecated, and a future major release will refuse it: set "
        f"MAX_ATTEMPTS to {_MAX_ATTEMPTS_WANTED}."
    )
    return _MaxAttempts(budget, deprecation=" ".join(sentences))


def _rows_per_insert(cleaned: CleanMetadata) -> int:
    """
    How many rows one INSERT of enqueue_many() carries, given the metadata
    every row of the call carries.

    INSERT_CHUNK_SIZE, unless that many copies of the metadata, counted at
    their worst-case escaping, would send more than
    _METADATA_BYTES_PER_INSERT. MySQL refuses a statement larger than its
    max_allowed_packet, 64 MiB by default, and drops the connection; a
    thousand rows of accented text at the default METADATA_MAX_BYTES would
    come to some 230 MB. PostgreSQL refuses a statement past 1 GB, and
    SQLite binds each value as a parameter. A value too large for two rows
    in the budget goes one row at a time, which is what one enqueue() of it
    sends.
    """
    if cleaned.empty:
        return INSERT_CHUNK_SIZE
    text = cleaned.text
    size = len(text) if text.isascii() else len(text.encode("utf-8"))
    per_row = _WIRE_BYTES_PER_BYTE * size + _ROW_BYTES
    return max(1, min(INSERT_CHUNK_SIZE, _METADATA_BYTES_PER_INSERT // per_row))


class OxBackend(BaseTaskBackend):
    """
    Database-backed task backend.

    enqueue() is a plain INSERT on the connection OxTask routes to, so it
    participates in a caller's transaction on that same connection: a task
    enqueued inside transaction.atomic() becomes visible to workers only if
    the transaction commits, and is discarded on rollback. This is the
    durability guarantee; transaction.on_commit() is not needed with this
    backend.

    On the default single-database setup that connection is the default one,
    which is the case the guarantee is usually described in. Under a router
    that sends OxTask elsewhere it is that database, and a caller whose own
    rows are written on a different connection gets two transactions rather
    than one.

    Tasks are built as django_ox.tasks.PolicyTask, which adds max_attempts,
    backoff and timeout to the stock fields. A plain Task is accepted as well,
    which is what arrives when a task declared on another backend is rebound
    here with .using(backend=...), and it inherits all three.

    A PolicyTask also carries metadata, which the INSERT stores with the row;
    django_ox.metadata describes the feature. There is no backend method to
    save metadata: only the attempt running a task writes it after enqueue.
    """

    supports_defer = True
    supports_async_task = True
    supports_get_result = True
    supports_priority = True
    supports_metadata = True
    task_class = PolicyTask

    def __init__(self, alias: str, params: dict[str, Any]) -> None:
        super().__init__(alias, params)
        # Kept as configured, and judged on use rather than here. Django's
        # own tasks check builds every backend in order to call its check(),
        # so a constructor that raised would take django_ox.E011 down with it
        # and leave a traceback where the check message belongs. And whether
        # a budget above 32767 ever worked depends on the database the rows
        # are written to, which a backend built at import time, as @task
        # builds it, must not ask the router about. check() reports the
        # verdict, and max_attempts raises a refusal to every reader, which is
        # enqueue and the worker's startup, so a process started with
        # --skip-checks, or one that embeds a Worker or never runs checks at
        # all, still refuses a value that never worked.
        self._max_attempts_option: object = self.options.get("MAX_ATTEMPTS", 3)
        # Judged on use for the same reasons; django_ox.E012 reports it.
        self._metadata_max_bytes_option: object = self.options.get(
            "METADATA_MAX_BYTES", DEFAULT_MAX_BYTES
        )

    def _max_attempts_verdict(self) -> _MaxAttempts:
        return _max_attempts_option(self._max_attempts_option, self._write_vendor)

    def _write_vendor(self) -> str:
        """The vendor of the database task rows are written to."""
        from .models import OxTask

        return str(connections[router.db_for_write(OxTask)].vendor)

    @property
    def max_attempts(self) -> int:
        """
        The attempt budget a row gets when its task declares none.

        A deprecated OPTIONS['MAX_ATTEMPTS'] (django_ox.W004) gives the budget
        int() converts it to, as it did in 1.4.0. One that no row could store
        (django_ox.E011) raises ImproperlyConfigured.
        """
        verdict = self._max_attempts_verdict()
        if verdict.error is not None:
            raise ImproperlyConfigured(verdict.error)
        return verdict.budget

    @property
    def metadata_max_bytes(self) -> int:
        """
        The most a task's metadata may take as compact UTF-8 JSON,
        OPTIONS['METADATA_MAX_BYTES']. One that is not a whole number from 1
        to 16777216 (django_ox.E012) raises ImproperlyConfigured.
        """
        problem = max_bytes_problem(self._metadata_max_bytes_option)
        if problem is not None:
            raise ImproperlyConfigured(problem)
        return cast("int", self._metadata_max_bytes_option)

    def validate_task(self, task: Task[..., Any]) -> None:
        """
        Django's checks, then the policy fields, then the metadata.

        Policy is validated here as well as when a PolicyTask is built, so
        that a task rebuilt by dataclasses.replace() and a task from any
        other route is held to the same values. A task that is not a
        PolicyTask declares no policy and carries no metadata, and passes
        those halves unchanged.

        This runs when a task is declared, at import for ``@task``, so it
        does not refuse a METADATA_MAX_BYTES that is itself invalid: that is
        django_ox.E012's to report, and every enqueue refuses it. Metadata
        is then held to the largest limit the option accepts.
        """
        self._validate(task)

    def _validate(self, task: Task[..., Any]) -> CleanMetadata | None:
        """validate_task(), handing back the metadata it cleaned, if any."""
        super().validate_task(task)
        validate_policy(task)
        if not isinstance(task, PolicyTask):
            return None
        limit = (
            MAX_BYTES_LIMIT
            if max_bytes_problem(self._metadata_max_bytes_option)
            else cast("int", self._metadata_max_bytes_option)
        )
        return clean_task_metadata(task, limit)

    def _validate_at_enqueue(self, task: Task[..., Any]) -> CleanMetadata | None:
        """
        Validate ``task`` for an enqueue, and hand back the metadata the
        validation cleaned, so that the row stores it without cleaning it
        again.

        Only this class's own validate_task() can hand it back. One a
        subclass overrides, or one replaced on the class or the instance,
        is called as the hook it is, and the row then cleans the metadata
        for itself.
        """
        if getattr(self.validate_task, "__func__", None) is not _VALIDATE_TASK:
            self.validate_task(task)
            return None
        return self._validate(task)

    def _row[**P, R](
        self,
        task: Task[P, R],
        args: Sequence[Any],
        kwargs: Mapping[str, Any],
        enqueued_at: datetime,
        cleaned: CleanMetadata | None = None,
    ) -> OxTask:
        """
        Build the unsaved row for one call. The single place that decides
        how a call is stored, shared by enqueue() and enqueue_many() so the
        two write the same payload and the worker reads one format.

        max_attempts is the task's own when it declares one and the
        backend's otherwise. It is the only policy field that is stored:
        the worker and the reaper decide on the column, so it is fixed for
        this row from here on. The backend's value is read either way, so a
        backend whose MAX_ATTEMPTS is refused (django_ox.E011) refuses every
        enqueue rather than only those that would have inherited it.

        Metadata is stored cleaned, and empty metadata as NULL, the one form
        empty takes in the column. METADATA_MAX_BYTES is read the same way
        as MAX_ATTEMPTS, so one that is refused (django_ox.E012) refuses
        every enqueue.

        ``cleaned`` is the task's metadata as _validate_at_enqueue() cleaned
        it for this same enqueue. Given it, the row stores it as it is, so one
        enqueue cleans once and a bulk enqueue cleans once for all its
        rows, which then share the one cleaned dict. Without it the row
        cleans the metadata itself.
        """
        from .models import OxTask

        inherited = self.max_attempts
        limit = self.metadata_max_bytes
        declared, _, _ = task_policy(task)
        metadata = cleaned if cleaned is not None else clean_task_metadata(task, limit)
        return OxTask(
            task_path=task.module_path,
            args=normalize_json(args),
            kwargs=normalize_json(kwargs),
            queue_name=task.queue_name,
            priority=task.priority,
            takes_context=task.takes_context,
            backend_name=self.alias,
            run_after=task.run_after,
            max_attempts=inherited if declared is None else declared,
            metadata=None if metadata.empty else metadata.value,
            enqueued_at=enqueued_at,
        )

    def enqueue[**P, R](
        self, task: Task[P, R], args: list[Any], kwargs: dict[str, Any]
    ) -> TaskResult[P, R]:
        cleaned = self._validate_at_enqueue(task)

        db_task = self._row(task, args, kwargs, timezone.now(), cleaned)
        db_task.save(force_insert=True)

        from .results import task_result_from_db

        task_result = cast("TaskResult[P, R]", task_result_from_db(db_task, task=task))
        # send_robust, for the same reason as the worker's lifecycle signals
        # and one of its own: the row is already saved when this fires, so a
        # receiver has no enqueue left to veto. Letting its exception out of
        # enqueue() would report a failure over a task that exists, and a
        # caller who retries on that creates a second one. Receiver exceptions
        # are logged on the django.dispatch logger, not this package's.
        #
        # Inside an outer transaction.atomic() the row is committed with that
        # block rather than before this line; the reasoning holds either way,
        # because the caller's own rollback is what undoes the task.
        task_enqueued.send_robust(type(self), task_result=task_result)
        return task_result

    def enqueue_many[**P, R](
        self,
        task: Task[P, R],
        calls: Iterable[tuple[Sequence[Any], Mapping[str, Any]]],
    ) -> list[TaskResult[P, R]]:
        """
        Insert one row per (args, kwargs) pair with bulk_create, in input
        order, inside one transaction. django_ox.bulk.enqueue_many is the
        public entry point and documents the contract; this is the insert.

        Validation and serialisation happen before the first write, so an
        InvalidTask or a serialiser TypeError leaves the table untouched.
        Primary keys are generated client-side, so the results are built
        from the objects handed to bulk_create without a read back.

        Every row carries the same metadata, cleaned once for the call, so
        its size is known before the first INSERT, and _rows_per_insert()
        sizes the INSERTs by it. A task without metadata is written
        INSERT_CHUNK_SIZE rows at a time, as before metadata existed.
        """
        from .models import OxTask
        from .results import task_result_from_db

        cleaned = self._validate_at_enqueue(task)
        if cleaned is None:
            # A validate_task() of a subclass's own hands nothing back.
            cleaned = clean_task_metadata(task, self.metadata_max_bytes)
        enqueued_at = timezone.now()
        rows = [
            self._row(task, args, kwargs, enqueued_at, cleaned)
            for args, kwargs in calls
        ]

        # Pinned to the alias the rows are written through, so the block and
        # the INSERTs share one connection. An unpinned atomic() opens on the
        # default connection while bulk_create routes itself, which under a
        # router guards a connection the INSERTs never touch.
        alias = router.db_for_write(OxTask)
        with transaction.atomic(using=alias):
            OxTask.objects.using(alias).bulk_create(
                rows, batch_size=_rows_per_insert(cleaned)
            )

        results = [
            cast("TaskResult[P, R]", task_result_from_db(row, task=task))
            for row in rows
        ]
        for task_result in results:
            task_enqueued.send_robust(type(self), task_result=task_result)
        return results

    def get_result(self, result_id: str) -> TaskResult[..., Any]:
        from .models import OxTask
        from .results import task_result_from_db

        # Read on the alias the row was written to. Under a router that
        # sends reads to a replica, a result asked for just after enqueue
        # would be one the replica has not got yet, and the caller would be
        # told its task does not exist.
        alias = router.db_for_write(OxTask)
        try:
            db_task = OxTask.objects.using(alias).get(id=result_id)
        except (OxTask.DoesNotExist, ValidationError, ValueError) as exc:
            raise TaskResultDoesNotExist(result_id) from exc
        return task_result_from_db(db_task)

    def check(self, **kwargs: Any) -> list[checks.CheckMessage]:
        errors = super().check(**kwargs)
        if not apps.is_installed("django_ox"):
            errors.append(
                checks.Error(
                    "django_ox must be in INSTALLED_APPS to use OxBackend.",
                    hint="Add 'django_ox' to INSTALLED_APPS and run migrations.",
                    id="django_ox.E001",
                )
            )
        from .schedules import (
            schedule_name_collisions,
            schedule_source_from_options,
            schedules_from_options,
        )

        try:
            schedules_from_options(self.options, self.alias)
        except ImproperlyConfigured as exc:
            errors.append(
                checks.Error(
                    str(exc),
                    hint="Fix the SCHEDULES entry of this backend's OPTIONS.",
                    id="django_ox.E002",
                )
            )
        # Only when the project named a source. The default source builds
        # from SCHEDULES and raises the same error E002 has just reported,
        # so running this unconditionally would report every bad schedule
        # twice under two different ids.
        #
        # Built, not merely imported: a source that raises on construction
        # would otherwise start a worker that dispatches nothing and reports
        # nothing.
        try:
            if self.options.get("SCHEDULE_SOURCE"):
                schedule_source_from_options(self.options, self.alias)
        except ImproperlyConfigured as exc:
            errors.append(
                checks.Error(
                    str(exc),
                    hint=(
                        "Fix OPTIONS['SCHEDULE_SOURCE'], or remove it to read "
                        "schedules from OPTIONS['SCHEDULES']."
                    ),
                    id="django_ox.E006",
                )
            )
        # Registered here as well as by the decorator, because a check runs
        # without importing application code and this is the only channel it
        # can see. Registration is idempotent for an identical kind, so a key
        # declared in both channels is not a collision.
        from .registry import kinds_from_options

        try:
            kinds_from_options(self.options, self.alias)
        except ImproperlyConfigured as exc:
            errors.append(
                checks.Error(
                    str(exc),
                    hint="Fix the SCHEDULABLE_TASKS entry of this backend's OPTIONS.",
                    id="django_ox.E007",
                )
            )
        # One database, or the constraint is not a coordination mechanism.
        # A due tick is enqueued once because the task row and the tick row
        # commit or roll back together; two connections cannot do that, and
        # a tick committed without its task is one nothing will run again.
        # The default router sends everything to one database, so this only
        # ever fires on a project that wrote its own.
        from django.db import router

        from .models import OxSchedule, OxScheduleTick, OxTask

        routed = {
            model._meta.object_name: router.db_for_write(model)
            for model in (OxTask, OxScheduleTick, OxSchedule)
        }
        if len(set(routed.values())) > 1:
            errors.append(
                checks.Error(
                    "django-ox models are routed to more than one database: "
                    + ", ".join(
                        f"{name} to {alias!r}" for name, alias in routed.items()
                    )
                    + ".",
                    hint=(
                        "A task row and its schedule tick row must commit in one "
                        "transaction, so they must live on one database. Route "
                        "the django_ox app to a single database."
                    ),
                    id="django_ox.E008",
                )
            )
        # Names that differ only by case are one key to a case-insensitive
        # collation, which is MySQL's default. On MySQL the collision is
        # real and silent, so it is refused; elsewhere it is a portability
        # hazard worth naming, because the same settings deployed against
        # MySQL would starve one of the two schedules.
        from django.db import connections as _connections
        from django.db import router as _router

        from .models import OxScheduleTick as _Tick
        from .schedules import schedule_names_folding_together

        folding = schedule_names_folding_together(self.alias)
        if folding:
            pairs = ", ".join(f"{a!r} and {b!r}" for a, b in folding)
            tick_db = _router.db_for_write(_Tick)
            on_mysql = _connections[tick_db].vendor == "mysql"
            message = (
                f"Schedule names differing only by case: {pairs}. The schedule "
                "tick log decides identity with its column's collation, so on a "
                "case-insensitive one these share a key: their ticks collide and "
                "one schedule stops running."
            )
            hint = "Give each schedule a name that differs by more than case."
            errors.append(
                checks.Error(message, hint=hint, id="django_ox.E009")
                if on_mysql
                else checks.Warning(message, hint=hint, id="django_ox.W002")
            )
        # A tick's identity is (schedule name, tick time), and under
        # USE_TZ=False that time is stored as a naive wall clock. Where the
        # clock goes back, one label covers two instants, so the second is
        # read as a tick already recorded. A cron schedule then fires once
        # rather than twice, which is arguable; an interval loses roughly
        # half its runs for the length of the repeated hour, which is not.
        # Not fixable without changing what the tick log stores, and that
        # table's schema is a published promise.
        if not settings.USE_TZ:
            from .schedules import zone_repeats_an_hour

            if zone_repeats_an_hour():
                errors.append(
                    checks.Warning(
                        f"USE_TZ is off and TIME_ZONE is {settings.TIME_ZONE!r}, "
                        "which puts the clock back once a year. Schedule ticks "
                        "are recorded against the wall clock, so an interval "
                        "schedule loses about half its runs for the length of "
                        "the repeated hour and a cron schedule inside it fires "
                        "once rather than twice.",
                        hint=(
                            "Set USE_TZ = True, or set TIME_ZONE to a zone with "
                            "no daylight-saving transition such as 'UTC'."
                        ),
                        id="django_ox.W001",
                    )
                )
        from .timeouts import lease_timing_problems, task_timeout_problems

        timing_errors, timing_warnings = lease_timing_problems(self.options)
        for problem in timing_errors:
            errors.append(
                checks.Error(
                    problem,
                    hint=(
                        "LOCK_TIMEOUT, BACKOFF_INITIAL and BACKOFF_MAX are each "
                        "a positive, finite number of seconds."
                    ),
                    id="django_ox.E010",
                )
            )
        for problem in timing_warnings:
            errors.append(
                checks.Warning(
                    problem,
                    hint=(
                        "Lower BACKOFF_INITIAL so the first retry waits that "
                        "delay, or raise BACKOFF_MAX to match it."
                    ),
                    id="django_ox.W003",
                )
            )

        verdict = self._max_attempts_verdict()
        if verdict.error is not None:
            errors.append(
                checks.Error(
                    verdict.error,
                    hint=(
                        "MAX_ATTEMPTS is the number of claims a task may take, "
                        "the first included."
                    ),
                    id="django_ox.E011",
                )
            )
        metadata_problem = max_bytes_problem(self._metadata_max_bytes_option)
        if metadata_problem is not None:
            errors.append(
                checks.Error(
                    metadata_problem,
                    hint=(
                        "METADATA_MAX_BYTES is the most a task's metadata may "
                        "take as compact UTF-8 JSON. Remove it to use the "
                        f"default of {DEFAULT_MAX_BYTES}."
                    ),
                    id="django_ox.E012",
                )
            )
        if verdict.deprecation is not None:
            errors.append(
                checks.Warning(
                    verdict.deprecation,
                    hint=(
                        "Until then it works as it did before: each row gets "
                        f"a budget of {verdict.budget}."
                    ),
                    id="django_ox.W004",
                )
            )

        for problem in task_timeout_problems(self.options, self.queues):
            unknown_queue = "is not in QUEUES" in problem
            errors.append(
                checks.Error(
                    problem,
                    hint=(
                        "Name a queue from this backend's QUEUES, or drop the entry."
                        if unknown_queue
                        else "TASK_TIMEOUT, each TASK_TIMEOUTS value and "
                        "TASK_TIMEOUT_GRACE are a positive, finite number of "
                        "seconds, at most a thousand years; the first two may "
                        "also be None, which means no limit."
                    ),
                    id="django_ox.E005" if unknown_queue else "django_ox.E004",
                )
            )
        for name, other_alias in schedule_name_collisions(self.alias):
            errors.append(
                checks.Error(
                    f"Schedule name {name!r} is also defined on the "
                    f"{other_alias!r} backend; tick rows are keyed by name "
                    "alone, so the schedules would suppress each other.",
                    hint="Rename one schedule; names must be unique across backends.",
                    id="django_ox.E003",
                )
            )
        return errors


#: OxBackend's own validate_task, the one _validate_at_enqueue() can ask for
#: the metadata it cleaned. Kept from the class as it was defined, so that a
#: replacement set on the class later is still told apart from it.
_VALIDATE_TASK = OxBackend.validate_task
