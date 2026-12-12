"""
Test helpers: backends that accept the per-task policy fields, and
run_tasks(), which runs enqueued tasks inside a test.

Django's ImmediateBackend and DummyBackend build the stock Task, so on Django
6.1 and on the 5.2 backport a module that declares ``@task(max_attempts=5)``
fails to import under test settings that point TASKS at either of them:
``TypeError: Task.__init__() got an unexpected keyword argument``. These
subclasses build django_ox.tasks.PolicyTask instead and hold its fields to
the same validation OxBackend does, so the module imports, and an invalid
value fails the same way it would in production.

They are import-compatible test doubles, not retry or timeout simulators.
ImmediateBackend runs each enqueued task once, on the caller's thread, and
DummyBackend never runs it; neither retries, calls a backoff or enforces a
timeout. The first time each task that declares any of the three fields is
enqueued, the backend logs one WARNING saying so. Test the policy itself
against a real worker.

Both accept task metadata and hold it to the rules OxBackend does, and both
return OxTaskResult. DummyBackend stores a task's metadata as enqueued.
ImmediateBackend gives the task an OxTaskContext whose metadata and save
methods work, in memory: a save keeps the value, and the end of the attempt
keeps what the task left if it is valid, else logs task_metadata_unsaved and
keeps the last value the task saved, or the one it was enqueued with.
Metadata never decides the outcome there either. Neither has a lease, so
TaskLeaseLost never happens, and neither refuses a save inside the task's
own transaction.

Use them in test settings::

    TASKS = {"default": {"BACKEND": "django_ox.testing.ImmediateBackend"}}

run_tasks() is for test settings that keep OxBackend. It runs what the test
enqueued the way a worker runs it, on the test's own thread and connection,
so it works inside a TestCase's transaction; its docstring says what it
does and does not reproduce.

assert_task_count() is a read-only assertion against the OxTask table
itself, for either kind of test: whether a task is still queued, or ran and
left its row behind.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping, Sequence
from copy import deepcopy
from threading import Lock
from traceback import format_exception
from typing import Any

from django.core.exceptions import ImproperlyConfigured
from django.utils import timezone
from django.utils.crypto import get_random_string

from .compat import (
    DEFAULT_TASK_BACKEND_ALIAS,
    Task,
    TaskError,
    TaskResult,
    TaskResultStatus,
    normalize_json,
    task_enqueued,
    task_finished,
    task_started,
)
from .compat import DummyBackend as _StockDummyBackend
from .compat import ImmediateBackend as _StockImmediateBackend
from .metadata import (
    DEFAULT_MAX_BYTES,
    EMPTY_TEXT,
    MAX_BYTES_LIMIT,
    CleanMetadata,
    OxTaskResult,
    bind_context,
    clean_metadata,
    copy_normalized,
    is_too_large,
    max_bytes_problem,
)
from .tasks import PolicyTask, clean_task_metadata, task_policy, validate_policy

__all__ = ["DummyBackend", "ImmediateBackend", "assert_task_count", "run_tasks"]

logger = logging.getLogger("django_ox")


class _PolicyTolerant:
    """
    What the two test backends share: PolicyTask, its validation, and one
    warning per policy-bearing task that the policy is not enforced here.
    """

    task_class: type[Task[..., Any]] = PolicyTask
    supports_metadata = True
    alias: str
    options: dict[str, Any]
    #: What this backend does with a task instead, for the warning.
    runs = ""

    def __init__(self, alias: str, params: dict[str, Any]) -> None:
        super().__init__(alias, params)  # type: ignore[call-arg]
        self._warned: set[str] = set()
        self._warned_lock = Lock()

    def validate_task(self, task: Task[..., Any]) -> None:
        super().validate_task(task)  # type: ignore[misc]
        validate_policy(task)
        if isinstance(task, PolicyTask):
            # As OxBackend.validate_task: a refused limit is not this check's
            # to raise, and every enqueue refuses it.
            option = self.options.get("METADATA_MAX_BYTES", DEFAULT_MAX_BYTES)
            limit = MAX_BYTES_LIMIT if max_bytes_problem(option) else option
            clean_task_metadata(task, limit)

    @property
    def metadata_max_bytes(self) -> int:
        """OPTIONS['METADATA_MAX_BYTES'], read and refused as OxBackend does."""
        option = self.options.get("METADATA_MAX_BYTES", DEFAULT_MAX_BYTES)
        problem = max_bytes_problem(option)
        if problem is not None:
            raise ImproperlyConfigured(problem)
        return int(option)

    def _new_result(self, task: Task[..., Any], args: Any, kwargs: Any) -> Any:
        """
        A READY OxTaskResult for one call, as the stock backends build one.
        Its metadata is the value clean_metadata() built for this call, which
        nothing else holds, so the result owns it as it is.
        """
        result = OxTaskResult(
            task=task,
            id=get_random_string(32),
            status=TaskResultStatus.READY,
            enqueued_at=None,
            started_at=None,
            last_attempted_at=None,
            finished_at=None,
            args=args,
            kwargs=kwargs,
            backend=self.alias,
            errors=[],
            worker_ids=[],
        )
        cleaned = clean_task_metadata(task, self.metadata_max_bytes)
        object.__setattr__(result, "metadata", cleaned.value)
        return result

    def _warn_inert(self, task: Task[..., Any]) -> None:
        declared = {
            name: value
            for name, value in zip(
                ("max_attempts", "backoff", "timeout"), task_policy(task), strict=True
            )
            if value is not None
        }
        if not declared:
            return
        with self._warned_lock:
            if task.module_path in self._warned:
                return
            self._warned.add(task.module_path)
        logger.warning(
            "Task %s declares %s, which the %r backend (%s) does not enforce: "
            "it %s, with no retry, no backoff and no timeout. Test that policy "
            "against a real worker.",
            task.module_path,
            ", ".join(sorted(declared)),
            self.alias,
            type(self).__qualname__,
            self.runs,
            extra={
                "event": "task_policy_inert",
                "task_path": task.module_path,
                "backend": self.alias,
                "declared": sorted(declared),
            },
        )


class _InMemoryMetadata:
    """
    ImmediateBackend's link between a task's context and its result: the
    same checks a worker's save makes, with nothing to write to. A save
    keeps the value; there is no lease to lose and no transaction to refuse.
    """

    def __init__(
        self, backend: ImmediateBackend, task_result: Any, kept: CleanMetadata
    ) -> None:
        self.backend = backend
        self.task_result = task_result
        #: What the result keeps if the task leaves nothing better: the value
        #: it was enqueued with, then each value the task saves.
        self.kept = kept
        self.closed = False
        self.context = bind_context(task_result, self)

    def prepare(self, metadata: object) -> CleanMetadata | None:
        if self.closed:
            raise RuntimeError(
                "save_metadata() was called after the attempt its context "
                "belongs to ended. A context can save only while its own "
                "attempt runs."
            )
        cleaned = clean_metadata(metadata, max_bytes=self.backend.metadata_max_bytes)
        return None if cleaned.text == self.kept.text else cleaned

    def write(self, cleaned: CleanMetadata) -> None:
        self.kept = cleaned

    def finish(self) -> None:
        """
        Keep what the task left, as a worker's end-of-attempt save would, or
        log why it cannot and keep the last value that could be kept. The
        result reads what was kept, and the outcome is the body's either way.
        """
        self.closed = True
        try:
            self.kept = clean_metadata(
                self.context.metadata, max_bytes=self.backend.metadata_max_bytes
            )
        except Exception as exc:
            task = self.task_result.task
            logger.error(
                "Task %s left metadata the %r backend could not keep (%s); the "
                "result keeps the last value the task saved, or the one it was "
                "enqueued with",
                task.module_path,
                self.backend.alias,
                exc,
                extra={
                    "event": "task_metadata_unsaved",
                    "task_path": task.module_path,
                    "backend": self.backend.alias,
                    "reason": "too_large" if is_too_large(exc) else "invalid",
                },
            )
        object.__setattr__(
            self.task_result, "metadata", copy_normalized(self.kept.value)
        )


def _enqueued_with(task_result: Any) -> CleanMetadata:
    """
    The metadata a result was enqueued with, cleaned. enqueue() built the
    result from a cleaned value, so only a result made some other way can
    hold one the rules refuse, and that reads as empty: as on a worker, it
    is no reason to fail the task.
    """
    try:
        return clean_metadata(task_result.metadata, max_bytes=MAX_BYTES_LIMIT)
    except (TypeError, ValueError):
        return CleanMetadata(value={}, text=EMPTY_TEXT)


class ImmediateBackend(_PolicyTolerant, _StockImmediateBackend):
    """
    Django's ImmediateBackend, building PolicyTask; runs each task once.

    Results are OxTaskResult, and a takes_context task gets an
    OxTaskContext whose metadata saves in memory; see the module docstring.
    """

    runs = "runs each task once, on the caller's thread"

    def enqueue(self, task: Task[..., Any], args: Any, kwargs: Any) -> Any:
        self._warn_inert(task)
        self.validate_task(task)
        task_result = self._new_result(task, args, kwargs)
        self._execute_task(task_result)
        return task_result

    def _execute_task(self, task_result: Any) -> None:
        """
        The stock ImmediateBackend's execution, with an OxTaskContext for a
        takes_context task and its metadata kept when the call ends, before
        task_finished.

        The metadata the task was enqueued with is read first, before any
        receiver sees the result. A task_enqueued or task_started receiver
        can change that dict, and what it leaves is the task's to keep or
        not; it never decides whether the task runs.
        """
        task = task_result.task
        enqueued_with = _enqueued_with(task_result) if task.takes_context else None

        object.__setattr__(task_result, "enqueued_at", timezone.now())
        task_enqueued.send(type(self), task_result=task_result)

        task_start_time = timezone.now()
        object.__setattr__(task_result, "status", TaskResultStatus.RUNNING)
        object.__setattr__(task_result, "started_at", task_start_time)
        object.__setattr__(task_result, "last_attempted_at", task_start_time)
        task_result.worker_ids.append(self.worker_id)
        task_started.send(sender=type(self), task_result=task_result)

        try:
            if enqueued_with is not None:
                handle = _InMemoryMetadata(self, task_result, enqueued_with)
                try:
                    raw_return_value = task.call(
                        handle.context, *task_result.args, **task_result.kwargs
                    )
                finally:
                    handle.finish()
            else:
                raw_return_value = task.call(*task_result.args, **task_result.kwargs)

            object.__setattr__(
                task_result, "_return_value", normalize_json(raw_return_value)
            )
        except KeyboardInterrupt:
            # If the user tried to terminate, let them.
            raise
        except BaseException as e:
            object.__setattr__(task_result, "finished_at", timezone.now())
            exception_type = type(e)
            task_result.errors.append(
                TaskError(
                    exception_class_path=(
                        f"{exception_type.__module__}.{exception_type.__qualname__}"
                    ),
                    traceback="".join(format_exception(e)),
                )
            )
            object.__setattr__(task_result, "status", TaskResultStatus.FAILED)
            task_finished.send(type(self), task_result=task_result)
        else:
            object.__setattr__(task_result, "finished_at", timezone.now())
            object.__setattr__(task_result, "status", TaskResultStatus.SUCCESSFUL)
            task_finished.send(type(self), task_result=task_result)


class DummyBackend(_PolicyTolerant, _StockDummyBackend):
    """
    Django's DummyBackend, building PolicyTask; never runs a task. Results
    are OxTaskResult and carry the task's metadata as enqueued.
    """

    runs = "stores each task without running it"

    def enqueue(self, task: Task[..., Any], args: Any, kwargs: Any) -> Any:
        self._warn_inert(task)
        self.validate_task(task)
        result = self._new_result(task, args, kwargs)
        store = getattr(self, "_store_result", None)
        if store is not None:
            store(result)
        else:
            # The backport's DummyBackend stores inline, with no helper.
            object.__setattr__(result, "enqueued_at", timezone.now())
            self.results.append(result)
            task_enqueued.send(type(self), task_result=result)
        # Copied, as the stock backend copies, so the caller's result and the
        # stored one do not share state.
        return deepcopy(result)


def run_tasks(
    *,
    backend: str = DEFAULT_TASK_BACKEND_ALIAS,
    queues: list[str] | None = None,
    max_tasks: int | None = None,
    raise_failures: bool = False,
) -> list[TaskResult[..., Any]]:
    """
    Run the tasks waiting on an OxBackend as its worker would, on the
    caller's thread and database connections, and return one TaskResult per
    attempt, in the order the attempts ran.

    The backend's worker class, WORKER_CLASS or Worker, claims each task
    with its own claim_one() and runs it with its own execute(inline=True).
    So a task runs only when a worker would claim it: READY, due by
    timezone.now(), on the worker's queues, and passed by any claim filter
    or rate limit. A row whose run_after is later, a retry whose backoff has
    not elapsed, and a WAITING, RUNNING or finished row are left as they
    are. Tasks enqueued while the call runs are run by it too. Each result
    is its attempt's recorded state, so a task retried within the call
    appears once per attempt.

    `queues` narrows the claim as it narrows a worker's; None, the default,
    claims what the backend's worker claims. `max_tasks` is the most
    attempts to make; the call then returns, whatever is left. With None it
    goes on until a claim finds nothing, up to 1000 attempts, and raises
    RuntimeError if those ran and the worker's candidate query still finds
    a due READY row. That query does not claim, so a row the claim would
    refuse, one a workflow gates or a rate limit holds, counts. With
    `raise_failures` True, an attempt whose task body failed, retried or
    not, has its exception raised once the failure is recorded and its
    callbacks have run, and the call stops there.

    Inside an atomic block, which every TestCase is, each task body runs in
    a savepoint on every database the caller holds in one. A body that
    raises keeps what it wrote there, as a worker's autocommit connection
    would, unless a database error left the transaction unable to go on:
    then its writes on that database are rolled back, and the failure is
    recorded after them. A body that returns in that state is recorded as
    failed, not as a success. The transaction.on_commit() callbacks the
    attempt registered there run when the body is done, in place of a
    worker's commit, and those the outcome registered run after it. Each
    runs in a savepoint of its own, rolled back if it raises, so what it
    wrote goes and an error it meets, a database error included, leaves the
    caller's transaction usable; one that returns with its transaction
    marked for rollback is rolled back too and counts as failing. A failing
    callback from the body fails an attempt that had succeeded; one from
    the outcome is raised from here, the outcome kept. The caller's own
    pending callbacks are left alone. Outside an atomic block none of this
    applies, which is the worker's own behaviour.

    Timeouts are not enforced: a task runs to the end, deadline() and
    remaining() return None inside it, and each task path under a timeout is
    logged as run_tasks_timeout_inert once per call. Nothing bounds how long
    a task or a callback runs.

    Raises RuntimeError when called inside a running task, or from a
    callback or signal receiver a run_tasks() call runs, when the caller's
    connection to the worker's database is outside an atomic block and
    another thread's connection holds a TestCase transaction on the same
    database alias, and when the caller's pending commit callbacks were
    changed during an attempt by something other than on_commit() and a
    savepoint rollback, so the attempt's own can no longer be told from
    them; TransactionManagementError when a transaction on one of the caller's
    connections is already broken, and, before each claim, when the
    connection to the worker's database is out of autocommit with no atomic
    block open, or inside an atomic block opened with autocommit off
    (nothing is claimed; commit or roll back and turn autocommit back on;
    wrap the call in transaction.atomic() with autocommit on to share a
    transaction);
    ImproperlyConfigured for a backend that is not an OxBackend; TypeError
    or ValueError for an invalid argument. A
    KeyboardInterrupt or SystemExit reaches the caller with nothing
    recorded: raised by a task body, with the attempt's writes rolled back;
    raised by a commit callback the body registered, with the body's writes
    already kept, since its savepoint was released before the callbacks
    ran. An attempt whose task no longer imports is recorded as a worker
    records it, and the ImportError is then raised, since no TaskResult can
    be built for it.
    """
    if not isinstance(backend, str):
        raise TypeError(f"run_tasks() backend must be a TASKS alias, got {backend!r}.")
    if queues is not None:
        if isinstance(queues, (str, bytes)):
            raise TypeError(
                f"run_tasks() queues must be a list of queue names, not a single "
                f"string ({queues!r})."
            )
        try:
            names = list(queues)
        except TypeError:
            raise TypeError(
                f"run_tasks() queues must be a list of queue names, got {queues!r}."
            ) from None
        if not all(isinstance(name, str) for name in names):
            raise TypeError(
                f"run_tasks() queues must be a list of queue names, got {queues!r}."
            )
        queues = names
    if max_tasks is not None:
        if isinstance(max_tasks, bool) or not isinstance(max_tasks, int):
            raise TypeError(
                f"run_tasks() max_tasks must be a whole number or None, got "
                f"{max_tasks!r}."
            )
        if max_tasks < 0:
            raise ValueError(
                f"run_tasks() max_tasks must be 0 or more, got {max_tasks!r}."
            )
    if not isinstance(raise_failures, bool):
        raise TypeError(
            f"run_tasks() raise_failures must be True or False, got {raise_failures!r}."
        )
    # Imported here, not at the top: this module is named in TASKS settings,
    # and the worker imports the models.
    from ._run_tasks import drain

    return drain(
        backend=backend,
        queues=queues,
        max_tasks=max_tasks,
        raise_failures=raise_failures,
    )


def _json_round_trip(label: str, value: Any) -> Any:
    try:
        return json.loads(json.dumps(value))
    except TypeError as exc:
        raise TypeError(
            f"assert_task_count() {label} must be values a standard JSON round "
            f"trip preserves ({exc}); supply the task's stored JSON "
            f"representation instead."
        ) from exc


def assert_task_count(
    *,
    path: str,
    queue: str,
    count: int,
    backend: str = DEFAULT_TASK_BACKEND_ALIAS,
    args: Sequence[Any] = (),
    kwargs: Mapping[str, Any] | None = None,
) -> None:
    """
    Assert that exactly `count` OxTask rows in `backend`'s `queue` have
    `path` as their stored task path and match `args` and `kwargs`.

    This reads database rows on the alias OxTask writes to, not a separate
    enqueue record: a task whose enqueue was rolled back is not counted,
    and the count includes a row that has since run, retried or finished,
    since its path, args and kwargs are unchanged by running. Narrow with
    `run_tasks(queues=...)` or a status check first if only queued work
    should count.

    `args` and `kwargs` are compared with the JSON values stored on the
    row, using Python equality: a tuple in `args` matches a stored list,
    and `True` equals `1`. A value JSON does not represent directly is
    rejected with `TypeError` rather than silently miscompared: a raw
    `datetime`, `UUID` or `Decimal`, and also `bytes` or a `range`, which
    `enqueue()` accepts and stores as a string and a list. Pass that
    value's stored JSON representation (a string, an int or a plain list
    or dict) instead.

    Raises `AssertionError`, naming `backend`, `queue`, `path`, the
    normalised `args` and `kwargs`, and the expected and observed counts,
    when the observed count differs.
    """
    if not isinstance(path, str):
        raise TypeError(f"assert_task_count() path must be a string, got {path!r}.")
    if not isinstance(queue, str):
        raise TypeError(f"assert_task_count() queue must be a string, got {queue!r}.")
    if not isinstance(backend, str):
        raise TypeError(
            f"assert_task_count() backend must be a string, got {backend!r}."
        )
    if isinstance(count, bool) or not isinstance(count, int):
        raise TypeError(
            f"assert_task_count() count must be a whole number, got {count!r}."
        )
    if count < 0:
        raise ValueError(f"assert_task_count() count must be 0 or more, got {count!r}.")

    want_args = _json_round_trip("args", list(args))
    want_kwargs = _json_round_trip("kwargs", dict(kwargs) if kwargs else {})

    # Imported here, not at the top: this module is named in TASKS settings,
    # and the worker imports the models.
    from django.db import router

    from .models import OxTask

    # Read where enqueue() writes, as every other django-ox read is. Under a
    # router that sends reads to a replica, or to a test mirror of one, the
    # read alias does not see a row a test has just enqueued in its own
    # transaction.
    rows = OxTask.objects.using(router.db_for_write(OxTask)).filter(
        backend_name=backend, queue_name=queue, task_path=path
    )
    observed = sum(
        1 for row in rows if row.args == want_args and row.kwargs == want_kwargs
    )
    if observed != count:
        raise AssertionError(
            f"expected {count} task(s) matching backend={backend!r} "
            f"queue={queue!r} path={path!r} args={want_args!r} "
            f"kwargs={want_kwargs!r}, found {observed} (of {rows.count()} row(s) "
            f"stored for that path in that backend and queue)"
        )
