"""
The statements one attempt sends, scenario by scenario, as text.

A test session runs a released django-ox 1.10.0 process through every
scenario here, once, on the database and under the settings the session
itself runs on: the released_statements fixture in
tests/test_metadata_mixed_fleet.py. This module captures the same scenarios
from the current code, masks both captures the same way, and says exactly
where the current code may differ from 1.10.0: EXPECTED_DIFFERENCES. A
statement that gains a column, a wider read or a statement more or less is
a difference nobody wrote down, and fails.

No statement is stored in the repository. Both captures come from one
environment, so a Django or driver release that writes a statement another
way changes both alike, and only a change in django-ox tells them apart.

The 1.10.0 process imports this module too (see tests/metadata_fleet.py),
so it imports nothing 1.10.0 lacks.

A scenario is a mode, a task kind, an outcome and a call:

- mode ``worker``: claim_one() and execute() on the calling thread, in
  autocommit, the calls the worker's poll loop and pool thread make. The
  claim and the execution are captured separately.
- mode ``run_tasks``: one run_tasks(max_tasks=1) inside a transaction, as a
  TestCase runs it, captured whole.
- mode ``stuck``: a claim on the calling thread, then an attempt on a thread
  of its own that does not stop within its timeout's grace, so the watchdog
  records it. The claim is captured, and as the execution, the statements
  of the record the watchdog writes for it, on the watchdog's thread. What
  the thread sends once it is released is fenced out, and not compared.
  Outcomes ``retry`` and ``final_failure`` only.
- mode ``locking``: as ``worker``, by a worker with a claim filter that has
  no SQL fragment, LockingClaimWorker. On PostgreSQL that takes the claim
  SELECT ... FOR UPDATE SKIP LOCKED instead of one UPDATE ... RETURNING *;
  elsewhere it is the database's own claim with the filter added.
- kind ``plain``: a task without context. ``context``: a takes_context task
  that never touches metadata. Both ran on 1.10.0. ``reads``: a takes_context
  task that only reads metadata, which 1.10.0 could not run; it is held to
  the ``context`` baseline.
- outcome ``success``, ``retry`` (attempts left) or ``final_failure`` (the
  claim is the last attempt).
- call: how the worker reaches the task function. ``direct`` is a sync
  function with no timeout; ``sync_timeout`` a sync function under a timeout;
  ``async`` and ``async_timeout`` a coroutine function without and with one.
  They are the worker's three call sites, and each builds the task's context.
  run_tasks() has a fourth: it arms no timeout, and calls a task that has one
  through a call of its own, ``inert_timeout``. A stuck attempt is armed by
  either timeout call, ``sync_timeout`` or ``async_timeout``.
"""

from __future__ import annotations

import copy
import re
import threading
from collections.abc import Mapping, Sequence
from typing import Any

from django.conf import settings
from django.db import connections, router, transaction
from django.db.models import Q
from django.test.utils import CaptureQueriesContext, override_settings

from django_ox.models import OxTask
from django_ox.testing import run_tasks
from django_ox.worker import Worker

from . import metadata_statement_tasks as st

MODES = ("worker", "run_tasks", "stuck", "locking")
KINDS = ("plain", "context")
OUTCOMES = ("success", "retry", "final_failure")
#: The outcomes a mode has, where they are not all of OUTCOMES: a stuck
#: attempt is recorded as a failure.
MODE_OUTCOMES = {"stuck": ("retry", "final_failure")}
#: The calls each mode has, the first being the one a scenario key leaves out.
CALLS = {
    "worker": ("direct", "sync_timeout", "async", "async_timeout"),
    "run_tasks": ("direct", "async", "inert_timeout"),
    "stuck": ("sync_timeout", "async_timeout"),
    "locking": ("direct",),
}
#: Seconds. Long enough that no attempt here reaches it: the scenarios are
#: about the call site a timeout selects, not about timing out.
TIMEOUT = 30
#: Seconds, for the stuck-thread scenarios: a timeout and a grace short
#: enough that the watchdog records the attempt at once. The attempt blocks
#: until it has, however long that takes.
STUCK_TIMEOUT = 0.1
STUCK_GRACE = 0.1
#: Seconds the stuck-thread scenarios wait for the watchdog's record at
#: most, which is far longer than it takes.
STUCK_WAIT = 60


def outcomes_for(mode: str) -> tuple[str, ...]:
    return MODE_OUTCOMES.get(mode, OUTCOMES)


TASKS = {
    ("plain", "success"): st.plain_ok,
    ("plain", "retry"): st.plain_fail,
    ("plain", "final_failure"): st.plain_fail,
    ("context", "success"): st.context_ok,
    ("context", "retry"): st.context_fail,
    ("context", "final_failure"): st.context_fail,
    ("reads", "success"): st.reads_ok,
    ("reads", "retry"): st.reads_fail,
    ("reads", "final_failure"): st.reads_fail,
}

ASYNC_TASKS = {
    ("plain", "success"): st.async_plain_ok,
    ("plain", "retry"): st.async_plain_fail,
    ("plain", "final_failure"): st.async_plain_fail,
    ("context", "success"): st.async_context_ok,
    ("context", "retry"): st.async_context_fail,
    ("context", "final_failure"): st.async_context_fail,
    ("reads", "success"): st.async_reads_ok,
    ("reads", "retry"): st.async_reads_fail,
    ("reads", "final_failure"): st.async_reads_fail,
}

STUCK_TASKS = {
    ("plain", "sync_timeout"): st.plain_sticks,
    ("context", "sync_timeout"): st.context_sticks,
    ("reads", "sync_timeout"): st.reads_sticks,
    ("plain", "async_timeout"): st.async_plain_sticks,
    ("context", "async_timeout"): st.async_context_sticks,
    ("reads", "async_timeout"): st.async_reads_sticks,
}

#: The 1.10.0 scenario each kind is held to.
BASELINE_KIND = {"plain": "plain", "context": "context", "reads": "context"}


class LockingClaimWorker(Worker):
    """
    A worker with a claim filter that every row passes and that has no SQL
    fragment: on PostgreSQL its claim is the locking read, which
    _postgresql_honours_the_claim_filter() sends it to, as it would any
    subclass written that way. A worker of the optional oxpull app whose
    class has a condition of this kind claims the same way.
    """

    def claim_filter_q(self) -> Q | None:
        return Q(priority__gte=-32768)


def vendor() -> str:
    """The database tasks are written to: sqlite, postgresql or mysql."""
    return str(connections[router.db_for_write(OxTask)].vendor)


def scenario_key(mode: str, kind: str, outcome: str, call: str = "direct") -> str:
    key = f"{mode}/{kind}/{outcome}"
    return key if call == CALLS[mode][0] else f"{key}/{call}"


def task_for(kind: str, outcome: str, call: str = "direct", mode: str = "") -> Any:
    if mode == "stuck":
        return STUCK_TASKS[(kind, call)]
    tasks = ASYNC_TASKS if call.startswith("async") else TASKS
    return tasks[(kind, outcome)]


def timeout_for(call: str) -> int | None:
    return TIMEOUT if call.endswith("timeout") else None


# -- capturing ----------------------------------------------------------------


def _enqueue(task: Any, outcome: str, metadata: dict[str, Any] | None = None) -> str:
    result = (task if metadata is None else task.using(metadata=metadata)).enqueue()
    if outcome == "final_failure":
        # MAX_ATTEMPTS is 3 in the test settings: the next claim is the last.
        OxTask.objects.filter(pk=result.id).update(attempts=2)
    return str(result.id)


def _sql(captured: CaptureQueriesContext) -> list[str]:
    return [query["sql"] for query in captured.captured_queries]


def capture_worker(
    task: Any,
    outcome: str,
    metadata: dict[str, Any] | None = None,
    *,
    timeout: int | None = None,
    worker_class: type[Worker] = Worker,
) -> dict[str, list[str]]:
    """The claim's statements and the execution's, for one attempt."""
    task_id = _enqueue(task, outcome, metadata)
    options = {} if timeout is None else {"task_timeout": timeout}
    worker = worker_class(backoff_initial=0, poll_interval=0.05, **options)
    conn = connections[worker._db_alias]
    with CaptureQueriesContext(conn) as claim:
        db_task = worker.claim_one()
    assert db_task is not None
    assert str(db_task.pk) == task_id
    with CaptureQueriesContext(conn) as execute:
        worker.execute(db_task)
    return {"claim": _sql(claim), "execute": _sql(execute)}


def capture_locking(
    task: Any,
    outcome: str,
    metadata: dict[str, Any] | None = None,
    *,
    timeout: int | None = None,
) -> dict[str, list[str]]:
    """capture_worker() for a LockingClaimWorker."""
    return capture_worker(
        task, outcome, metadata, timeout=timeout, worker_class=LockingClaimWorker
    )


def capture_stuck(
    task: Any,
    outcome: str,
    metadata: dict[str, Any] | None = None,
    *,
    timeout: int | None = None,
) -> dict[str, list[str]]:
    """
    The claim's statements, and as the execution's, those of the record the
    watchdog writes for an attempt that did not stop: captured on the
    watchdog's own thread, around Worker._handle_stuck, which 1.10.0 and
    the current code both call for each such attempt. `timeout` is the
    call's, which selects the call site; the attempt runs under
    STUCK_TIMEOUT instead, so that the watchdog records it at once.
    """
    _enqueue(task, outcome, metadata)
    worker = Worker(
        backoff_initial=0,
        poll_interval=0.05,
        task_timeout=STUCK_TIMEOUT,
        task_timeout_grace=STUCK_GRACE,
    )
    alias = worker._db_alias
    with CaptureQueriesContext(connections[alias]) as claim:
        db_task = worker.claim_one()
    assert db_task is not None
    recorded: list[list[str]] = []
    done = threading.Event()
    handle_stuck = worker._handle_stuck

    def record(watch: Any) -> None:
        try:
            with CaptureQueriesContext(connections[alias]) as captured:
                handle_stuck(watch)
            recorded.append(_sql(captured))
        finally:
            done.set()

    # On the instance, so _record_stuck finds it first; the class is untouched.
    worker._handle_stuck = record
    failed: list[BaseException] = []

    def attempt() -> None:
        try:
            worker.execute(db_task)
        except BaseException as exc:
            failed.append(exc)
        finally:
            connections.close_all()

    st.RELEASE.clear()
    thread = threading.Thread(target=attempt, name="stuck-attempt", daemon=True)
    thread.start()
    try:
        assert done.wait(STUCK_WAIT), "the watchdog never recorded the attempt"
    finally:
        st.RELEASE.set()
        thread.join(STUCK_WAIT)
    assert not thread.is_alive(), "the stuck attempt did not end once released"
    assert not failed, failed
    (execute,) = recorded
    return {"claim": _sql(claim), "execute": execute}


def _tasks_under_a_timeout(timeout: int) -> dict[str, Any]:
    """The TASKS setting with the default backend's TASK_TIMEOUT set."""
    tasks = copy.deepcopy(settings.TASKS)
    options = tasks["default"].setdefault("OPTIONS", {})
    options["TASK_TIMEOUT"] = timeout
    return dict(tasks)


def capture_run_tasks(
    task: Any,
    outcome: str,
    metadata: dict[str, Any] | None = None,
    *,
    timeout: int | None = None,
) -> dict[str, list[str]]:
    """
    Everything one run_tasks(max_tasks=1) sends, claim included. run_tasks()
    builds its worker from the backend's options, so a timeout is given to
    it there.
    """
    _enqueue(task, outcome, metadata)
    conn = connections[router.db_for_write(OxTask)]
    if timeout is None:
        with CaptureQueriesContext(conn) as captured:
            results = run_tasks(max_tasks=1)
    else:
        with (
            override_settings(TASKS=_tasks_under_a_timeout(timeout)),
            CaptureQueriesContext(conn) as captured,
        ):
            results = run_tasks(max_tasks=1)
    assert len(results) == 1
    return {"run_tasks": _sql(captured)}


def capture(
    mode: str,
    kind: str,
    outcome: str,
    call: str = "direct",
    metadata: dict[str, Any] | None = None,
) -> dict[str, list[str]]:
    """One scenario's statements, as the database was sent them."""
    task = task_for(kind, outcome, call, mode)
    capture_mode = {
        "run_tasks": capture_run_tasks,
        "stuck": capture_stuck,
        "locking": capture_locking,
    }.get(mode, capture_worker)
    return capture_mode(task, outcome, metadata, timeout=timeout_for(call))


def capture_every_scenario() -> dict[str, dict[str, list[str]]]:
    """
    Every scenario 1.10.0 can run, masked, on the database this process is
    configured for. For a process of its own, not a test: it clears the task
    table between scenarios, and runs the run_tasks ones in a transaction it
    rolls back, the way a TestCase does.
    """
    alias = router.db_for_write(OxTask)
    captured: dict[str, dict[str, list[str]]] = {}
    for mode in MODES:
        for call in CALLS[mode]:
            for kind in KINDS:
                for outcome in outcomes_for(mode):
                    OxTask.objects.using(alias).all().delete()
                    if mode == "run_tasks":
                        with transaction.atomic(using=alias):
                            raw = capture(mode, kind, outcome, call)
                            transaction.set_rollback(True, using=alias)
                    else:
                        raw = capture(mode, kind, outcome, call)
                    key = scenario_key(mode, kind, outcome, call)
                    captured[key] = masked(raw)
    OxTask.objects.using(alias).all().delete()
    return captured


# -- masking --------------------------------------------------------------------

#: A quoted SQL string literal, as each backend's last_executed_query writes
#: one: '' doubles a quote, and PostgreSQL and MySQL escape with a backslash.
_LITERAL = r"'(?:[^'\\]|\\.|'')*'"
_ID = re.compile(
    r"'(?:[0-9a-f]{32}|[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})'"
)
_INSTANT = re.compile(r"'\d{4}-\d\d-\d\d \d\d:\d\d:\d\d(?:\.\d+)?(?:[+-]\d\d:\d\d)?'")
_SAVEPOINT = re.compile(r'(SAVEPOINT )[`"]?\w+[`"]?')
_ERRORS = re.compile(r'([`"]errors[`"] = ) *E?(' + _LITERAL + ")")
_LOCKED_BY = re.compile(r"""[`"]locked_by[`"] = '([^']+)'""")


def _mask_errors(match: re.Match[str]) -> str:
    # An empty list stays as written: it is the same in every run, and a
    # success that started writing errors is a change to see.
    literal = match.group(2)
    return match.group(0) if literal == "'[]'" else f"{match.group(1)}'<errors>'"


def masked(capture: dict[str, list[str]]) -> dict[str, list[str]]:
    """
    The capture with what differs from run to run replaced: row ids,
    instants, savepoint names, the worker's id and the stored tracebacks.
    Everything else is the statement as it was sent, column for column.
    """
    workers = {
        worker
        for statements in capture.values()
        for sql in statements
        for worker in _LOCKED_BY.findall(sql)
    }

    def mask(sql: str) -> str:
        sql = _ERRORS.sub(_mask_errors, sql)
        for worker in workers:
            sql = sql.replace(worker, "<worker>")
        sql = _ID.sub("'<id>'", sql)
        sql = _INSTANT.sub("'<instant>'", sql)
        return _SAVEPOINT.sub(r"\1<savepoint>", sql)

    return {
        phase: [mask(sql) for sql in statements]
        for phase, statements in capture.items()
    }


# -- the scenarios ---------------------------------------------------------------


def every_scenario_key() -> list[str]:
    return [
        scenario_key(mode, kind, outcome, call)
        for mode in MODES
        for call in CALLS[mode]
        for kind in KINDS
        for outcome in outcomes_for(mode)
    ]


# -- where the current code differs from 1.10.0 --------------------------------

#: Every difference there is, by database and phase: the position of each
#: statement that differs, and how. Nothing else differs, with USE_TZ on or
#: off, pooled or not. A phase written ``mode/phase`` is that phase in that
#: mode alone, where the mode claims another way than the database's own;
#: expected_now() takes it in place of the plain phase.
#:
#: COLUMN is a read of the whole row being claimed, which selects one more
#: column, ``metadata``, after ``worker_ids``. PROBE is a read of claim
#: candidates, which leaves the column out and names it once, through
#: typeof() on SQLite, which does not read what the column holds: a table
#: without the column refuses the read before the claim writes anything.
#: CLAIMED is the read back after the claim's UPDATE, which selects only the
#: columns the claim wrote.
#:
#: SQLite's compare-and-set claim reads its candidates (PROBE), claims one
#: with an UPDATE and reads that row back (COLUMN). MySQL's locking read
#: returns the row the attempt runs with (COLUMN), and the read back after
#: the claim's UPDATE takes only what the UPDATE wrote (CLAIMED), so the row's
#: metadata is read once. PostgreSQL's claim is one UPDATE ... RETURNING *,
#: whose text names no column; its locking read, the ``locking`` mode's
#: claim, differs as MySQL's does. A stuck-thread record of an attempt that
#: sent no save differs nowhere.
COLUMN = "column"
PROBE = "probe"
CLAIMED = "claimed"
EXPECTED_DIFFERENCES: dict[str, dict[str, dict[int, str]]] = {
    "sqlite": {"claim": {0: PROBE, 2: COLUMN}, "run_tasks": {0: PROBE, 2: COLUMN}},
    "mysql": {
        "claim": {1: COLUMN, 3: CLAIMED},
        "run_tasks": {1: COLUMN, 3: CLAIMED},
    },
    "postgresql": {"locking/claim": {1: COLUMN, 3: CLAIMED}},
}

#: The columns the claim's UPDATE writes, and the read back takes with the
#: primary key.
CLAIMED_COLUMNS = (
    "status",
    "locked_by",
    "locked_at",
    "lease_expires_at",
    "lease_epoch",
    "attempts",
    "started_at",
    "last_attempted_at",
    "worker_ids",
)


def with_the_metadata_column(sql: str) -> str:
    """A 1.10.0 read of the whole task row, as the current model selects it."""
    quote = "`" if "`" in sql else '"'
    table = f"{quote}{OxTask._meta.db_table}{quote}"
    before = f"{table}.{quote}worker_ids{quote}, "
    assert sql.count(before) == 1, sql
    return sql.replace(before, f"{before}{table}.{quote}metadata{quote}, ")


def with_the_metadata_probe(sql: str) -> str:
    """A 1.10.0 read of claim candidates, as the current claim sends it."""
    quote = "`" if "`" in sql else '"'
    table = f"{quote}{OxTask._meta.db_table}{quote}"
    before = f" FROM {table}"
    assert sql.count(before) == 1, sql
    column = f"{table}.{quote}metadata{quote}"
    named = f"typeof({column})" if vendor() == "sqlite" else f"{column} IS NULL"
    probe = f"{named} AS {quote}ox_metadata_probe{quote}"
    return sql.replace(before, f", {probe}{before}")


def with_only_the_claimed_columns(sql: str) -> str:
    """A 1.10.0 read back of the claimed row, as the current claim sends it."""
    quote = "`" if "`" in sql else '"'
    table = f"{quote}{OxTask._meta.db_table}{quote}"
    head, rest = sql.split(" FROM ", 1)
    assert head.startswith("SELECT "), sql
    keep = {OxTask._meta.pk.column, *CLAIMED_COLUMNS}
    kept = [
        column
        for column in head.removeprefix("SELECT ").split(", ")
        if column.removeprefix(f"{table}.").strip(quote) in keep
    ]
    assert len(kept) == len(keep), (kept, sql)
    return " ".join(("SELECT", ", ".join(kept), "FROM", rest))


_CHANGES = {
    COLUMN: with_the_metadata_column,
    PROBE: with_the_metadata_probe,
    CLAIMED: with_only_the_claimed_columns,
}


def differences_for(mode: str | None, phase: str) -> dict[int, str]:
    """
    The positions EXPECTED_DIFFERENCES gives `phase` of a scenario in
    `mode` on this database: the mode's own entry when it has one.
    """
    differences = EXPECTED_DIFFERENCES[vendor()]
    if mode is not None and f"{mode}/{phase}" in differences:
        return differences[f"{mode}/{phase}"]
    return differences.get(phase, {})


def expected_now(
    released: Mapping[str, Sequence[str]], mode: str | None = None
) -> dict[str, list[str]]:
    """
    What the current code must send where 1.10.0 sent `released`, the
    phases of one scenario. `mode` is the scenario's, which selects a
    mode's own entries in EXPECTED_DIFFERENCES; without it only the plain
    phases' are applied.
    """
    expected: dict[str, list[str]] = {}
    for phase, statements in released.items():
        positions = differences_for(mode, phase)
        expected[phase] = [
            _CHANGES[positions[index]](sql) if index in positions else sql
            for index, sql in enumerate(statements)
        ]
    return expected


# -- reading a capture -----------------------------------------------------------


def expected_status(outcome: str) -> str:
    return {
        "success": OxTask.Status.SUCCESSFUL,
        "retry": OxTask.Status.READY,
        "final_failure": OxTask.Status.FAILED,
    }[outcome]


def counts(capture: Mapping[str, Sequence[str]]) -> dict[str, int]:
    return {phase: len(statements) for phase, statements in capture.items()}


def updates(capture: Mapping[str, Sequence[str]]) -> list[str]:
    return [
        sql
        for statements in capture.values()
        for sql in statements
        if sql.lstrip().upper().startswith("UPDATE")
    ]


def verbs(capture: Mapping[str, Sequence[str]]) -> dict[str, list[str]]:
    """The first word of each statement, phase by phase."""
    return {
        phase: [sql.lstrip().split(None, 1)[0].upper() for sql in statements]
        for phase, statements in capture.items()
    }
