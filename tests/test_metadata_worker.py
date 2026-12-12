"""
Task metadata in the worker: what an attempt costs when it does not use
metadata, the save at the end of an attempt, and the explicit save.

Worker-path tests are transactional, so the worker writes in autocommit as
it does in production; the run_tasks() ones run inside the test's
transaction, as a TestCase does. Attempts that must be held open while
something else happens block on an Event in STATE, in a C call, and the test
sets it; nothing here waits on a clock to decide an order.
"""

import logging
import re
import threading
from datetime import timedelta

import pytest
from asgiref.sync import async_to_sync
from django.db import DatabaseError, connections, transaction
from django.test.utils import CaptureQueriesContext
from django.utils import timezone

from django_ox import OxTaskContext, OxTaskResult, _run_tasks
from django_ox.actions import discard, retry
from django_ox.compat import default_task_backend, task_finished
from django_ox.exceptions import TaskLeaseLost
from django_ox.models import OxTask
from django_ox.testing import run_tasks
from django_ox.worker import Worker

from . import metadata_statements as ms
from . import metadata_tasks as mt
from .conftest import wait_for
from .tasks import STATE
from .test_metadata_mixed_fleet import released_statements_fixture  # noqa: F401
from .test_timeouts import interruptible_attempts  # noqa: F401


def new_worker(**kwargs):
    return Worker(backoff_initial=0, poll_interval=0.05, **kwargs)


def row(pk):
    return OxTask.objects.get(pk=pk)


def stored(pk):
    return OxTask.objects.values_list("metadata", flat=True).get(pk=pk)


def events(caplog, name):
    return [r for r in caplog.records if getattr(r, "event", None) == name]


def is_update(sql):
    return sql.lstrip().upper().startswith("UPDATE")


#: A quoted column name followed by "=", the shape of a SET assignment.
_ASSIGNMENT = re.compile(r'(?:"|`)(\w+)(?:"|`)\s*=')


def assigned_columns(sql):
    """The columns an UPDATE's SET clause assigns, in order."""
    upper = sql.upper()
    start = upper.index(" SET ") + len(" SET ")
    end = upper.index(" WHERE ", start)
    return _ASSIGNMENT.findall(sql[start:end])


def age_lease(pk, worker):
    stale = timezone.now() - timedelta(seconds=worker.lock_timeout + 10)
    OxTask.objects.filter(pk=pk).update(locked_at=stale, lease_expires_at=stale)


def start(target, *args):
    thread = threading.Thread(target=target, args=args, daemon=True)
    thread.start()
    return thread


def run_in_thread(worker, db_task):
    def run():
        try:
            worker.execute(db_task)
        finally:
            connections.close_all()

    return start(run)


# -- 7: no cost when unused ---------------------------------------------------

#: The worker's own methods a call goes through on its way to the task
#: function, by the call a scenario names. A call that goes through none of
#: them is the direct one.
CALL_SITES = {
    "direct": [],
    "async": [],
    "sync_timeout": ["Worker._call_task"],
    "async_timeout": ["Worker._call_task", "Worker._call_async"],
    "inert_timeout": ["run_tasks()'s _call_task"],
}


@pytest.fixture
def call_sites(monkeypatch):
    """The call sites an attempt went through, in order."""
    seen = []

    def watch(owner, name, label):
        original = getattr(owner, name)

        def call(self, *args, **kwargs):
            seen.append(label)
            return original(self, *args, **kwargs)

        monkeypatch.setattr(owner, name, call)

    watch(Worker, "_call_task", "Worker._call_task")
    watch(Worker, "_call_async", "Worker._call_async")
    watch(_run_tasks._DrainWorker, "_call_task", "run_tasks()'s _call_task")
    return seen


def beside_what_1_10_0_sent(mode, call, kind, outcome, metadata, released):
    """
    What one attempt of the current code sent, and what it has to have sent:
    the statements a real 1.10.0 process sent for the same scenario in this
    session, with the differences ms.EXPECTED_DIFFERENCES writes down.
    """
    sent = ms.masked(ms.capture(mode, kind, outcome, call, metadata))
    key = ms.scenario_key(mode, ms.BASELINE_KIND[kind], outcome, call)
    return sent, ms.expected_now(released[key])


def assert_the_statements_1_10_0_sent(
    mode, call, kind, outcome, metadata, call_sites, released
):
    """
    One attempt of a task that never changes metadata sends what 1.10.0
    sends for the same scenario, statement for statement and column for
    column, but for the differences ms.EXPECTED_DIFFERENCES writes down.
    """
    sent, expected = beside_what_1_10_0_sent(
        mode, call, kind, outcome, metadata, released
    )
    # The scenario is the one its name says: the task ran to that outcome,
    # through that call site.
    assert OxTask.objects.get().status == ms.expected_status(outcome)
    assert call_sites == CALL_SITES[call]

    assert sent == expected
    assert not [sql for sql in ms.updates(sent) if mt.names_metadata(sql)]


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("outcome", ms.OUTCOMES)
@pytest.mark.parametrize("kind", ("plain", "context", "reads"))
@pytest.mark.parametrize("call", ms.CALLS["worker"])
@pytest.mark.parametrize("with_metadata", [False, True], ids=["bare", "enqueued"])
def test_a_task_that_never_touches_metadata_runs_the_statements_1_10_0_ran(
    call, kind, outcome, with_metadata, call_sites, released_statements
):
    metadata = {"trace_id": "t-1", "total": 5} if with_metadata else None
    assert_the_statements_1_10_0_sent(
        "worker", call, kind, outcome, metadata, call_sites, released_statements
    )


@pytest.mark.django_db
@pytest.mark.parametrize("outcome", ms.OUTCOMES)
@pytest.mark.parametrize("kind", ("plain", "context", "reads"))
@pytest.mark.parametrize("call", ms.CALLS["run_tasks"])
@pytest.mark.parametrize("with_metadata", [False, True], ids=["bare", "enqueued"])
def test_a_task_that_never_touches_metadata_costs_run_tasks_what_1_10_0_did(
    call, kind, outcome, with_metadata, call_sites, released_statements
):
    metadata = {"trace_id": "t-1", "total": 5} if with_metadata else None
    assert_the_statements_1_10_0_sent(
        "run_tasks", call, kind, outcome, metadata, call_sites, released_statements
    )


def test_the_expected_differences_are_reads_of_the_task_row(released_statements):
    # What ms.EXPECTED_DIFFERENCES points at on this database: a SELECT of
    # the task table in what 1.10.0 sent. The current code names the
    # metadata column there, or, in a read back of the claimed row, reads
    # fewer columns; nothing else changed.
    positions = ms.EXPECTED_DIFFERENCES[ms.vendor()]
    for key, released in released_statements.items():
        expected = ms.expected_now(released)
        for phase, statements in released.items():
            for index, sql in enumerate(statements):
                now = expected[phase][index]
                if index in positions.get(phase, {}):
                    assert sql.startswith("SELECT "), (key, sql)
                    assert not mt.names_metadata(sql)
                    if positions[phase][index] == ms.CLAIMED:
                        assert not mt.names_metadata(now)
                        assert now.startswith("SELECT ")
                        assert len(now) < len(sql)
                    else:
                        assert mt.names_metadata(now)
                        assert len(now) > len(sql)
                else:
                    assert now == sql


# The comparison above has nothing stored to fall back on: both of its sides
# are captured as the tests run. These two keep it able to fail. They change
# what the current code sends, by one column in one statement, and require
# the comparison to see exactly that.


@pytest.fixture
def an_outcome_write_with_one_more_column(monkeypatch):
    """Worker._write_outcome, made to set queue_name as well."""
    write = Worker._write_outcome

    def write_queue_name_too(self, db_task, **kwargs):
        return write(self, db_task, queue_name=db_task.queue_name, **kwargs)

    monkeypatch.setattr(Worker, "_write_outcome", write_queue_name_too)


def assert_only_the_outcome_write_differs(sent, expected):
    """
    `sent` is `expected` but for its last statement, the outcome's UPDATE,
    which assigns queue_name and otherwise the columns 1.10.0 assigned.
    """
    assert ms.counts(sent) == ms.counts(expected)
    differing = [
        (phase, index)
        for phase, statements in sent.items()
        for index, sql in enumerate(statements)
        if sql != expected[phase][index]
    ]
    # One statement, the last one sent.
    (last_phase, last) = list(sent.items())[-1]
    assert differing == [(last_phase, len(last) - 1)], differing
    now, then = last[-1], expected[last_phase][-1]
    assert is_update(now) and is_update(then)
    columns = assigned_columns(now)
    assert "queue_name" in columns
    assert "queue_name" not in assigned_columns(then)
    assert [name for name in columns if name != "queue_name"] == assigned_columns(then)


@pytest.mark.django_db(transaction=True)
@pytest.mark.usefixtures("an_outcome_write_with_one_more_column")
@pytest.mark.parametrize("outcome", ms.OUTCOMES)
def test_an_outcome_write_that_sets_one_more_column_differs_from_1_10_0(
    outcome, released_statements
):
    sent, expected = beside_what_1_10_0_sent(
        "worker", "direct", "plain", outcome, None, released_statements
    )
    assert OxTask.objects.get().status == ms.expected_status(outcome)
    assert sent != expected
    assert_only_the_outcome_write_differs(sent, expected)


@pytest.mark.django_db
@pytest.mark.usefixtures("an_outcome_write_with_one_more_column")
@pytest.mark.parametrize("outcome", ms.OUTCOMES)
def test_an_outcome_write_that_sets_one_more_column_differs_under_run_tasks(
    outcome, released_statements
):
    sent, expected = beside_what_1_10_0_sent(
        "run_tasks", "direct", "context", outcome, None, released_statements
    )
    assert OxTask.objects.get().status == ms.expected_status(outcome)
    assert sent != expected
    assert_only_the_outcome_write_differs(sent, expected)


# -- 9 to 16: the save at the end of an attempt ---------------------------------


FINISH = {
    "success": (mt.update_metadata, OxTask.Status.SUCCESSFUL),
    "retry": (mt.update_metadata_and_fail, OxTask.Status.READY),
    "final_failure": (mt.update_metadata_and_fail, OxTask.Status.FAILED),
}


def enqueue_for(outcome):
    """A row whose attempt adds done=2 to {"total": 3}, then ends as `outcome`."""
    task, status = FINISH[outcome]
    result = task.using(metadata={"total": 3}).enqueue(done=2)
    if outcome == "final_failure":
        OxTask.objects.filter(pk=result.id).update(attempts=2)
    return result.id, status


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("outcome", ms.OUTCOMES)
def test_changed_metadata_is_stored_before_the_outcome(outcome, released_statements):
    task_id, status = enqueue_for(outcome)
    worker = new_worker()
    conn = connections[worker._db_alias]
    with CaptureQueriesContext(conn) as claim:
        db_task = worker.claim_one()
    with CaptureQueriesContext(conn) as execute:
        worker.execute(db_task)

    released = released_statements[ms.scenario_key("worker", "context", outcome)]
    baseline = ms.verbs(released)
    assert ms.verbs({"claim": [q["sql"] for q in claim.captured_queries]}) == {
        "claim": baseline["claim"]
    }
    sql = [q["sql"] for q in execute.captured_queries]
    # Exactly one statement more than 1.10.0 sent, an UPDATE, before the
    # outcome write, and setting the metadata column alone.
    assert ms.verbs({"execute": sql}) == {"execute": ["UPDATE", *baseline["execute"]]}
    assert assigned_columns(sql[0]) == ["metadata"], sql[0]
    assert "metadata" not in assigned_columns(sql[1])

    done = row(task_id)
    assert done.status == status
    assert done.metadata == {"total": 3, "done": 2}


@pytest.mark.django_db
@pytest.mark.parametrize("outcome", ms.OUTCOMES)
def test_changed_metadata_under_run_tasks_costs_one_update_in_a_savepoint(
    outcome, released_statements
):
    task_id, status = enqueue_for(outcome)
    with CaptureQueriesContext(connections["default"]) as captured:
        (result,) = run_tasks(max_tasks=1)
    released = released_statements[ms.scenario_key("run_tasks", "context", outcome)]
    baseline = ms.verbs(released)["run_tasks"]
    got = ms.verbs({"run_tasks": [q["sql"] for q in captured.captured_queries]})
    # Inside the caller's transaction the save runs in a savepoint of its
    # own, just before the outcome write.
    expected = [*baseline[:-1], "SAVEPOINT", "UPDATE", "RELEASE", baseline[-1]]
    assert got == {"run_tasks": expected}
    assert result.metadata == {"total": 3, "done": 2}
    assert row(task_id).status == status


@pytest.mark.django_db(transaction=True)
def test_the_next_attempt_starts_from_the_last_stored_metadata():
    result = mt.count_through_retries.using(metadata={"done": 0}).enqueue()
    worker = new_worker()
    for _ in range(3):
        assert worker.run_once() is True
    assert STATE["started_from"] == [
        {"done": 0},
        {"done": 1, "history": [1]},
        {"done": 2, "history": [1, 2]},
    ]
    done = row(result.id)
    assert done.status == OxTask.Status.SUCCESSFUL
    assert done.metadata == {"done": 3, "history": [1, 2, 3]}


@pytest.mark.django_db(transaction=True)
@pytest.mark.usefixtures("interruptible_attempts")
@pytest.mark.parametrize(
    "task", [mt.set_then_spin, mt.async_set_then_sleep], ids=["sync", "async"]
)
def test_a_timed_out_attempt_stores_its_metadata(task, caplog):
    caplog.set_level(logging.WARNING, logger="django_ox")
    result = task.using(metadata={"total": 1}).enqueue(seconds=30)
    worker = new_worker(task_timeout=0.3, task_timeout_grace=5)
    assert worker.run_once() is True
    done = row(result.id)
    assert done.status == OxTask.Status.READY
    assert "TaskTimeout" in done.errors[-1]["exception_class_path"]
    assert len(events(caplog, "task_timed_out")) == 1
    phase = "spinning" if task is mt.set_then_spin else "sleeping"
    assert done.metadata == {"total": 1, "phase": phase}


@pytest.mark.django_db(transaction=True)
def test_the_stuck_thread_release_writes_no_metadata(caplog):
    caplog.set_level(logging.WARNING, logger="django_ox")
    STATE["release"] = threading.Event()
    result = mt.stuck_then_save.using(metadata={"total": 1}).enqueue()
    worker = new_worker(task_timeout=0.2, task_timeout_grace=0.2)
    claimed_epoch = []

    def run():
        try:
            db_task = worker.claim_one()
            claimed_epoch.append(db_task.lease_epoch)
            worker.execute(db_task)
        finally:
            connections.close_all()

    thread = start(run)
    try:
        # The watchdog gives up on the thread and records the attempt with
        # the epoch moved on.
        assert wait_for(
            lambda: (
                claimed_epoch and row(result.id).lease_epoch == claimed_epoch[0] + 1
            ),
            timeout=20,
        )
        assert len(events(caplog, "task_stuck")) == 1
        # That record wrote no metadata: the thread still holds the dict.
        assert stored(result.id) == {"total": 1}
    finally:
        STATE["release"].set()
        thread.join(30)
    assert not thread.is_alive()

    # Released, the thread's own save is refused by the fence, once logged,
    # and a second save sends nothing.
    assert isinstance(STATE["lost"], TaskLeaseLost)
    assert STATE["lost_again"] is True
    assert STATE["statements_after_lost"] == 0
    assert stored(result.id) == {"total": 1}
    assert len(events(caplog, "task_metadata_lease_lost")) == 1
    assert events(caplog, "task_metadata_unsaved") == []


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("how", ["invalid", "too_large"])
@pytest.mark.parametrize(
    ("then", "status"),
    [("return", OxTask.Status.SUCCESSFUL), ("fail", OxTask.Status.READY)],
)
def test_invalid_or_oversized_metadata_at_finish_never_changes_the_outcome(
    how, then, status, caplog
):
    caplog.set_level(logging.WARNING, logger="django_ox")
    result = mt.set_unsaveable.using(metadata={"total": 1}).enqueue(how, then)
    worker = new_worker()
    assert worker.run_once() is True

    done = row(result.id)
    assert done.status == status
    if then == "return":
        assert done.return_value == "returned"
    else:
        assert done.errors[-1]["exception_class_path"] == "builtins.ValueError"
        assert "unsaveable" in done.errors[-1]["traceback"]
    # The row keeps what it had; the attempt's dict was never stored.
    assert done.metadata == {"total": 1}
    (unsaved,) = events(caplog, "task_metadata_unsaved")
    assert unsaved.levelno == logging.ERROR
    assert unsaved.reason == how
    assert unsaved.task_id == str(result.id)
    assert unsaved.exc_info is None


class _FailingSave(Worker):
    """A worker whose metadata write meets a statement the database refuses."""

    def _save_metadata(self, db_task, cleaned):
        with connections[self._db_alias].cursor() as cursor:
            cursor.execute("SELECT * FROM ox_no_such_table_for_metadata")
        raise AssertionError("unreachable")


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("task", [mt.update_metadata, mt.update_metadata_and_fail])
def test_a_failed_flush_does_not_cost_the_outcome(task, caplog):
    caplog.set_level(logging.WARNING, logger="django_ox")
    result = task.using(metadata={"total": 1}).enqueue(done=1)
    worker = _FailingSave(backoff_initial=0, poll_interval=0.05)
    assert worker.run_once() is True

    done = row(result.id)
    assert done.status == (
        OxTask.Status.SUCCESSFUL if task is mt.update_metadata else OxTask.Status.READY
    )
    assert done.metadata == {"total": 1}
    (unsaved,) = events(caplog, "task_metadata_unsaved")
    assert unsaved.reason == "write_failed"
    assert unsaved.exc_info is not None
    assert issubclass(unsaved.exc_info[0], DatabaseError)


@pytest.mark.django_db
def test_a_failed_flush_inside_a_callers_atomic_block_does_not_cost_the_outcome(
    caplog,
):
    # On PostgreSQL a refused statement aborts the whole transaction unless
    # it ran in a savepoint, and then the outcome write after it would fail.
    caplog.set_level(logging.WARNING, logger="django_ox")
    result = mt.update_metadata.using(metadata={"total": 1}).enqueue(done=1)
    worker = _FailingSave(backoff_initial=0, poll_interval=0.05)
    with transaction.atomic():
        assert worker.run_once() is True
        done = row(result.id)
        assert done.status == OxTask.Status.SUCCESSFUL
        assert done.metadata == {"total": 1}
    (unsaved,) = events(caplog, "task_metadata_unsaved")
    assert unsaved.reason == "write_failed"
    assert row(result.id).status == OxTask.Status.SUCCESSFUL


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("attempts_used", [0, 2], ids=["retry", "final"])
def test_task_finished_receivers_and_the_backoff_callback_see_the_stored_metadata(
    attempts_used,
):
    received = []

    def receiver(sender, task_result, **kwargs):
        received.append(task_result)

    task_finished.connect(receiver)
    try:
        ok = mt.update_metadata.using(metadata={"total": 2}).enqueue(done=2)
        failing = mt.update_and_fail_with_backoff.using(metadata={"total": 2}).enqueue(
            done=1
        )
        OxTask.objects.filter(pk=failing.id).update(attempts=attempts_used)
        worker = new_worker()
        assert worker.run_once() is True
        assert worker.run_once() is True
    finally:
        task_finished.disconnect(receiver)

    by_id = {r.id: r for r in received}
    assert isinstance(by_id[ok.id], OxTaskResult)
    assert by_id[ok.id].metadata == {"total": 2, "done": 2}
    if attempts_used == 0:
        # A retry is not finished, and its backoff saw what was stored.
        assert failing.id not in by_id
        assert STATE["backoff_saw"] == [{"total": 2, "done": 1}]
    else:
        assert by_id[failing.id].metadata == {"total": 2, "done": 1}
    assert stored(failing.id) == {"total": 2, "done": 1}


# -- 17 to 26: the explicit save -------------------------------------------------


@pytest.mark.django_db(transaction=True)
def test_a_save_is_one_update_of_one_column_seen_by_another_connection():
    result = mt.save_and_observe.using(metadata={"total": 4}).enqueue(done=1)
    worker = new_worker()
    db_task = worker.claim_one()
    worker.execute(db_task)

    (save,) = STATE["save_statements"]
    assert is_update(save)
    assert assigned_columns(save) == ["metadata"]
    seen = STATE["seen_elsewhere"]
    assert seen["metadata"] == {"total": 4, "done": 1}
    assert seen["status"] == OxTask.Status.RUNNING
    # Not a renewal: the lease columns are as the claim left them.
    before = STATE["before"]
    assert seen["locked_at"] == before["locked_at"]
    assert seen["lease_expires_at"] == before["lease_expires_at"]
    assert STATE["resave_statements"] == 0
    assert row(result.id).metadata == {"total": 4, "done": 1}


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("timeout", [None, 30], ids=["no_timeout", "timeout"])
def test_an_async_task_saves_with_asave_metadata(timeout, caplog):
    caplog.set_level(logging.WARNING, logger="django_ox")
    result = mt.async_save.using(metadata={"total": 2}).enqueue(done=1)
    worker = new_worker(task_timeout=timeout)
    assert worker.run_once() is True
    done = row(result.id)
    assert done.status == OxTask.Status.SUCCESSFUL
    # What the row holds is the explicit save: the end of the attempt found
    # a value it could not store, and stored nothing.
    assert done.metadata == {"total": 2, "done": 1}
    assert [e.reason for e in events(caplog, "task_metadata_unsaved")] == ["invalid"]


@pytest.mark.django_db
def test_an_async_task_saves_with_asave_metadata_under_run_tasks():
    result = mt.async_save.using(metadata={"total": 2}).enqueue(done=1)
    (ran,) = run_tasks()
    assert ran.status == "SUCCESSFUL"
    assert ran.metadata == {"total": 2, "done": 1}
    assert row(result.id).metadata == {"total": 2, "done": 1}


@pytest.mark.django_db(transaction=True)
def test_a_save_after_a_lost_lease_writes_nothing_and_raises(caplog):
    caplog.set_level(logging.WARNING, logger="django_ox")
    for name in ("first_running", "release-1", "saved-running-2", "release-2"):
        STATE[name] = threading.Event()
    values = {"1": {"by": "first"}, "2": {"by": "second"}}
    result = mt.save_on_attempt.enqueue(values)
    first, second = new_worker(), new_worker()

    one = run_in_thread(first, first.claim_one())
    two = None
    try:
        assert STATE["first_running"].wait(10)
        # The reaper takes the row from the first attempt and a second
        # worker claims it; that attempt saves its own value and holds on.
        age_lease(result.id, first)
        assert first.reap() == 1
        claimed = second.claim_one()
        assert claimed.attempts == 2
        two = run_in_thread(second, claimed)
        assert STATE["saved-running-2"].wait(10)
        assert stored(result.id) == {"by": "second"}

        # Now the first attempt saves.
        STATE["release-1"].set()
        one.join(10)
        assert not one.is_alive()
        assert isinstance(STATE["lost-1"], TaskLeaseLost)
        assert STATE["lost-again-1"] is True
        assert STATE["statements-after-lost-1"] == 0
        # While the second attempt still runs, the row holds its value.
        assert stored(result.id) == {"by": "second"}
        assert row(result.id).status == OxTask.Status.RUNNING
    finally:
        STATE["release-1"].set()
        STATE["release-2"].set()
        one.join(10)
        if two is not None:
            two.join(10)

    done = row(result.id)
    assert done.status == OxTask.Status.SUCCESSFUL
    assert done.return_value == 2
    assert done.metadata == {"by": "second"}
    (lost,) = events(caplog, "task_metadata_lease_lost")
    assert lost.levelno == logging.WARNING
    assert lost.attempt == 1
    assert lost.worker_id == first.worker_id
    # The first attempt's outcome was fenced too, and said so.
    assert len(events(caplog, "task_lease_lost")) == 1


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize(
    "operator", [None, retry, discard], ids=["lost", "retry", "discard"]
)
def test_a_save_onto_a_lost_row_at_the_same_epoch_lands(operator):
    for name in ("first_running", "release-1"):
        STATE[name] = threading.Event()
    result = mt.save_on_attempt.using(metadata={"total": 1}).enqueue(
        {"1": {"by": "holder"}}
    )
    worker = new_worker()
    db_task = worker.claim_one()
    held = run_in_thread(worker, db_task)
    try:
        assert STATE["first_running"].wait(10)
        # Last attempt: the reaper marks the row LOST and keeps the epoch.
        OxTask.objects.filter(pk=result.id).update(attempts=3)
        age_lease(result.id, worker)
        assert worker.reap() == 1
        assert row(result.id).status == OxTask.Status.LOST
        assert row(result.id).lease_epoch == db_task.lease_epoch
        if operator is not None:
            assert operator(result.id) is True
    finally:
        STATE["release-1"].set()
        held.join(10)
    assert not held.is_alive()

    if operator is None:
        assert STATE.get("saved-1") is True
        assert stored(result.id) == {"total": 1, "by": "holder"}
        assert row(result.id).status == OxTask.Status.SUCCESSFUL
    else:
        assert isinstance(STATE["lost-1"], TaskLeaseLost)
        assert stored(result.id) == {"total": 1}


@pytest.mark.django_db(transaction=True)
def test_a_save_inside_the_tasks_own_transaction_is_refused():
    result = mt.save_inside_own_atomic.enqueue()
    worker = new_worker()

    def renew_elsewhere():
        # Renewal from its own connection, as the renewal thread sends it,
        # while the task's block is open. It must not wait on the task.
        returned = threading.Event()

        def renew():
            try:
                worker.renew_leases()
            finally:
                returned.set()
                connections.close_all()

        start(renew)
        return returned.wait(3)

    STATE["renew"] = renew_elsewhere
    db_task = worker.claim_one()
    worker.execute(db_task)

    assert "inside a transaction the task opened" in STATE["refused"]
    assert STATE["renewal_returned"] is True
    done = row(result.id)
    assert done.status == OxTask.Status.SUCCESSFUL
    assert done.metadata == {"inside": True}


@pytest.mark.django_db
def test_a_save_inside_the_tasks_own_transaction_is_refused_under_run_tasks():
    result = mt.save_inside_own_atomic.enqueue()
    (ran,) = run_tasks()
    assert "inside a transaction the task opened" in STATE["refused"]
    assert ran.status == "SUCCESSFUL"
    assert ran.metadata == {"inside": True}
    assert row(result.id).metadata == {"inside": True}


@pytest.mark.django_db(transaction=True)
def test_resaving_identical_metadata_is_not_a_lost_lease_on_mysql():
    result = mt.save_twice_identically.enqueue(n=1)
    worker = new_worker()
    assert worker.run_once() is True
    done = row(result.id)
    assert done.status == OxTask.Status.SUCCESSFUL, done.errors
    assert done.metadata == {"n": 1}


@pytest.mark.django_db(transaction=True)
def test_invalid_metadata_raises_and_stores_nothing():
    result = mt.try_invalid_saves.using(metadata={"total": 1}).enqueue(list(mt.INVALID))
    assert new_worker().run_once() is True
    verdicts = STATE["verdicts"]
    for name, (_, expected) in mt.INVALID.items():
        kind, _message, statements = verdicts[name]
        assert (name, kind, statements) == (name, expected.__name__, 0)
    assert stored(result.id) == {"total": 1}


@pytest.mark.django_db(transaction=True)
def test_true_and_one_are_different_values():
    result = mt.set_true.using(metadata={"flag": 1}).enqueue()
    assert new_worker().run_once() is True
    assert stored(result.id) == {"flag": True}
    assert stored(result.id)["flag"] is True
    assert default_task_backend.get_result(result.id).metadata["flag"] is True


@pytest.mark.django_db(transaction=True)
def test_an_emptied_dict_is_stored_as_null():
    result = mt.clear_metadata.using(metadata={"a": 1}).enqueue()
    assert stored(result.id) == {"a": 1}
    assert new_worker().run_once() is True
    assert stored(result.id) is None
    assert OxTask.objects.filter(pk=result.id, metadata__isnull=True).count() == 1
    assert default_task_backend.get_result(result.id).metadata == {}


@pytest.mark.django_db(transaction=True)
def test_a_context_built_by_hand_or_kept_after_its_attempt_cannot_save():
    result = mt.keep_context.enqueue()
    assert new_worker().run_once() is True
    kept = STATE["context"]
    assert stored(result.id) == {"kept": 1}
    kept.metadata["kept"] = 2
    with pytest.raises(RuntimeError, match="after the attempt"):
        kept.save_metadata()
    with pytest.raises(RuntimeError, match="after the attempt"):
        async_to_sync(kept.asave_metadata)()
    assert stored(result.id) == {"kept": 1}

    by_hand = OxTaskContext(task_result=default_task_backend.get_result(result.id))
    assert by_hand.metadata == {"kept": 1}
    with pytest.raises(RuntimeError, match="belongs to no attempt"):
        by_hand.save_metadata()
    with pytest.raises(RuntimeError, match="belongs to no attempt"):
        async_to_sync(by_hand.asave_metadata)()
    assert stored(result.id) == {"kept": 1}


@pytest.mark.django_db(transaction=True)
def test_a_save_from_another_thread_of_an_attempt_claimed_in_a_callers_block():
    result = mt.save_from_another_thread.enqueue()
    worker = new_worker()
    with transaction.atomic():
        assert worker.run_once() is True
    (error,) = STATE["thread_errors"]
    assert isinstance(error, RuntimeError)
    assert "from a thread other than the one running task" in str(error)
    assert STATE["helper_alive"] is False
    # The attempt itself stored the value at its end.
    assert stored(result.id) == {"from": "thread"}


@pytest.mark.django_db(transaction=True)
def test_a_save_from_another_thread_of_a_worker_attempt_lands():
    result = mt.save_from_another_thread.enqueue()
    assert new_worker().run_once() is True
    assert STATE["thread_errors"] == []
    assert stored(result.id) == {"from": "thread"}


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("timeout", [None, 30], ids=["no_timeout", "timeout"])
@pytest.mark.parametrize(
    "task", [mt.observe_context, mt.async_observe_context], ids=["sync", "async"]
)
def test_the_context_dict_is_the_result_dict(task, timeout):
    task.using(metadata={"a": 1}).enqueue()
    assert new_worker(task_timeout=timeout).run_once() is True
    assert STATE["contexts"] == [
        {"is_ox_context": True, "is_ox_result": True, "same_dict": True, "bound": True}
    ]


@pytest.mark.django_db
def test_the_context_dict_is_the_result_dict_under_run_tasks():
    mt.observe_context.using(metadata={"a": 1}).enqueue()
    run_tasks()
    assert STATE["contexts"] == [
        {"is_ox_context": True, "is_ox_result": True, "same_dict": True, "bound": True}
    ]
