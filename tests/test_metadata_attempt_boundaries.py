"""
Task metadata in the worker, where an attempt's saves meet what the attempt
does not own: its caller's transaction, threads the task starts, and a
connection the server can end.

- A value the attempt leaves as it found it is compared before any rule is
  applied, so it is never cleaned, sent, refused or reported.
- A caller's atomic block holds the claim as its own uncommitted write: a
  save from a thread the task started is refused at once, a save there runs
  in a savepoint, and one the database refuses costs no outcome.
- A save that a savepoint took with it under run_tasks() is not taken for
  stored.
- A save from a thread the task started leaves no connection behind, and
  saves from two threads leave the row with what the task left.
- A session the server ended under the attempt costs neither the outcome
  nor the metadata the task left.
- The record of a stuck attempt carries what its thread stored.
- The save at the end of an attempt is fenced like every other write.

Worker-path tests are transactional, so the worker writes in autocommit as
it does in production. Attempts that must be held open block on an Event in
STATE; nothing here waits on a clock to decide an order.
"""

import logging
import threading
from datetime import timedelta

import pytest
from asgiref.sync import SyncToAsync
from django.db import DatabaseError, connection, connections, transaction
from django.test.utils import CaptureQueriesContext
from django.utils import timezone

from django_ox import worker as worker_module
from django_ox.actions import discard, retry
from django_ox.compat import default_task_backend, task_finished
from django_ox.exceptions import TaskLeaseLost
from django_ox.models import OxTask
from django_ox.testing import run_tasks
from django_ox.worker import Worker

from . import metadata_boundary_tasks as rt
from . import metadata_tasks as mt
from .conftest import start_worker_thread, wait_for
from .tasks import STATE
from .test_timeouts import interruptible_attempts  # noqa: F401

needs_a_server = pytest.mark.skipif(
    connection.vendor == "sqlite", reason="needs a session the server can end"
)
pooled_only = pytest.mark.skipif(
    not connections["default"].settings_dict.get("OPTIONS", {}).get("pool"),
    reason="needs Django's PostgreSQL connection pool",
)


def new_worker(**kwargs):
    return Worker(backoff_initial=0, poll_interval=0.05, **kwargs)


def row(pk):
    return OxTask.objects.get(pk=pk)


def stored(pk):
    return OxTask.objects.values_list("metadata", flat=True).get(pk=pk)


def events(caplog, name):
    return [r for r in caplog.records if getattr(r, "event", None) == name]


def names_metadata(sql):
    return '"metadata"' in sql or "`metadata`" in sql


def metadata_updates(captured):
    return [
        q["sql"]
        for q in captured.captured_queries
        if q["sql"].lstrip().upper().startswith("UPDATE") and names_metadata(q["sql"])
    ]


def age_lease(pk, worker):
    stale = timezone.now() - timedelta(seconds=worker.lock_timeout + 10)
    OxTask.objects.filter(pk=pk).update(locked_at=stale, lease_expires_at=stale)


def in_a_thread(target):
    """Run `target` on a thread with connections of its own, and wait for it."""
    failed = []

    def run():
        try:
            target()
        except BaseException as exc:
            failed.append(exc)
        finally:
            connections.close_all()

    thread = threading.Thread(target=run, name="metadata-attempt")
    thread.start()
    thread.join(120)
    assert not thread.is_alive()
    if failed:
        raise failed[0]


def execute_in_thread(worker, db_task):
    def run():
        try:
            worker.execute(db_task)
        finally:
            connections.close_all()

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    return thread


def nested(depth):
    value = {"leaf": 1}
    for _ in range(depth - 1):
        value = {"down": value}
    return value


# -- a value the attempt leaves as it found it -----------------------------------


@pytest.fixture
def count_cleans(monkeypatch):
    """Every clean_metadata() call the worker makes while the test runs."""
    calls = []
    original = worker_module.clean_metadata

    def clean(value, *, max_bytes):
        calls.append(max_bytes)
        return original(value, max_bytes=max_bytes)

    monkeypatch.setattr(worker_module, "clean_metadata", clean)
    return calls


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize(
    "value",
    [{}, {"items": [{"i": i, "ok": True} for i in range(100)], "note": "x" * 500}],
    ids=["none", "some"],
)
def test_an_attempt_that_leaves_metadata_untouched_never_cleans_it(value, count_cleans):
    # 1.10.0 spent nothing on a column it did not have. The value is compared
    # with what the attempt started from, and that is all.
    result = rt.ignores_metadata.using(metadata=value).enqueue()
    worker = new_worker()
    db_task = worker.claim_one()
    with CaptureQueriesContext(connections[worker._db_alias]) as execute:
        worker.execute(db_task)
    assert count_cleans == []
    assert len(execute) == 1
    assert metadata_updates(execute) == []
    done = row(result.id)
    assert done.status == OxTask.Status.SUCCESSFUL
    # Empty metadata is stored as NULL.
    assert (done.metadata or {}) == value


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("task", [rt.ignores_metadata, rt.saves_without_changing])
def test_an_untouched_value_over_this_workers_limit_is_neither_sent_nor_reported(
    task, caplog, count_cleans
):
    # The row was enqueued under the default limit, and this worker runs with
    # a lower one: a limit lowered since, or a producer and a worker that
    # disagree. The attempt changes nothing, so there is nothing to refuse.
    caplog.set_level(logging.WARNING, logger="django_ox")
    value = {"note": "x" * 2000}
    result = task.using(metadata=value).enqueue()
    worker = new_worker()
    worker._metadata_max_bytes = 1024
    db_task = worker.claim_one()
    with CaptureQueriesContext(connections[worker._db_alias]) as execute:
        worker.execute(db_task)

    assert events(caplog, "task_metadata_unsaved") == []
    assert count_cleans == []
    assert len(execute) == 1
    assert metadata_updates(execute) == []
    if task is rt.saves_without_changing:
        assert "save_error" not in STATE
        assert STATE["save_statements"] == 0
    done = row(result.id)
    assert done.status == OxTask.Status.SUCCESSFUL
    assert done.metadata == value


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("task", [rt.ignores_metadata, rt.saves_without_changing])
def test_an_untouched_value_the_rules_refuse_is_neither_sent_nor_reported(task, caplog):
    # A value written around django-ox, nested deeper than the rules allow.
    caplog.set_level(logging.WARNING, logger="django_ox")
    value = nested(40)
    result = task.enqueue()
    OxTask.objects.filter(pk=result.id).update(metadata=value)
    worker = new_worker()
    db_task = worker.claim_one()
    with CaptureQueriesContext(connections[worker._db_alias]) as execute:
        worker.execute(db_task)

    assert events(caplog, "task_metadata_unsaved") == []
    assert len(execute) == 1
    assert metadata_updates(execute) == []
    if task is rt.saves_without_changing:
        assert "save_error" not in STATE
        assert STATE["save_statements"] == 0
    done = row(result.id)
    assert done.status == OxTask.Status.SUCCESSFUL
    assert done.metadata == value


@pytest.mark.django_db(transaction=True)
def test_an_attempt_on_an_instance_without_the_column_loaded_reads_nothing_more():
    # What the row holds is read from what the instance has loaded, never
    # through the field, which would fetch a deferred one.
    result = rt.ignores_metadata.using(metadata={"total": 3}).enqueue()
    worker = new_worker()
    claimed = worker.claim_one()
    db_task = OxTask.objects.defer("metadata").get(pk=claimed.pk)
    assert "metadata" not in db_task.__dict__
    with CaptureQueriesContext(connections[worker._db_alias]) as execute:
        worker.execute(db_task)

    assert len(execute) == 1
    assert metadata_updates(execute) == []
    done = row(result.id)
    assert done.status == OxTask.Status.SUCCESSFUL
    assert done.metadata == {"total": 3}


@pytest.mark.django_db(transaction=True)
def test_a_changed_value_over_the_limit_is_still_refused(caplog):
    # Comparing first changes nothing for a value the attempt did change: the
    # explicit save raises, and the save at the end is reported and skipped.
    caplog.set_level(logging.WARNING, logger="django_ox")
    value = {"note": "x" * 2000}
    result = rt.changes_then_saves.using(metadata=value).enqueue(done=1)
    worker = new_worker()
    worker._metadata_max_bytes = 1024
    assert worker.run_once() is True

    error = STATE["save_error"]
    assert isinstance(error, ValueError)
    assert "1024" in str(error)
    (unsaved,) = events(caplog, "task_metadata_unsaved")
    assert unsaved.reason == "too_large"
    assert "left metadata that was not saved" in unsaved.getMessage()
    done = row(result.id)
    assert done.status == OxTask.Status.SUCCESSFUL
    assert done.metadata == value


@pytest.mark.django_db(transaction=True)
def test_true_for_one_is_a_change_though_the_two_compare_equal():
    # {"flag": True} == {"flag": 1} in Python. The comparison that skips the
    # save is by type as well, or this change would never be stored.
    result = rt.swaps_one_for_true.using(metadata={"flag": 1}).enqueue()
    assert new_worker().run_once() is True
    assert stored(result.id)["flag"] is True
    assert default_task_backend.get_result(result.id).metadata["flag"] is True


# -- a caller that took its connection out of autocommit -------------------------


class _Undo(Exception):
    pass


def _run_once_then_roll_back(caller):
    """
    run_once() in the caller's atomic block, which the caller then rolls
    back. A connection out of autocommit with no block is refused before the
    claim, tests/test_callers_manual_transaction.py.
    """
    assert caller == "atomic"
    worker = new_worker()
    try:
        with transaction.atomic():
            assert worker.run_once() is True
            raise _Undo
    except _Undo:
        pass


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("caller", ["atomic"])
def test_a_save_begun_in_a_rolled_back_attempt_never_lands_on_the_next_claim(
    caller, monkeypatch
):
    # A claim rolled back with its caller's transaction gives its epoch back,
    # and the next claim is granted the same pair. A helper thread's save
    # that began in the first attempt must never be sent: once the pair is
    # another attempt's, the fence alone would let it land.
    STATE["helper_at_update"] = threading.Event()
    STATE["go_helper"] = threading.Event()
    original = Worker._save_metadata

    def save(self, db_task, cleaned):
        if threading.current_thread().name == "metadata-helper":
            STATE["helper_at_update"].set()
            # Stands for whatever makes the statement late: the thread's
            # connect, or its wait on the caller's lock.
            assert STATE["go_helper"].wait(60)
        return original(self, db_task, cleaned)

    monkeypatch.setattr(Worker, "_save_metadata", save)
    result = rt.leaves_a_helper_saving.enqueue()
    try:
        _run_once_then_roll_back(caller)
        before = row(result.id)
        assert (before.status, before.lease_epoch, before.metadata) == (
            OxTask.Status.READY,
            0,
            None,
        )
        claimed = new_worker().claim_one()
        assert (str(claimed.pk), claimed.lease_epoch) == (str(result.id), 1)
    finally:
        STATE["go_helper"].set()
        STATE["helper"].join(60)

    # The second claim has saved nothing, so the row holds nothing.
    assert stored(result.id) is None
    assert "helper_saved" not in STATE
    error = STATE["helper_error"]
    assert isinstance(error, RuntimeError)
    assert "from a thread other than the one running task" in str(error)


@pytest.mark.django_db(transaction=True)
def test_a_helper_threads_save_is_refused_at_once_inside_a_callers_atomic_block(
    caplog,
):
    # No other connection can see the claim. Sent anyway, the statement
    # would match nothing on PostgreSQL, which reads as a lost lease and
    # stops every later save of the attempt, and would wait on the caller's
    # lock on MySQL and SQLite.
    caplog.set_level(logging.WARNING, logger="django_ox")
    result = mt.save_from_another_thread.enqueue()
    worker = new_worker()
    with transaction.atomic():
        assert worker.run_once() is True

    (error,) = STATE["thread_errors"]
    assert isinstance(error, RuntimeError)
    assert not isinstance(error, TaskLeaseLost)
    assert "from a thread other than the one running task" in str(error)
    assert STATE["helper_alive"] is False
    assert events(caplog, "task_metadata_lease_lost") == []
    # The attempt itself stored the value at its end.
    done = row(result.id)
    assert done.status == OxTask.Status.SUCCESSFUL
    assert done.metadata == {"from": "thread"}


class _RefusedSave(Worker):
    """A worker whose metadata write meets a statement the database refuses."""

    calls = 0

    def _save_metadata(self, db_task, cleaned):
        type(self).calls += 1
        with connections[self._db_alias].cursor() as cursor:
            cursor.execute("SELECT * FROM ox_no_such_table_for_metadata")
        raise AssertionError("unreachable")


@pytest.fixture
def refused_save():
    _RefusedSave.calls = 0
    return _RefusedSave


@pytest.mark.django_db(transaction=True)
def test_a_refused_save_does_not_cost_the_outcome_inside_a_callers_atomic_block(
    refused_save, caplog
):
    # On PostgreSQL a refused statement aborts the caller's transaction
    # unless it runs in a savepoint, and the outcome write after it would be
    # refused too. In its savepoint, the save fails alone.
    caplog.set_level(logging.WARNING, logger="django_ox")
    result = mt.update_metadata.using(metadata={"total": 1}).enqueue(done=1)
    worker = refused_save(backoff_initial=0, poll_interval=0.05)
    with transaction.atomic():
        assert worker.run_once() is True

    (unsaved,) = events(caplog, "task_metadata_unsaved")
    assert unsaved.reason == "write_failed"
    assert events(caplog, "task_lease_lost") == []
    done = row(result.id)
    assert (done.status, done.attempts) == (OxTask.Status.SUCCESSFUL, 1)
    assert done.metadata == {"total": 1}


@pytest.mark.django_db(transaction=True)
def test_a_save_in_a_callers_atomic_block_runs_in_a_savepoint():
    result = mt.update_metadata.using(metadata={"total": 1}).enqueue(done=1)
    worker = new_worker()
    conn = connections[worker._db_alias]
    with transaction.atomic(), CaptureQueriesContext(conn) as captured:
        assert worker.run_once() is True

    verbs = [q["sql"].lstrip().split(None, 1)[0].upper() for q in captured]
    (at,) = [
        i
        for i, q in enumerate(captured.captured_queries)
        if q["sql"].lstrip().upper().startswith("UPDATE") and names_metadata(q["sql"])
    ]
    assert verbs[at - 1 : at + 2] == ["SAVEPOINT", "UPDATE", "RELEASE"]
    assert row(result.id).metadata == {"total": 1, "done": 1}


# -- run_tasks(): a save the body's savepoint took with it -----------------------


@pytest.mark.django_db
@pytest.mark.parametrize(
    "task",
    [rt.saves_then_duplicates_a_user, rt.saves_then_runs_a_refused_statement],
    ids=["duplicate_key", "refused_statement"],
)
def test_run_tasks_returns_what_the_row_holds_after_the_bodys_savepoint_is_rolled_back(
    task,
):
    # A duplicate key from Model.save() marks the transaction for rollback on
    # every database, and a refused statement aborts it on PostgreSQL. The
    # body's savepoint is rolled back, and the explicit save with it. The
    # worker still has the dict, and stores it where it records the failure,
    # outside that savepoint: what a worker, in autocommit, would hold.
    result = task.using(metadata={"total": 9}).enqueue()
    (ran,) = run_tasks(max_tasks=1)

    assert ran.status == "READY"
    assert stored(result.id) == {"total": 9, "done": 5}
    assert ran.metadata == {"total": 9, "done": 5}
    assert default_task_backend.get_result(result.id).metadata == ran.metadata


@pytest.mark.django_db
def test_run_tasks_returns_what_the_row_holds_after_a_callback_is_rolled_back(caplog):
    # A commit callback runs in a savepoint of its own under run_tasks(), and
    # one that raises is rolled back, a save it made included. On a worker
    # the callback runs in autocommit and the save is kept, so the end of
    # the attempt stores the dict here as well.
    caplog.set_level(logging.WARNING, logger="django_ox")
    result = rt.saves_in_a_commit_callback_that_fails.enqueue()
    (ran,) = run_tasks(max_tasks=1)

    assert len(events(caplog, "run_tasks_callback_failed")) == 1
    assert ran.status == "SUCCESSFUL"
    assert stored(result.id) == {"done": 2}
    assert ran.metadata == {"done": 2}


@pytest.mark.django_db
def test_a_save_under_run_tasks_is_not_sent_again_when_nothing_was_rolled_back():
    # A failure that is no database error keeps the body's writes, the save
    # among them, so the end of the attempt has nothing to send.
    result = rt.saves_then_fails.using(metadata={"total": 9}).enqueue()
    with CaptureQueriesContext(connections["default"]) as captured:
        (ran,) = run_tasks(max_tasks=1)

    assert len(metadata_updates(captured)) == 1
    assert ran.metadata == {"total": 9, "done": 5}
    assert stored(result.id) == {"total": 9, "done": 5}


# -- threads the task starts -----------------------------------------------------


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize(
    "query_first", [False, True], ids=["opened_by_the_save", "own"]
)
def test_a_helper_threads_save_closes_the_connection_it_opened(query_first):
    # The worker closes its pool threads' connections between tasks and has
    # no hold on a thread the task started. A connection the save opened
    # there is closed by the save; one the thread had already is its own.
    result = rt.helper_saves_and_reports.enqueue(query_first)
    assert new_worker().run_once() is True

    report = STATE["helper_report"]
    assert "error" not in report
    assert report["open_before"] is query_first
    assert report["open_after"] is query_first
    assert stored(result.id) == {"from": "helper"}


@pytest.mark.django_db(transaction=True)
def test_asave_from_a_loop_of_the_tasks_own_leaves_no_connection_on_asgirefs_thread():
    # With no async_to_sync above the coroutine, asgiref runs the write on
    # its one shared thread, which lives as long as the process.
    shared = SyncToAsync.single_thread_executor
    shared.submit(connections.close_all).result(30)
    result = rt.runs_its_own_loop.enqueue()
    assert new_worker().run_once() is True

    assert stored(result.id) == {"n": 1}
    still_open = shared.submit(
        lambda: connections["default"].connection is not None
    ).result(30)
    assert still_open is False


@pooled_only
@pytest.mark.django_db(transaction=True)
def test_saves_from_helper_threads_leave_the_pool_whole(caplog):
    # Each helper thread took a connection from the pool for its save and
    # kept it after it exited. Two such tasks emptied a pool of four, and the
    # worker could record no outcome, these tasks' or any other's.
    caplog.set_level(logging.WARNING, logger="django_ox")
    fan_out = [rt.fan_out_saving.enqueue(4).id for _ in range(2)]
    worker = Worker(concurrency=2, poll_interval=0.05, backoff_initial=0)
    start_worker_thread(worker)

    def settled(ids):
        return OxTask.objects.filter(pk__in=ids, status="SUCCESSFUL").count()

    assert wait_for(lambda: settled(fan_out) == 2, timeout=25)
    plain = [mt.plain_ok.enqueue().id for _ in range(6)]
    assert wait_for(lambda: settled(plain) == 6, timeout=25)
    worker.request_stop()

    assert STATE.get("fan_out_errors", []) == []
    assert [stored(pk) for pk in fan_out] == [{"done": 4}, {"done": 4}]
    assert events(caplog, "task_outcome_unrecorded") == []
    assert events(caplog, "task_metadata_unsaved") == []


@pytest.mark.django_db(transaction=True)
def test_two_threads_saving_leave_the_row_with_what_the_task_left(monkeypatch):
    # Each thread saves on a connection of its own, so the order the UPDATEs
    # land in and the order the threads record them can differ. Here B's
    # newer value lands first, A's older one after it, and B's record of its
    # own save is the last to be made.
    for name in ("start-a", "set-a", "start-b", "set-b", "b_landed", "a_done"):
        STATE[name] = threading.Event()
    order = []
    original = Worker._save_metadata

    def save(self, db_task, cleaned):
        me = threading.current_thread().name
        if me == "metadata-saver-a":
            # A holds its prepared value while B sets the dict and saves.
            STATE["start-b"].set()
            assert STATE["b_landed"].wait(30)
            landed = original(self, db_task, cleaned)
            order.append(("a", dict(cleaned.value)))
            return landed
        if me == "metadata-saver-b":
            landed = original(self, db_task, cleaned)
            order.append(("b", dict(cleaned.value)))
            STATE["b_landed"].set()
            # B's reply is slow: A's save completes before B records its own.
            assert STATE["a_done"].wait(30)
            return landed
        return original(self, db_task, cleaned)

    original_write = worker_module._AttemptMetadata.write

    def write(self, cleaned):
        try:
            return original_write(self, cleaned)
        finally:
            if threading.current_thread().name == "metadata-saver-a":
                STATE["a_done"].set()

    monkeypatch.setattr(Worker, "_save_metadata", save)
    monkeypatch.setattr(worker_module._AttemptMetadata, "write", write)

    result = rt.two_threads_save.enqueue()
    assert new_worker().run_once() is True

    assert STATE["errors"] == []
    assert order == [("b", {"done": 2}), ("a", {"done": 1})]
    assert STATE["final_dict"] == {"done": 2}
    done = row(result.id)
    assert done.status == OxTask.Status.SUCCESSFUL
    assert done.metadata == {"done": 2}


@pytest.mark.django_db(transaction=True)
def test_once_another_thread_has_saved_every_save_of_the_attempt_is_sent():
    # The rule that keeps the row right: what the attempt recorded as stored
    # is not taken for the row again, so a save of an unchanged dict is sent
    # as well, and so is the one at the end of the attempt.
    result = rt.saves_again_after_a_helper_saved.enqueue()
    worker = new_worker()
    db_task = worker.claim_one()
    with CaptureQueriesContext(connections[worker._db_alias]) as execute:
        worker.execute(db_task)

    assert STATE["helper_errors"] == []
    # Before the helper saved: one statement for two saves of one value.
    assert STATE["statements_before"] == 1
    assert STATE["statements_after"] == 1
    # The attempt's own two saves, the one at its end, and the outcome.
    assert len(metadata_updates(execute)) == 3
    assert len(execute) == 4
    assert stored(result.id) == {"own": 1, "from": "helper"}


# -- a session the server ends under the attempt ---------------------------------


@needs_a_server
@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("then", ["return", "fail"])
def test_metadata_left_on_a_lost_session_is_stored_on_a_new_connection(then, caplog):
    # The session ended while the task was not using it, so the save at the
    # end of the attempt is the first statement to find out. It goes once
    # more on a new connection, as the outcome write after it always could.
    caplog.set_level(logging.WARNING, logger="django_ox")
    result = rt.loses_its_session_then.using(metadata={"total": 10}).enqueue(then)
    worker = new_worker()
    in_a_thread(lambda: worker.execute(worker.claim_one()))

    done = row(result.id)
    assert done.status == (
        OxTask.Status.SUCCESSFUL if then == "return" else OxTask.Status.READY
    )
    assert done.metadata == {"total": 10, "done": 10}
    assert events(caplog, "task_metadata_unsaved") == []
    # One line for the loss, as an attempt with no metadata to save gets
    # from its outcome write, and after the outcome has landed.
    (reconnected,) = events(caplog, "task_outcome_reconnected")
    assert reconnected.levelno == logging.WARNING
    assert reconnected.task_id == str(result.id)
    assert reconnected.worker_id == worker.worker_id
    assert reconnected.outcome == str(done.status)
    assert reconnected.already_written is False
    assert "saving the metadata" in reconnected.getMessage()


class _LosesEverySession(Worker):
    """A worker whose metadata write finds its session ended, on every try."""

    calls = 0

    def _save_metadata(self, db_task, cleaned):
        type(self).calls += 1
        rt.end_own_session(self._db_alias)
        return super()._save_metadata(db_task, cleaned)


@needs_a_server
@pytest.mark.django_db(transaction=True)
def test_a_save_that_fails_on_both_connections_is_reported_once_and_dropped(caplog):
    # There is no third try. The connection the second try left unusable is
    # dropped before the task's backoff, which is task code on this thread,
    # and before the outcome write.
    caplog.set_level(logging.WARNING, logger="django_ox")
    _LosesEverySession.calls = 0
    task = rt.changes_then_fails_with_a_querying_backoff
    result = task.using(metadata={"total": 1}).enqueue()
    worker = _LosesEverySession(backoff_initial=0, poll_interval=0.05)
    in_a_thread(lambda: worker.execute(worker.claim_one()))

    assert _LosesEverySession.calls == 2
    (unsaved,) = events(caplog, "task_metadata_unsaved")
    assert unsaved.reason == "write_failed"
    assert unsaved.exc_info is not None
    message = unsaved.getMessage()
    assert "may or may not hold it" in message
    assert "recorded without it" not in message
    assert "on a new connection" in message
    # Nothing was recovered, so nothing says so: the error above is the
    # report, and the outcome write then met a connection that works.
    assert events(caplog, "task_outcome_reconnected") == []
    assert "backoff_error" not in STATE
    assert STATE["backoff_count"] == 1
    done = row(result.id)
    assert done.status == OxTask.Status.READY
    assert done.metadata == {"total": 1}


@pytest.mark.django_db(transaction=True)
def test_a_refused_statement_is_not_sent_twice(refused_save, caplog):
    # Only a lost connection earns the second try. A statement the database
    # refused leaves a connection that answers, and sending it again would
    # be refused again.
    caplog.set_level(logging.WARNING, logger="django_ox")
    result = mt.update_metadata.using(metadata={"total": 1}).enqueue(done=1)
    worker = refused_save(backoff_initial=0, poll_interval=0.05)
    assert worker.run_once() is True

    assert refused_save.calls == 1
    (unsaved,) = events(caplog, "task_metadata_unsaved")
    assert unsaved.reason == "write_failed"
    assert issubclass(unsaved.exc_info[0], DatabaseError)
    assert events(caplog, "task_outcome_reconnected") == []
    assert row(result.id).status == OxTask.Status.SUCCESSFUL


@needs_a_server
@pytest.mark.django_db(transaction=True)
def test_a_save_that_landed_and_lost_its_reply_is_not_reported_unsaved(caplog):
    # The UPDATE commits and the session ends before its reply is read. The
    # second try writes the same value under the same fence, and the record
    # the attempt keeps of the row is then the row.
    caplog.set_level(logging.WARNING, logger="django_ox")
    received = []
    fired = []

    def receiver(sender, task_result, **kwargs):
        received.append(task_result)

    def lose_the_reply(execute, sql, params, many, context):
        text = sql.lstrip().upper()
        if fired or not (text.startswith("UPDATE") and names_metadata(sql)):
            return execute(sql, params, many, context)
        fired.append(sql)
        execute(sql, params, many, context)
        rt.end_own_session(context["connection"].alias)
        # The statement committed on its own. Nothing of its reply reaches
        # the caller; the next read on the socket fails.
        return execute("SELECT 1", None, many, context)

    result = mt.update_metadata.using(metadata={"total": 2}).enqueue(done=2)
    worker = new_worker()

    def attempt():
        conn = connections[worker._db_alias]
        db_task = worker.claim_one()
        conn.execute_wrappers.append(lose_the_reply)
        try:
            worker.execute(db_task)
        finally:
            conn.execute_wrappers.remove(lose_the_reply)

    task_finished.connect(receiver)
    try:
        in_a_thread(attempt)
    finally:
        task_finished.disconnect(receiver)

    assert fired, "the seam never fired, so this run provoked nothing"
    done = row(result.id)
    assert done.status == OxTask.Status.SUCCESSFUL
    assert done.metadata == {"total": 2, "done": 2}
    assert events(caplog, "task_metadata_unsaved") == []
    assert len(events(caplog, "task_outcome_reconnected")) == 1
    assert [r.metadata for r in received] == [{"total": 2, "done": 2}]


@needs_a_server
@pytest.mark.django_db(transaction=True)
def test_the_second_try_is_fenced_like_the_first(caplog):
    # The session is lost and the row is taken, both before the first
    # attempt ends. Its save goes once more on a new connection, under the
    # same fence, and matches nothing.
    caplog.set_level(logging.WARNING, logger="django_ox")
    for name in ("running-1", "release-1", "running-2", "release-2"):
        STATE[name] = threading.Event()
    plan = {
        "1": {
            "set": {"by": "first", "stale": True},
            "lose_session": True,
            "end": "return",
        },
        "2": {"set": {"by": "second"}, "save": True, "end": "return"},
    }
    result = rt.straggler.using(metadata={"total": 1}).enqueue(plan)
    first, second = new_worker(), new_worker()
    one = execute_in_thread(first, first.claim_one())
    two = None
    try:
        assert STATE["running-1"].wait(30)
        age_lease(result.id, first)
        assert second.reap() == 1
        claimed = second.claim_one()
        assert claimed.attempts == 2
        two = execute_in_thread(second, claimed)
        assert STATE["running-2"].wait(30)
        before = row(result.id)
        assert before.metadata == {"total": 1, "by": "second"}

        STATE["release-1"].set()
        one.join(60)
        assert not one.is_alive()
        after = row(result.id)
        assert after.metadata == {"total": 1, "by": "second"}
        assert (after.status, after.lease_epoch) == (before.status, before.lease_epoch)
    finally:
        STATE["release-1"].set()
        STATE["release-2"].set()
        one.join(60)
        if two is not None:
            two.join(60)

    assert events(caplog, "task_metadata_unsaved") == []
    assert events(caplog, "task_outcome_reconnected") == []
    assert len(events(caplog, "task_lease_lost")) == 1


# -- the watchdog gives up on the thread -----------------------------------------


@pytest.mark.django_db(transaction=True)
def test_receivers_of_a_stuck_attempts_record_see_what_its_thread_stored(caplog):
    # The watchdog records a stuck attempt from a copy of the row taken when
    # the timeout was armed, before the body ran. The attempt's saves since
    # are on the attempt's own instance.
    caplog.set_level(logging.WARNING, logger="django_ox")
    STATE["release"] = threading.Event()
    STATE["saved"] = threading.Event()
    received = []

    def receiver(sender, task_result, **kwargs):
        received.append(task_result)

    result = rt.saves_then_sticks.using(metadata={"total": 1}).enqueue()
    # Its last attempt, so the stuck record is FAILED and task_finished is sent.
    OxTask.objects.filter(pk=result.id).update(attempts=2)
    worker = new_worker(task_timeout=0.2, task_timeout_grace=0.2)
    task_finished.connect(receiver)
    thread = execute_in_thread(worker, worker.claim_one())
    try:
        assert STATE["saved"].wait(20)
        assert wait_for(lambda: received, timeout=20)
    finally:
        STATE["release"].set()
        thread.join(30)
        task_finished.disconnect(receiver)
    assert not thread.is_alive()

    assert len(events(caplog, "task_stuck")) == 1
    done = row(result.id)
    assert done.status == OxTask.Status.FAILED
    # What the thread stored, and not the dict it may still be changing: the
    # task left one more key in it, unsaved.
    assert done.metadata == {"total": 1, "phase": "saved-explicitly"}
    (finished,) = received
    assert finished.status == "FAILED"
    assert finished.metadata == {"total": 1, "phase": "saved-explicitly"}


# -- the fence on the save at the end of an attempt ------------------------------


def _take_the_row(result_id, first, second, takeover):
    """Take the first attempt's row from it, and say whether it can be claimed."""
    if takeover == "reaped":
        age_lease(result_id, first)
        assert second.reap() == 1
        return True
    OxTask.objects.filter(pk=result_id).update(attempts=3)
    age_lease(result_id, first)
    assert second.reap() == 1
    assert row(result_id).status == OxTask.Status.LOST
    if takeover == "lost_then_retried":
        assert retry(result_id) is True
        return True
    assert discard(result_id) is True
    return False


@pytest.mark.django_db(transaction=True)
@pytest.mark.usefixtures("interruptible_attempts")
@pytest.mark.parametrize(
    ("end", "takeover"),
    [
        ("return", "reaped"),
        ("raise", "reaped"),
        ("timeout", "reaped"),
        ("return", "lost_then_retried"),
        ("return", "lost_then_discarded"),
    ],
)
def test_a_stragglers_save_at_its_end_never_lands_on_a_taken_row(end, takeover, caplog):
    # The first attempt changes its dict and never saves. Its row is taken,
    # and a second attempt saves a value of its own. Then the first attempt
    # ends: by returning, by raising, or by its timeout.
    caplog.set_level(logging.WARNING, logger="django_ox")
    for name in ("running-1", "release-1", "running-2", "release-2"):
        STATE[name] = threading.Event()
    # After an operator's retry the next claim is the row's fourth.
    STATE["running-4"] = STATE["running-2"]
    STATE["release-4"] = STATE["release-2"]
    mine = {"set": {"by": "second"}, "save": True, "end": "return"}
    plan = {
        "1": {"set": {"by": "first", "stale": True}, "end": end},
        "2": mine,
        "4": mine,
    }
    result = rt.straggler.using(metadata={"total": 1}).enqueue(plan)
    # The deadline passes while the first attempt waits to be released, and
    # the grace is long, so the watchdog never takes the thread for stuck.
    timeout = 0.2 if end == "timeout" else None
    first = new_worker(task_timeout=timeout, task_timeout_grace=60)
    second = new_worker()
    one = execute_in_thread(first, first.claim_one())
    two = None
    try:
        assert STATE["running-1"].wait(30)
        expected = {"total": 1}
        if _take_the_row(result.id, first, second, takeover):
            claimed = second.claim_one()
            assert claimed is not None
            two = execute_in_thread(second, claimed)
            assert STATE["running-2"].wait(30)
            expected = {"total": 1, "by": "second"}
        before = row(result.id)
        assert before.metadata == expected

        STATE["release-1"].set()
        one.join(60)
        assert not one.is_alive()
        after = row(result.id)
        assert after.metadata == expected
        assert (after.status, after.lease_epoch) == (before.status, before.lease_epoch)
    finally:
        STATE["release-1"].set()
        STATE["release-2"].set()
        one.join(60)
        if two is not None:
            two.join(60)

    # Fenced without a word of its own: the outcome write says it.
    assert events(caplog, "task_metadata_unsaved") == []
    assert events(caplog, "task_metadata_lease_lost") == []
    assert len(events(caplog, "task_lease_lost")) == 1
    assert len(events(caplog, "task_timed_out")) == (1 if end == "timeout" else 0)


@pytest.mark.django_db(transaction=True)
@pytest.mark.usefixtures("interruptible_attempts")
def test_a_thread_the_watchdog_gave_up_on_never_saves_onto_the_next_attempt(caplog):
    caplog.set_level(logging.WARNING, logger="django_ox")
    for name in ("running-1", "release-1", "running-2", "release-2"):
        STATE[name] = threading.Event()
    plan = {
        "1": {"set": {"by": "first", "stale": True}, "end": "return"},
        "2": {"set": {"by": "second"}, "save": True, "end": "return"},
    }
    result = rt.stuck_straggler.using(metadata={"total": 1}).enqueue(plan)
    first = new_worker(task_timeout=0.2, task_timeout_grace=0.2)
    second = new_worker()
    db_task = first.claim_one()
    epoch = db_task.lease_epoch
    one = execute_in_thread(first, db_task)
    two = None
    try:
        assert STATE["running-1"].wait(30)
        assert wait_for(lambda: row(result.id).lease_epoch == epoch + 1, timeout=20)
        assert stored(result.id) == {"total": 1}
        claimed = second.claim_one()
        assert claimed is not None and claimed.attempts == 2
        two = execute_in_thread(second, claimed)
        assert STATE["running-2"].wait(30)
        before = row(result.id)
        assert before.metadata == {"total": 1, "by": "second"}

        STATE["release-1"].set()
        one.join(60)
        assert not one.is_alive()
        after = row(result.id)
        assert after.metadata == {"total": 1, "by": "second"}
        assert (after.status, after.lease_epoch) == (before.status, before.lease_epoch)
    finally:
        STATE["release-1"].set()
        STATE["release-2"].set()
        one.join(60)
        if two is not None:
            two.join(60)

    assert events(caplog, "task_metadata_unsaved") == []
    assert len(events(caplog, "task_stuck")) == 1
