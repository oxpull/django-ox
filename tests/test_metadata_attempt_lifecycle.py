"""
Task metadata at the edges of an attempt: as its handle is bound, once its
outcome is written, when the watchdog gives up on its thread, and where its
saves run inside a caller's transaction.

- An attempt is complete before it can be found by another attempt's bind,
  so its refresh guard holds whatever another thread does meanwhile.
- A save that comes after the attempt's own last save, the one just before
  the outcome write, is refused as a save after the attempt ended: a
  RuntimeError, and no word of a lost lease.
- The stuck-thread record hands its receivers what the row holds once the
  record is written, not what the thread had recorded as stored.
- Inside a caller's transaction, a save the task's own savepoint rollback
  undid is stored again at the end of the attempt, and an asave_metadata()
  that an event loop of the task's own sends to asgiref's thread is refused
  with a message that says so.

Worker-path tests are transactional, so the worker writes in autocommit as
it does in production. Attempts that must be held open block on an Event in
STATE; nothing here waits on a clock to decide an order.
"""

import logging
import threading

import pytest
from django.db import connection, connections, transaction

from django_ox import worker as worker_module
from django_ox.compat import default_task_backend, task_finished
from django_ox.exceptions import TaskLeaseLost
from django_ox.models import OxTask
from django_ox.testing import run_tasks
from django_ox.worker import Worker

from . import metadata_lifecycle_tasks as lt
from .conftest import wait_for
from .tasks import STATE
from .test_timeouts import interruptible_attempts  # noqa: F401


def new_worker(**kwargs):
    return Worker(backoff_initial=0, poll_interval=0.05, **kwargs)


def stored(pk):
    return OxTask.objects.values_list("metadata", flat=True).get(pk=pk)


def events(caplog, name):
    return [r for r in caplog.records if getattr(r, "event", None) == name]


def execute_in_thread(worker, db_task, idents=None, name=None):
    def run():
        if idents is not None:
            idents[name] = threading.get_ident()
        try:
            worker.execute(db_task)
        finally:
            connections.close_all()

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    return thread


# -- binding: an attempt is complete before another bind can see it --------------


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize(
    "beside", [False, True], ids=["after_it", "while_it_is_set_up"]
)
def test_another_attempts_bind_leaves_an_attempts_refresh_guard_in_place(
    monkeypatch, beside
):
    # A bind drops every entry whose handle reads as ended, and a handle read
    # as ended until its flags were set. Attempt A is held inside its own
    # set-up, at the one call there that a test can hold, until attempt B
    # has been set up beside it.
    worker = new_worker(concurrency=2)
    a = lt.changes_then_refreshes.enqueue()
    lt.starts_beside_it.enqueue()
    claimed = {}
    for _ in range(2):
        db_task = worker.claim_one()
        claimed[db_task.task_path] = db_task

    real = worker_module._comparison_text
    a_held = threading.Event()
    b_bound = threading.Event()
    idents = {}

    def held(metadata):
        if threading.get_ident() == idents.get("a") and not a_held.is_set():
            a_held.set()
            if beside:
                assert b_bound.wait(10)
        elif threading.get_ident() == idents.get("b"):
            b_bound.set()
        return real(metadata)

    monkeypatch.setattr(worker_module, "_comparison_text", held)
    one = execute_in_thread(
        worker, claimed[lt.changes_then_refreshes.module_path], idents, "a"
    )
    assert a_held.wait(10)
    two = execute_in_thread(
        worker, claimed[lt.starts_beside_it.module_path], idents, "b"
    )
    two.join(10)
    one.join(10)
    assert not one.is_alive() and not two.is_alive()

    row = OxTask.objects.get(pk=a.id)
    assert row.status == OxTask.Status.SUCCESSFUL
    # refresh() inside the attempt left the dict the task is changing alone.
    assert row.return_value == {"mine": 1}
    assert row.metadata == {"mine": 1}


# -- after the outcome is written ---------------------------------------------------


@pytest.mark.django_db(transaction=True)
def test_a_save_while_task_finished_receivers_run_is_refused_as_after_the_attempt(
    caplog,
):
    # A task_finished receiver that takes its time is the window: the outcome
    # is written and the attempt has not returned.
    caplog.set_level(logging.WARNING, logger="django_ox")
    STATE["outcome_written"] = threading.Event()
    STATE["saver_done"] = threading.Event()

    def slow_receiver(sender, task_result, **kwargs):
        STATE["outcome_written"].set()
        assert STATE["saver_done"].wait(30)

    result = lt.leaves_a_saver_behind.using(metadata={"total": 1}).enqueue()
    worker = new_worker()
    task_finished.connect(slow_receiver)
    try:
        worker.execute(worker.claim_one())
    finally:
        task_finished.disconnect(slow_receiver)

    late = STATE["late_save"]
    assert isinstance(late, RuntimeError), late
    assert not isinstance(late, TaskLeaseLost)
    assert "after the attempt" in str(late)
    assert events(caplog, "task_metadata_lease_lost") == []
    row = OxTask.objects.get(pk=result.id)
    assert row.status == OxTask.Status.SUCCESSFUL
    assert row.metadata == {"total": 1}


@pytest.mark.django_db(transaction=True)
def test_a_save_whose_statement_lands_after_the_outcome_is_refused_and_logs_nothing(
    monkeypatch, caplog
):
    # The save passed every check while the attempt ran. Its statement is
    # held until the outcome is written, and then matches nothing: not a lost
    # lease, a save after the attempt ended.
    caplog.set_level(logging.WARNING, logger="django_ox")
    for name in ("save_held", "outcome_written", "saver_done"):
        STATE[name] = threading.Event()
    real = worker_module._AttemptMetadata._store_elsewhere

    def held(self, conn, cleaned):
        STATE["save_held"].set()
        assert STATE["outcome_written"].wait(30)
        return real(self, conn, cleaned)

    monkeypatch.setattr(worker_module._AttemptMetadata, "_store_elsewhere", held)

    def slow_receiver(sender, task_result, **kwargs):
        STATE["outcome_written"].set()
        assert STATE["saver_done"].wait(30)

    result = lt.returns_while_a_threads_save_is_held.using(
        metadata={"total": 1}
    ).enqueue()
    worker = new_worker()
    task_finished.connect(slow_receiver)
    try:
        worker.execute(worker.claim_one())
    finally:
        task_finished.disconnect(slow_receiver)

    late = STATE["late_save"]
    assert isinstance(late, RuntimeError), late
    assert not isinstance(late, TaskLeaseLost)
    assert events(caplog, "task_metadata_lease_lost") == []
    row = OxTask.objects.get(pk=result.id)
    assert row.status == OxTask.Status.SUCCESSFUL
    # The thread changed the dict while the attempt ran, so the attempt's own
    # last save stored it; the late statement stored nothing.
    assert row.metadata == {"total": 1, "late": True}


# -- the watchdog gives up on the thread --------------------------------------------


needs_row_locks = pytest.mark.skipif(
    connection.vendor == "sqlite", reason="needs a row lock another session holds"
)


@needs_row_locks
@pytest.mark.django_db(transaction=True)
@pytest.mark.usefixtures("interruptible_attempts")
def test_a_stuck_records_receivers_see_what_the_row_holds_after_it(caplog):
    # The thread's save waits on a row lock another session holds, which is
    # a long database statement. The watchdog records the attempt as failed
    # while the save waits, and the save lands before that record does.
    caplog.set_level(logging.WARNING, logger="django_ox")
    for name in ("about_to_save", "lock_held", "drop_lock"):
        STATE[name] = threading.Event()
    received = []

    def receiver(sender, task_result, **kwargs):
        received.append(dict(task_result.metadata))

    result = lt.saves_into_a_held_row_lock.using(metadata={"total": 1}).enqueue()
    # Its last attempt, so the stuck record is FAILED and task_finished is sent.
    OxTask.objects.filter(pk=result.id).update(attempts=2)

    def hold_the_lock():
        try:
            assert STATE["about_to_save"].wait(30)
            with transaction.atomic():
                list(OxTask.objects.select_for_update().filter(pk=result.id))
                STATE["lock_held"].set()
                assert STATE["drop_lock"].wait(60)
        finally:
            connections.close_all()

    holder = threading.Thread(target=hold_the_lock, daemon=True)
    holder.start()
    worker = new_worker(task_timeout=0.3, task_timeout_grace=0.3)
    db_task = worker.claim_one()
    task_finished.connect(receiver)
    try:
        attempt = execute_in_thread(worker, db_task)
        # The watchdog has read the attempt's instance and gone on to record.
        assert wait_for(lambda: events(caplog, "task_stuck"), timeout=30)
        STATE["drop_lock"].set()
        holder.join(30)
        attempt.join(30)
        assert wait_for(lambda: received, timeout=30)
    finally:
        STATE["drop_lock"].set()
        STATE["lock_held"].set()
        task_finished.disconnect(receiver)
        holder.join(30)

    row = OxTask.objects.get(pk=result.id)
    assert row.status == OxTask.Status.FAILED
    assert row.metadata == {"total": 1, "phase": "in-flight"}
    assert received == [row.metadata]


# -- a caller's transaction ------------------------------------------------------------


@pytest.mark.django_db
def test_run_tasks_stores_a_save_the_tasks_own_savepoint_rollback_undid():
    # transaction.savepoint() is a real savepoint inside the test's
    # transaction, and nothing tells the attempt it was rolled back. A
    # worker, in autocommit, keeps the save: savepoint() does nothing there.
    result = lt.saves_then_rolls_back_its_own_savepoint.using(
        metadata={"total": 1}
    ).enqueue()
    (ran,) = run_tasks(max_tasks=1)

    assert ran.status == "SUCCESSFUL"
    assert stored(result.id) == {"total": 1, "in_savepoint": 1}
    assert ran.metadata == {"total": 1, "in_savepoint": 1}
    assert default_task_backend.get_result(result.id).metadata == ran.metadata


@pytest.mark.django_db(transaction=True)
def test_run_once_in_a_callers_block_stores_a_save_the_tasks_savepoint_rollback_undid():
    result = lt.saves_then_rolls_back_its_own_savepoint.using(
        metadata={"total": 1}
    ).enqueue()
    with transaction.atomic():
        assert new_worker().run_once() is True
    assert stored(result.id) == {"total": 1, "in_savepoint": 1}


@pytest.mark.django_db(transaction=True)
def test_a_worker_keeps_a_save_made_under_savepoint_in_autocommit():
    result = lt.saves_then_rolls_back_its_own_savepoint.using(
        metadata={"total": 1}
    ).enqueue()
    worker = new_worker()
    worker.execute(worker.claim_one())
    assert stored(result.id) == {"total": 1, "in_savepoint": 1}


@pytest.mark.django_db
def test_asave_on_a_sync_tasks_own_loop_in_a_callers_transaction_names_that_case():
    # The write goes to asgiref's shared thread, whose connection cannot see
    # the claim the test's transaction holds. The task did not start that
    # thread, so the refusal says where it came from.
    lt.saves_on_its_own_event_loop.using(metadata={"total": 1}).enqueue()
    (ran,) = run_tasks(max_tasks=1)

    assert ran.status == "READY"
    (error,) = ran.errors
    assert error.exception_class_path == "builtins.RuntimeError"
    message = error.traceback.strip().splitlines()[-1]
    assert "asave_metadata()" in message
    assert "event loop" in message
    assert "asgiref" in message


@pytest.mark.django_db(transaction=True)
def test_asave_on_a_sync_tasks_own_loop_stores_on_a_worker():
    result = lt.saves_on_its_own_event_loop.using(metadata={"total": 1}).enqueue()
    worker = new_worker()
    worker.execute(worker.claim_one())
    row = OxTask.objects.get(pk=result.id)
    assert row.status == OxTask.Status.SUCCESSFUL
    assert row.metadata == {"total": 1, "from": "own-loop"}


@pytest.mark.django_db(transaction=True)
def test_once_a_thread_has_saved_an_unchanged_save_in_the_tasks_atomic_is_refused():
    # Once a thread the task started has saved, the record of what the row
    # holds is not trusted, and every save is sent. Sent inside the task's
    # own transaction, it would be invisible and hold the row's lock, so it
    # is refused there, unchanged or not.
    result = lt.saves_unchanged_in_its_own_atomic_after_a_thread_saved.enqueue()
    worker = new_worker()
    worker.execute(worker.claim_one())
    refused = STATE["unchanged_save"]
    assert isinstance(refused, RuntimeError), refused
    assert "inside a transaction the task opened" in str(refused)
    assert stored(result.id) == {"from": "thread"}
