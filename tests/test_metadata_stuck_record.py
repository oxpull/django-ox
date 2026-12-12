"""
The record the watchdog writes for an attempt that did not stop, and when it
reads the task's metadata.

- An attempt that sent no save, a task without context or one that never
  saved, is recorded with the statements a real 1.10.0 sends for the same
  record: the stuck-thread scenarios of tests/metadata_statements.py,
  against the 1.10.0 process's capture of them.
- An attempt that sent a save is recorded with one read of the row's
  metadata, after the record's write has landed, so the result task_finished
  is sent with carries what the row holds.

Worker-path tests are transactional, so the worker writes in autocommit as
it does in production. A stuck attempt blocks in a C call until the test
releases it; nothing here waits on a clock to decide an order.
"""

import logging
import threading

import pytest
from django.db import connections
from django.test.utils import CaptureQueriesContext

from django_ox.compat import task_finished
from django_ox.models import OxTask
from django_ox.worker import Worker

from . import metadata_boundary_tasks as bt
from . import metadata_statements as ms
from . import metadata_tasks as mt
from .tasks import STATE
from .test_metadata_mixed_fleet import released_statements_fixture  # noqa: F401


def events(caplog, name):
    return [r for r in caplog.records if getattr(r, "event", None) == name]


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("outcome", ms.outcomes_for("stuck"))
@pytest.mark.parametrize("kind", ("plain", "context", "reads"))
@pytest.mark.parametrize("call", ms.CALLS["stuck"])
@pytest.mark.parametrize("with_metadata", [False, True], ids=["bare", "enqueued"])
def test_a_stuck_record_without_a_save_sends_what_1_10_0_sent(
    call, kind, outcome, with_metadata, released_statements
):
    metadata = {"trace_id": "t-1", "total": 5} if with_metadata else None
    sent = ms.masked(ms.capture("stuck", kind, outcome, call, metadata))
    key = ms.scenario_key("stuck", ms.BASELINE_KIND[kind], outcome, call)
    expected = ms.expected_now(released_statements[key], mode="stuck")

    # The scenario is the one its name says: the watchdog's record is the
    # last write, and it is the outcome the scenario names.
    assert OxTask.objects.get().status == ms.expected_status(outcome)
    assert sent == expected
    assert not [sql for sql in sent["execute"] if mt.names_metadata(sql)]


def capture_the_watchdogs_record(worker, done):
    """Capture Worker._handle_stuck's statements on the watchdog's thread."""
    recorded = []
    handle_stuck = worker._handle_stuck

    def record(watch):
        try:
            with CaptureQueriesContext(connections[worker._db_alias]) as captured:
                handle_stuck(watch)
            recorded.append([q["sql"] for q in captured.captured_queries])
        finally:
            done.set()

    worker._handle_stuck = record
    return recorded


def execute_in_thread(worker, db_task):
    def run():
        try:
            worker.execute(db_task)
        finally:
            connections.close_all()

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    return thread


@pytest.mark.django_db(transaction=True)
def test_a_stuck_record_after_a_save_reads_the_row_once(caplog):
    caplog.set_level(logging.WARNING, logger="django_ox")
    STATE["release"] = threading.Event()
    STATE["saved"] = threading.Event()
    received = []

    def receiver(sender, task_result, **kwargs):
        received.append(task_result.metadata)

    result = bt.saves_then_sticks.using(metadata={"total": 1}).enqueue()
    # Its last attempt, so the record is FAILED and task_finished is sent.
    OxTask.objects.filter(pk=result.id).update(attempts=2)
    worker = Worker(
        backoff_initial=0,
        poll_interval=0.05,
        task_timeout=ms.STUCK_TIMEOUT,
        task_timeout_grace=ms.STUCK_GRACE,
    )
    done = threading.Event()
    recorded = capture_the_watchdogs_record(worker, done)
    task_finished.connect(receiver)
    thread = execute_in_thread(worker, worker.claim_one())
    try:
        assert STATE["saved"].wait(30)
        assert done.wait(30)
    finally:
        STATE["release"].set()
        thread.join(30)
        task_finished.disconnect(receiver)
    assert not thread.is_alive()

    (statements,) = recorded
    reads = [sql for sql in statements if sql.lstrip().upper().startswith("SELECT")]
    assert len(statements) == 2, statements
    assert statements[0].lstrip().upper().startswith("UPDATE"), statements
    (read,) = reads
    assert mt.names_metadata(read), read
    assert received == [{"total": 1, "phase": "saved-explicitly"}]
    assert OxTask.objects.get(pk=result.id).status == OxTask.Status.FAILED
    assert len(events(caplog, "task_stuck")) == 1
