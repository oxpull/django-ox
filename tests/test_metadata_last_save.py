"""
The save the worker makes at the end of an attempt is the attempt's last, as
far as write()'s check can make it so.

- The handle is ended as that save begins. A save that reaches write()'s
  check after that, even one prepared before it, is refused with the
  RuntimeError of a save after the attempt ended, and sends nothing: so is
  one that arrives while the last save's own UPDATE is on its way, and one
  that arrives after it and before the outcome is written.
- What is not held back is a save already past that check, sent from a
  thread the task did not join: that one can still land after the last
  save. The docs ask a task to join such threads.
  tests/test_metadata_attempt_lifecycle.py holds the case where it matches
  nothing because the outcome has been written.

Worker-path tests are transactional, so the worker writes in autocommit as
it does in production. Every order here is set with Events.
"""

import logging
import threading

import pytest

from django_ox import worker as worker_module
from django_ox.exceptions import TaskLeaseLost
from django_ox.models import OxTask
from django_ox.worker import Worker

from . import metadata_last_save_tasks as lt
from .tasks import STATE


def new_worker():
    return Worker(backoff_initial=0, poll_interval=0.05)


def events(caplog, name):
    return [r for r in caplog.records if getattr(r, "event", None) == name]


@pytest.fixture
def held_save(monkeypatch):
    """
    Hold a save from any thread but the attempt's on its way into write(),
    after prepare() has cleaned it, until the test releases it.
    """
    for name in ("save_held", "release_save", "saver_done"):
        STATE[name] = threading.Event()
    write = worker_module._AttemptMetadata.write

    def held(self, cleaned):
        if threading.get_ident() != STATE.get("attempt_thread"):
            STATE["save_held"].set()
            assert STATE["release_save"].wait(30)
        return write(self, cleaned)

    monkeypatch.setattr(worker_module._AttemptMetadata, "write", held)


@pytest.fixture
def statements_sent(monkeypatch):
    """The thread of every metadata UPDATE sent, in order."""
    sent = []
    save = Worker._save_metadata

    def saving(self, db_task, cleaned):
        sent.append(threading.get_ident())
        return save(self, db_task, cleaned)

    monkeypatch.setattr(Worker, "_save_metadata", saving)
    return sent


def release_the_held_save():
    STATE["release_save"].set()
    assert STATE["saver_done"].wait(30)


def run_the_attempt():
    result = lt.returns_while_a_thread_saves.using(metadata={"total": 1}).enqueue()
    worker = new_worker()
    worker.execute(worker.claim_one())
    STATE["saver"].join(30)
    assert not STATE["saver"].is_alive()
    return OxTask.objects.get(pk=result.id)


def assert_refused_as_after_the_attempt(late):
    assert isinstance(late, RuntimeError), late
    assert not isinstance(late, TaskLeaseLost), late
    assert "after the attempt its context belongs to ended" in str(late)


@pytest.mark.django_db(transaction=True)
@pytest.mark.usefixtures("held_save")
def test_a_save_reaching_its_check_after_the_last_save_sends_nothing(
    monkeypatch, statements_sent, caplog
):
    # Released once the attempt's last save has landed and before the
    # outcome is written. The row is still RUNNING at the attempt's epoch,
    # so write()'s check is all that keeps the held save off it.
    caplog.set_level(logging.WARNING, logger="django_ox")
    write_outcome = Worker._write_outcome_reconnecting

    def released_first(self, db_task, **kwargs):
        release_the_held_save()
        return write_outcome(self, db_task, **kwargs)

    monkeypatch.setattr(Worker, "_write_outcome_reconnecting", released_first)
    row = run_the_attempt()

    assert_refused_as_after_the_attempt(STATE["late_save"])
    assert statements_sent == [STATE["attempt_thread"]]
    assert row.status == OxTask.Status.SUCCESSFUL
    assert row.metadata == {"total": 1, "step": 2}
    assert events(caplog, "task_metadata_lease_lost") == []


@pytest.mark.django_db(transaction=True)
@pytest.mark.usefixtures("held_save")
def test_a_save_reaching_its_check_while_the_last_save_is_sent_sends_nothing(
    monkeypatch, statements_sent, caplog
):
    # Released while the attempt's last save is on its way, its UPDATE run
    # and not yet returned: a save let through then lands after it, and the
    # finished row keeps the thread's older value.
    caplog.set_level(logging.WARNING, logger="django_ox")
    save = Worker._save_metadata

    def released_during_the_last_save(self, db_task, cleaned):
        landed = save(self, db_task, cleaned)
        if threading.get_ident() == STATE["attempt_thread"]:
            release_the_held_save()
        return landed

    monkeypatch.setattr(Worker, "_save_metadata", released_during_the_last_save)
    row = run_the_attempt()

    assert_refused_as_after_the_attempt(STATE["late_save"])
    assert statements_sent == [STATE["attempt_thread"]]
    assert row.status == OxTask.Status.SUCCESSFUL
    assert row.metadata == {"total": 1, "step": 2}
    assert events(caplog, "task_metadata_lease_lost") == []
