"""
The registry of running attempts in django_ox.metadata after a fork.

A fork copies the registry's lock as it was. If another thread of the parent
held it at that moment, no thread in the child can release it, so the child
must take a lock of its own, whether the fork ran the at-fork hooks
(os.fork(), as gunicorn forks) or not (libc's fork(), as uWSGI forks).
"""

import json
import os
import threading
from types import SimpleNamespace

import pytest

from django_ox import metadata
from django_ox.worker import Worker

from . import tasks
from .test_forked_worker import CHILD_CALL_LIMIT, LIMIT, Child

pytestmark = [
    pytest.mark.skipif(not hasattr(os, "fork"), reason="os.fork() is POSIX only"),
    # Python 3.12 warns when a process that has threads forks, and these
    # tests fork while a thread holds the lock on purpose.
    pytest.mark.filterwarnings("ignore::DeprecationWarning"),
]


def _run_once_and_report(worker, report):
    try:
        outcome = ["returned", repr(worker.run_once())]
    except BaseException as exc:
        outcome = ["raised", repr(exc)]
    report.write_text(json.dumps(outcome))


def _ask_the_registry_and_report(result, report):
    # No thread is started here, which a child forked by libc must not do.
    try:
        outcome = ["returned", repr(metadata._in_its_attempt(result))]
    except BaseException as exc:
        outcome = ["raised", repr(exc)]
    report.write_text(json.dumps(outcome))


def _in_a_child_while_the_lock_is_held(how, target, *args):
    holding = threading.Event()
    release = threading.Event()
    lock = metadata._attempts_guard()

    def hold():
        lock.acquire()
        holding.set()
        release.wait(LIMIT)
        lock.release()

    holder = threading.Thread(target=hold)
    holder.start()
    child = None
    try:
        assert holding.wait(LIMIT)
        child = Child(how, target, *args)
        returned = child.join(CHILD_CALL_LIMIT)
    finally:
        release.set()
        holder.join(LIMIT)
        if child is not None and child.join(10) is None:
            child.kill()
    return returned


@pytest.mark.django_db(transaction=True)
def test_a_child_forked_while_the_registry_lock_is_held_runs_a_context_task(tmp_path):
    report = tmp_path / "report.json"
    tasks.with_context.enqueue()
    worker = Worker(lock_timeout=300.0, backoff_initial=0)
    returned = _in_a_child_while_the_lock_is_held(
        "os.fork", _run_once_and_report, worker, report
    )
    assert returned == 0, "the child's run_once() was still waiting or failed"
    assert json.loads(report.read_text()) == ["returned", "True"]


def test_a_child_forked_by_libc_while_the_registry_lock_is_held_can_use_it(tmp_path):
    report = tmp_path / "report.json"
    result = object()
    ended = SimpleNamespace(closed=True)
    with metadata._attempts_guard():
        metadata._attempts[id(result)] = (result, ended)
    try:
        returned = _in_a_child_while_the_lock_is_held(
            "libc", _ask_the_registry_and_report, result, report
        )
    finally:
        with metadata._attempts_guard():
            metadata._attempts.pop(id(result), None)
    assert returned == 0, "the child's registry lookup was still waiting or failed"
    assert json.loads(report.read_text()) == ["returned", "False"]
