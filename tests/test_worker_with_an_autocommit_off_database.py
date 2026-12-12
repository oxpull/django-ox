"""
ox_worker runs every task that touches a database configured with
"AUTOCOMMIT": False and a persistent connection, as 1.10.0 does.

Such a connection stays open between tasks. close_old_connections(), which
a pool thread calls around each attempt, keeps a connection whose autocommit
is the configured one. The refusal of a manual transaction guards a caller's
transaction, and a pool thread has no caller, so the attempt the pool
dispatched is never refused for that connection. Refused there, every
attempt after the first on the thread would raise TransactionManagementError
without running. Its row would be left RUNNING for the reaper.

A run_tasks() drain runs every such task too. The inline calls, run_once(),
run_tasks() and an application's own execute(), check only the worker's
database. A connection to another database never stops them.

The second database is the suite's alt alias, which is SQLite under every
primary engine. What is tested is Django's handling of the connection,
which does not depend on the engine.
"""

import logging

import pytest
from django.db import connections

from django_ox.compat import task
from django_ox.models import OxTask
from django_ox.testing import run_tasks
from django_ox.worker import Worker

from .conftest import start_worker_thread
from .tasks import STATE

pytestmark = pytest.mark.django_db(transaction=True, databases=["default", "alt"])


@task
def touches_alt(label):
    """
    Read from alt, after noting whether this thread's connection to it was
    already open and out of autocommit.
    """
    alt = connections["alt"]
    STATE.setdefault("found", []).append(
        (label, alt.connection is not None and not alt.autocommit)
    )
    with alt.cursor() as cursor:
        cursor.execute("SELECT 1")
    STATE.setdefault("ran", []).append(label)
    return label


@pytest.fixture
def alt_with_autocommit_off():
    """
    alt as a project configures a database whose transactions it manages
    itself: AUTOCOMMIT off, and connections kept open. Every thread's
    wrapper reads this one settings dict when it connects.
    """
    alt = connections["alt"]
    saved = {key: alt.settings_dict[key] for key in ("AUTOCOMMIT", "CONN_MAX_AGE")}
    alt.close()
    alt.settings_dict.update(AUTOCOMMIT=False, CONN_MAX_AGE=None)
    try:
        yield alt
    finally:
        alt.close()
        alt.settings_dict.update(saved)


def test_ox_worker_runs_every_task_that_touches_it(alt_with_autocommit_off, caplog):
    results = [touches_alt.enqueue(f"t{n}") for n in range(4)]
    # Worker.run(), the loop ox_worker runs, with one pool thread, so every
    # task after the first finds the connection the first one left.
    worker = Worker(concurrency=1, poll_interval=0.02, batch=True)
    with caplog.at_level(logging.INFO, logger="django_ox"):
        thread = start_worker_thread(worker)
        thread.join(timeout=30)

    errors = [
        record.exc_info[1] if record.exc_info else record.getMessage()
        for record in caplog.records
        if getattr(record, "event", None) == "worker_error"
    ]
    assert errors == []
    assert not thread.is_alive(), "the batch never ended"
    rows = {
        str(pk): status for pk, status in OxTask.objects.values_list("pk", "status")
    }
    assert [rows[str(result.id)] for result in results] == [
        OxTask.Status.SUCCESSFUL
    ] * 4
    assert set(OxTask.objects.values_list("attempts", flat=True)) == {1}
    assert STATE["ran"] == ["t0", "t1", "t2", "t3"]
    # The configuration was in force: from the second task on, the pool
    # thread's connection to alt was already open and out of autocommit.
    assert STATE["found"] == [("t0", False), ("t1", True), ("t2", True), ("t3", True)]


def test_run_tasks_runs_every_task_that_touches_it(alt_with_autocommit_off):
    results = [touches_alt.enqueue(f"d{n}") for n in range(3)]

    assert len(run_tasks()) == 3

    rows = {
        str(pk): status for pk, status in OxTask.objects.values_list("pk", "status")
    }
    assert [rows[str(result.id)] for result in results] == [
        OxTask.Status.SUCCESSFUL
    ] * 3
    assert STATE["ran"] == ["d0", "d1", "d2"]
    # Each later claim met the connection to alt that the task before it
    # left open and out of autocommit.
    assert STATE["found"] == [("d0", False), ("d1", True), ("d2", True)]


@pytest.mark.parametrize("caller", ["run_once()", "run_tasks()", "execute()"])
def test_the_inline_calls_run_it_with_the_connection_open(
    alt_with_autocommit_off, caller
):
    result = touches_alt.enqueue("inline")
    worker = Worker(backoff_initial=0, poll_interval=0.05)
    claimed = worker.claim_one() if caller == "execute()" else None
    alt = alt_with_autocommit_off
    with alt.cursor() as cursor:
        cursor.execute("SELECT 1")
    assert alt.connection is not None and not alt.autocommit
    call = {
        "run_once()": worker.run_once,
        "run_tasks()": run_tasks,
        # The application's own call, without inline=True.
        "execute()": lambda: worker.execute(claimed),
    }[caller]

    call()

    assert STATE["ran"] == ["inline"]
    assert STATE["found"] == [("inline", True)]
    row = OxTask.objects.get(pk=result.id)
    assert (row.status, row.attempts) == (OxTask.Status.SUCCESSFUL, 1)
