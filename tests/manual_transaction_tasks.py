"""
Tasks for tests/test_callers_manual_transaction.py. Module-level, as
django.tasks requires. Each one notes in STATE that it ran, so a test can
show that a refused call never reached it.
"""

import contextlib
import time

from django.db import DatabaseError, close_old_connections, connection, transaction

from django_ox.compat import task

from .dead_connection_tasks import end_session, from_another_connection, session_id
from .tasks import STATE


def _ran(name):
    STATE.setdefault("ran", []).append(name)


@task
def records_that_it_ran():
    _ran("records_that_it_ran")
    return "ran"


@task
def turns_autocommit_off():
    """Leave the caller's connection out of autocommit, as a task can."""
    _ran("turns_autocommit_off")
    transaction.set_autocommit(False)
    return "off"


@task
def closes_old_connections():
    """Call close_old_connections(), as long-running task code does."""
    _ran("closes_old_connections")
    close_old_connections()
    return "closed"


@task(takes_context=True)
def changes_metadata_then_runs_past_its_timeout(context):
    """Change the dict, then run Python until the worker's TaskTimeout lands."""
    _ran("changes_metadata_then_runs_past_its_timeout")
    context.metadata["progress"] = "half"
    while True:
        time.sleep(0.005)


def _refused_statement():
    """On PostgreSQL the refused statement leaves the transaction aborted."""
    with connection.cursor() as cursor:
        cursor.execute("SELECT * FROM ox_manual_transaction_no_such_table")


@task
def catches_a_statement_the_database_refuses():
    _ran("catches_a_statement_the_database_refuses")
    with contextlib.suppress(DatabaseError):
        _refused_statement()
    return "caught"


@task(takes_context=True)
def changes_metadata_then_catches_a_refused_statement(context):
    _ran("changes_metadata_then_catches_a_refused_statement")
    context.metadata["progress"] = "half"
    with contextlib.suppress(DatabaseError):
        _refused_statement()
    return "caught"


@task(takes_context=True)
def changes_metadata_then_raises_after_a_refused_statement(context):
    _ran("changes_metadata_then_raises_after_a_refused_statement")
    context.metadata["progress"] = "half"
    _refused_statement()


@task(takes_context=True)
def changes_metadata_then_loses_its_connection(context):
    """Change the dict, then have the server end this thread's session."""
    _ran("changes_metadata_then_loses_its_connection")
    context.metadata["progress"] = "half"
    session = session_id()
    from_another_connection(lambda other: end_session(other, session))
    return "returned"


@task(takes_context=True)
def closes_its_callers_connection_then_saves(context):
    """
    Call close_old_connections(), as long-running task code does, and let a
    claim be tried from another thread while the connection is closed; then
    save and return. Inside an atomic block the close leaves the connection
    refusing every statement until the caller's block exits.
    """
    _ran("closes_its_callers_connection_then_saves")
    try:
        close_old_connections()
    finally:
        STATE["closed"].set()
    assert STATE["claimed_elsewhere"].wait(30)
    context.metadata["by"] = "first"
    context.save_metadata()
    return "first"


def rival_claims_from_another_thread(worker):
    """worker.claim_one() on a thread and a connection of its own."""
    claimed = []
    from_another_connection(lambda other: claimed.append(worker.claim_one()))
    (found,) = claimed
    return found
