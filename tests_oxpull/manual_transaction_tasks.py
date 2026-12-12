"""
Tasks for tests_oxpull/test_workflows_manual_transaction.py. Module-level, as
django.tasks requires.
"""

import contextlib

from django.db import DatabaseError, connection
from django.tasks import task

from .tasks import STATE


@task(backend="flows")
def catches_a_refused_statement(label):
    """
    Note the run, then catch a statement the database refuses. On PostgreSQL
    that aborts the transaction the statement ran in, the caller's own if
    the node ran in it. The refusal stops the node first, so no note is
    written.
    """
    STATE.setdefault("order", []).append(label)  # type: ignore[attr-defined]
    with contextlib.suppress(DatabaseError), connection.cursor() as cursor:
        cursor.execute("SELECT * FROM oxpull_manual_transaction_no_such_table")
    return label
