"""
A workflow node is never run inline on a connection out of autocommit with
no atomic block open.

OxpullWorker.run_once() refuses the call before it claims, and execute()
refuses a node claimed by hand, as django-ox's own worker does. In that mode
a node's claim would be the caller's uncommitted write, open to the same
losses as a plain task's (tests/test_callers_manual_transaction.py). A node
runs in autocommit; inside a caller's atomic block it is not supported
(docs/features/workflows.md).
"""

import pytest
from django.db import connection, transaction
from django.db.transaction import TransactionManagementError
from django.test.utils import CaptureQueriesContext

from django_ox.models import OxTask
from oxpull import workflows

from . import manual_transaction_tasks as mt
from . import tasks
from .test_workflows import flow_worker

pytestmark = pytest.mark.django_db(transaction=True)


def a_chain(name):
    flow = workflows.create(name)
    flow.add("parent", mt.catches_a_refused_statement, "parent")
    flow.add("child", tasks.step, "child", depends_on="parent")
    flow.seal()
    nodes = flow.node_ids()
    return nodes["parent"], nodes["child"]


def state(pk):
    found = OxTask.objects.get(pk=pk)
    return (found.status, found.attempts, found.lease_epoch)


def end_the_manual_transaction():
    """
    Roll the caller's transaction back and turn autocommit on again. Django's
    flags are put right first only if a regression left the connection
    marked as inside an atomic block that does not exist: without that the
    session could not end, and every later test on it would fail.
    """
    if connection.in_atomic_block and not connection.atomic_blocks:
        connection.in_atomic_block = False
    transaction.rollback()
    transaction.set_autocommit(True)


def test_a_workflow_node_is_not_claimed_in_a_manual_transaction():
    parent, child = a_chain("manual-transaction-run-once")
    worker = flow_worker()
    transaction.set_autocommit(False)
    try:
        driver = connection.connection
        with (
            CaptureQueriesContext(connection) as sent,
            pytest.raises(TransactionManagementError, match=r"^run_once\(\)"),
        ):
            worker.run_once()
        assert sent.captured_queries == []
        # Still the caller's transaction, which the caller can end.
        assert connection.connection is driver
        assert connection.get_autocommit() is False
        assert not connection.in_atomic_block
    finally:
        end_the_manual_transaction()
    assert state(parent) == (OxTask.Status.READY, 0, 0)
    assert OxTask.objects.get(pk=child).status == OxTask.Status.WAITING
    assert tasks.STATE.get("order", []) == []


def test_execute_refuses_a_node_claimed_before_autocommit_was_turned_off():
    parent, child = a_chain("manual-transaction-execute")
    worker = flow_worker()
    claimed = worker.claim_one()
    assert str(claimed.pk) == str(parent)
    transaction.set_autocommit(False)
    try:
        with pytest.raises(TransactionManagementError, match=r"^execute\(\)"):
            worker.execute(claimed, inline=True)
        assert not connection.in_atomic_block
    finally:
        end_the_manual_transaction()
    # The node never ran: its row keeps the lease it was granted, and its
    # child waits.
    assert state(parent) == (OxTask.Status.RUNNING, 1, 1)
    assert OxTask.objects.get(pk=child).status == OxTask.Status.WAITING
    assert tasks.STATE.get("order", []) == []
