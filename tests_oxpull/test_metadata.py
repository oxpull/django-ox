"""
Task metadata on the optional app's rows: workflow nodes, batch members,
WAITING rows and unique enqueues. oxpull builds every task row through
django-ox's OxBackend._row and records a node's outcome through django-ox's
outcome write, so none of this is code of oxpull's own.
"""

import re

import pytest
from django.db import connections
from django.test.utils import CaptureQueriesContext

from django_ox.models import OxTask
from oxpull import batches, workflows
from oxpull.models import OxpullWorkflowNode

from . import metadata_tasks
from .test_workflows import drain, flow_worker
from .test_workflows_waiting import edge_marks, status_of

pytestmark = pytest.mark.django_db

READY = OxTask.Status.READY
WAITING = OxTask.Status.WAITING
SUCCESSFUL = OxTask.Status.SUCCESSFUL
FAILED = OxTask.Status.FAILED


def stored(result):
    return OxTask.objects.values_list("metadata", flat=True).get(pk=result.id)


def record_of(result):
    node = OxpullWorkflowNode.objects.get(task_id=result.id)
    return node.outcome, node.outcome_epoch, node.succeeded


def epoch_of(result):
    return OxTask.objects.get(pk=result.id).lease_epoch


# -- 16 -----------------------------------------------------------------------


def test_a_workflow_node_with_metadata_records_its_outcome_as_before():
    flow = workflows.create("metadata-succeeds")
    parent = flow.add(
        "parent",
        metadata_tasks.node_updates_metadata.using(metadata={"total": 1}),
        "parent",
    )
    child = flow.add("child", metadata_tasks.node_step, "child", depends_on="parent")
    worker = flow_worker()

    conn = connections[worker._db_alias]
    with CaptureQueriesContext(conn) as captured:
        assert worker.run_once() is True
    assert record_of(parent) == (SUCCESSFUL, epoch_of(parent), True)
    assert edge_marks(child) == [True]
    assert status_of(child) == READY
    assert stored(parent) == {"total": 1, "ran": "parent"}

    # The save is its own statement, before the node's outcome transaction,
    # and nothing in that transaction names the column.
    sql = [q["sql"] for q in captured.captured_queries]
    saves = [
        s
        for s in sql
        if s.lstrip().upper().startswith("UPDATE")
        and ('"metadata"' in s or "`metadata`" in s)
    ]
    assert len(saves) == 1
    outcome = next(
        i
        for i, s in enumerate(sql)
        if s.lstrip().upper().startswith("UPDATE")
        and re.search(r"""["`]status["`] = 'SUCCESSFUL'""", s)
    )
    assert sql.index(saves[0]) < outcome


def test_a_failing_workflow_node_with_metadata_records_the_failure_as_before():
    flow = workflows.create("metadata-fails")
    root = flow.add(
        "root",
        metadata_tasks.node_updates_metadata_and_fails.using(metadata={"n": 1}),
        "root",
    )
    child = flow.add("child", metadata_tasks.node_step, "child", depends_on="root")
    worker = flow_worker()
    drain(worker)
    assert status_of(root) == FAILED
    assert record_of(root) == (FAILED, epoch_of(root), False)
    assert edge_marks(child) == [False]
    assert status_of(child) == WAITING
    assert stored(root) == {"n": 1, "ran": "root"}


# -- 32 -----------------------------------------------------------------------


def test_uniqueness_ignores_metadata():
    task = metadata_tasks.unique_with_metadata
    first = task.using(metadata={"by": "first"}).enqueue("key")
    second = task.using(metadata={"by": "second"}).enqueue("key")
    # One row; the second call got the holder's result, with the holder's
    # metadata, and its own metadata went nowhere.
    assert second.id == first.id
    assert OxTask.objects.filter(task_path=task.module_path).count() == 1
    assert second.metadata == {"by": "first"}
    assert stored(first) == {"by": "first"}
    # A different key is a different row, with its own.
    other = task.using(metadata={"by": "other"}).enqueue("other-key")
    assert other.id != first.id
    assert stored(other) == {"by": "other"}


def test_batch_members_workflow_nodes_and_waiting_rows_carry_it():
    batch = batches.create("metadata-members")
    member = batch.add(metadata_tasks.batch_member.using(metadata={"member": 1}), "a")
    assert member.metadata == {"member": 1}
    assert stored(member) == {"member": 1}

    flow = workflows.create("metadata-nodes")
    root = flow.add(
        "root", metadata_tasks.node_step.using(metadata={"node": "root"}), "root"
    )
    waiting = flow.add(
        "child",
        metadata_tasks.node_step.using(metadata={"node": "child"}),
        "child",
        depends_on="root",
    )
    assert stored(root) == {"node": "root"}
    assert status_of(waiting) == WAITING
    assert stored(waiting) == {"node": "child"}
    assert waiting.metadata == {"node": "child"}

    # Released and run, the WAITING row keeps what it was enqueued with.
    drain(flow_worker())
    assert status_of(waiting) == SUCCESSFUL
    assert stored(waiting) == {"node": "child"}
