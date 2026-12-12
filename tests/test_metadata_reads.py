"""
Task metadata, the read half: every result django-ox builds carries the row's
metadata, as a copy of its own.

The rows here get their metadata by a direct UPDATE, so these tests depend on
nothing but the read path.
"""

import pytest
from asgiref.sync import async_to_sync
from django.db import connections
from django.test.utils import CaptureQueriesContext

from django_ox import OxTaskResult
from django_ox.compat import default_task_backend
from django_ox.models import OxTask
from django_ox.results import task_result_from_db

from . import metadata_tasks

STORED = {"total": 10, "done": 4, "labels": ["a", "b"], "nested": {"ok": True}}


def a_row_holding(value):
    result = metadata_tasks.plain_ok.enqueue()
    OxTask.objects.filter(pk=result.id).update(metadata=value)
    return result


@pytest.mark.django_db
def test_get_result_aget_result_and_task_get_result_return_metadata():
    enqueued = a_row_holding(STORED)

    by_backend = default_task_backend.get_result(enqueued.id)
    by_backend_async = async_to_sync(default_task_backend.aget_result)(enqueued.id)
    by_task = metadata_tasks.plain_ok.get_result(enqueued.id)
    by_task_async = async_to_sync(metadata_tasks.plain_ok.aget_result)(enqueued.id)

    for result in (by_backend, by_backend_async, by_task, by_task_async):
        assert isinstance(result, OxTaskResult)
        assert result.metadata == STORED
    # The result enqueue() returned was built before the UPDATE, from the row
    # as enqueue wrote it.
    assert isinstance(enqueued, OxTaskResult)
    assert enqueued.metadata == {}


@pytest.mark.django_db
def test_refresh_and_arefresh_copy_metadata_in_one_query():
    result = metadata_tasks.plain_ok.enqueue()
    assert result.metadata == {}
    conn = connections["default"]

    OxTask.objects.filter(pk=result.id).update(metadata=STORED)
    with CaptureQueriesContext(conn) as captured:
        result.refresh()
    assert result.metadata == STORED
    assert len(captured) == 1, captured.captured_queries

    changed = {**STORED, "done": 9}
    OxTask.objects.filter(pk=result.id).update(metadata=changed)
    with CaptureQueriesContext(conn) as captured:
        async_to_sync(result.arefresh)()
    assert result.metadata == changed
    assert len(captured) == 1, captured.captured_queries

    # Core's attributes come across too, from the same read.
    OxTask.objects.filter(pk=result.id).update(status=OxTask.Status.FAILED)
    result.refresh()
    assert result.status == "FAILED"

    # And a row emptied back to NULL reads as empty.
    OxTask.objects.filter(pk=result.id).update(metadata=None)
    result.refresh()
    assert result.metadata == {}


@pytest.mark.django_db
def test_each_result_owns_its_copy():
    enqueued = a_row_holding(STORED)
    first = default_task_backend.get_result(enqueued.id)
    second = default_task_backend.get_result(enqueued.id)

    first.metadata["done"] = 99
    first.metadata["labels"].append("c")
    first.metadata["nested"]["ok"] = False

    assert second.metadata == STORED
    assert OxTask.objects.get(pk=enqueued.id).metadata == STORED

    # Results built from one instance do not share it either, nor share it
    # with the instance.
    db_task = OxTask.objects.get(pk=enqueued.id)
    one = task_result_from_db(db_task)
    two = task_result_from_db(db_task)
    one.metadata["labels"].append("z")
    assert two.metadata == STORED
    assert db_task.metadata == STORED

    # refresh() puts the stored value back over a local change.
    first.refresh()
    assert first.metadata == STORED


@pytest.mark.django_db
def test_a_deferred_instance_costs_no_query():
    enqueued = a_row_holding(STORED)
    deferred = OxTask.objects.defer("metadata").get(pk=enqueued.id)

    with CaptureQueriesContext(connections["default"]) as captured:
        result = task_result_from_db(deferred)
    assert len(captured) == 0, captured.captured_queries
    assert result.metadata == {}
    assert "metadata" not in deferred.__dict__


@pytest.mark.django_db
@pytest.mark.parametrize(
    "value", [[1, 2], "text", 7, True], ids=["array", "string", "number", "bool"]
)
def test_a_non_object_value_reads_empty(value):
    enqueued = a_row_holding(value)
    assert OxTask.objects.get(pk=enqueued.id).metadata == value

    result = default_task_backend.get_result(enqueued.id)
    assert result.metadata == {}
    enqueued.refresh()
    assert enqueued.metadata == {}
