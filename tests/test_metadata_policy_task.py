"""
A PolicyTask's metadata on its way to a backend: the copy using() keeps,
and the refusal of a backend that keeps no metadata, wherever the task meets
it.

The refusal comes when the task is built, and again when it is enqueued: a
task built under OxBackend keeps its alias, and override_settings() can point
that alias at one of the framework's stock backends before the enqueue.
"""

from types import MappingProxyType

import pytest
from asgiref.sync import async_to_sync
from django.test import override_settings

from django_ox.compat import (
    DUMMY_BACKEND_PATH,
    IMMEDIATE_BACKEND_PATH,
    InvalidTask,
    default_task_backend,
    task,
    task_backends,
    task_enqueued,
)

from .tasks import STATE

STOCK = [
    pytest.param(DUMMY_BACKEND_PATH, id="stock-dummy"),
    pytest.param(IMMEDIATE_BACKEND_PATH, id="stock-immediate"),
]


@task
def noted():
    STATE["ran"] = STATE.get("ran", 0) + 1
    return "ran"


@pytest.fixture
def announced():
    seen = []

    def receiver(sender, task_result, **kwargs):
        seen.append(task_result.id)

    task_enqueued.connect(receiver)
    yield seen
    task_enqueued.disconnect(receiver)


def stock(path):
    return override_settings(TASKS={"default": {"BACKEND": path}})


# -- the refusal at enqueue -------------------------------------------------------


@pytest.mark.parametrize("path", STOCK)
@pytest.mark.parametrize("call", ["enqueue", "aenqueue"])
def test_metadata_is_refused_before_a_stock_backend_sees_the_task(
    path, call, announced
):
    traced = noted.using(metadata={"trace_id": "abc"})
    with stock(path):
        enqueue = (
            traced.enqueue if call == "enqueue" else async_to_sync(traced.aenqueue)
        )
        with pytest.raises(InvalidTask, match=r"^Backend does not support metadata\.$"):
            enqueue()
        stored = getattr(task_backends["default"], "results", None)
    # Refused before the backend was called: nothing stored, announced or run.
    assert stored in (None, [])
    assert announced == []
    assert "ran" not in STATE


@pytest.mark.parametrize("path", STOCK)
def test_a_task_without_metadata_still_goes_to_a_stock_backend(path, announced):
    with stock(path):
        result = noted.enqueue()
    assert len(announced) == 1
    assert not hasattr(result, "metadata")


@pytest.mark.parametrize("path", STOCK)
def test_emptied_metadata_goes_to_a_stock_backend(path, announced):
    traced = noted.using(metadata={"trace_id": "abc"}).using(metadata={})
    with stock(path):
        traced.enqueue()
    assert len(announced) == 1


# -- the copy using() keeps -------------------------------------------------------


@pytest.mark.django_db
def test_using_copies_a_valid_value_that_deepcopy_cannot():
    mine = {"source": "upload", "frozen": MappingProxyType({"k": 1})}
    traced = noted.using(metadata=mine)
    assert traced.metadata is not mine
    mine["source"] = "changed after using()"
    mine["added"] = "after using()"
    result = traced.enqueue()
    stored = default_task_backend.get_result(result.id).metadata
    assert stored == {"source": "upload", "frozen": {"k": 1}}


def test_a_value_nothing_can_copy_is_refused_by_name():
    lazy = (n for n in range(3))
    with pytest.raises(InvalidTask, match="metadata must be JSON-serializable"):
        noted.using(metadata={"rows": lazy})
