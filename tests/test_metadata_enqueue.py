"""
Task metadata at enqueue: PolicyTask.metadata, using(metadata=...), the
validation OxBackend holds it to, and the one INSERT that stores it.
"""

import pickle

import pytest
from asgiref.sync import async_to_sync
from django.db import connections
from django.test import override_settings
from django.test.utils import CaptureQueriesContext

from django_ox import OxTaskResult, PolicyTask
from django_ox.bulk import enqueue_many
from django_ox.compat import (
    DUMMY_BACKEND_PATH,
    InvalidTask,
    Task,
    default_task_backend,
    task,
    task_backends,
)
from django_ox.models import OxTask
from django_ox.tasks import task_metadata

from . import metadata_tasks

TRACE = {"trace_id": "abc123", "tags": ("a", "b"), "n": 1}
STORED = {"trace_id": "abc123", "tags": ["a", "b"], "n": 1}


def statements(captured):
    return [q["sql"] for q in captured.captured_queries]


def verbs(captured):
    return [sql.lstrip().split(None, 1)[0].upper() for sql in statements(captured)]


# -- 30 -----------------------------------------------------------------------


@pytest.mark.django_db
def test_using_metadata_is_stored_by_the_one_insert():
    conn = connections["default"]
    with_metadata = metadata_tasks.plain_ok.using(metadata=TRACE)

    with CaptureQueriesContext(conn) as captured:
        result = with_metadata.enqueue()
    assert verbs(captured) == ["INSERT"], statements(captured)
    assert metadata_tasks.names_metadata(statements(captured)[0])
    assert isinstance(result, OxTaskResult)
    assert result.metadata == STORED
    assert OxTask.objects.get(pk=result.id).metadata == STORED

    with CaptureQueriesContext(conn) as captured:
        result = async_to_sync(with_metadata.aenqueue)()
    assert verbs(captured) == ["INSERT"], statements(captured)
    assert result.metadata == STORED
    assert OxTask.objects.get(pk=result.id).metadata == STORED

    with CaptureQueriesContext(conn) as captured:
        results = enqueue_many(with_metadata, [((), {}), ((), {}), ((), {})])
    # One INSERT for the three rows, inside enqueue_many's own atomic block.
    assert verbs(captured).count("INSERT") == 1, statements(captured)
    assert "UPDATE" not in verbs(captured), statements(captured)
    assert [r.metadata for r in results] == [STORED] * 3
    stored = OxTask.objects.filter(pk__in=[r.id for r in results])
    assert [row.metadata for row in stored] == [STORED] * 3

    # Each result owns its copy, and the task's own dict is untouched.
    results[0].metadata["n"] = 2
    assert results[1].metadata == STORED
    assert with_metadata.metadata == TRACE


@pytest.mark.django_db
def test_a_task_without_metadata_stores_null():
    result = metadata_tasks.plain_ok.enqueue()
    assert OxTask.objects.values_list("metadata", flat=True).get(pk=result.id) is None
    assert result.metadata == {}
    cleared = metadata_tasks.plain_ok.using(metadata=TRACE).using(metadata={})
    result = cleared.enqueue()
    assert OxTask.objects.values_list("metadata", flat=True).get(pk=result.id) is None


# -- 31 -----------------------------------------------------------------------


def test_using_metadata_none_keeps_empty_clears_and_a_dict_replaces():
    base = metadata_tasks.plain_ok
    assert isinstance(base, PolicyTask)
    assert base.metadata == {}

    traced = base.using(metadata={"trace_id": 123})
    assert traced.metadata == {"trace_id": 123}
    assert base.metadata == {}
    assert isinstance(traced, PolicyTask)

    # None keeps, along with any other change.
    assert traced.using(priority=1).metadata == {"trace_id": 123}
    assert traced.using(priority=1).priority == 1
    assert traced.using().metadata == {"trace_id": 123}
    # A dict replaces, never merges, and {} clears.
    assert traced.using(metadata={"other": 1}).metadata == {"other": 1}
    assert traced.using(metadata={}).metadata == {}
    # Both at once.
    both = base.using(queue_name="emails", metadata={"a": 1})
    assert (both.queue_name, both.metadata) == ("emails", {"a": 1})
    assert task_metadata(both) == {"a": 1}


def test_a_task_with_metadata_hashes_like_its_source_and_compares_unequal():
    base = metadata_tasks.plain_ok
    traced = base.using(metadata={"trace_id": 123})
    assert hash(traced) == hash(base)
    assert traced != base
    assert traced == base.using(metadata={"trace_id": 123})


def test_a_task_with_metadata_pickles():
    traced = metadata_tasks.plain_ok.using(metadata={"trace_id": 123})
    try:
        restored = pickle.loads(pickle.dumps(traced))  # noqa: S301 - our own bytes
    except pickle.PicklingError:
        # Django's Task has a __reduce__ from 6.1; 6.0's and the backport's have none.
        pytest.skip("this Tasks framework does not pickle a Task")
    assert restored == traced
    assert restored.metadata == {"trace_id": 123}


@pytest.mark.parametrize(
    ("metadata", "message"),
    [
        ([], "metadata must be a dict."),
        (["a"], "metadata must be a dict."),
        ("a", "metadata must be a dict."),
        ({1: "a"}, "metadata keys must be strings."),
        ({"a": {2: "b"}}, "metadata keys must be strings."),
        ({"a": object()}, "metadata must be JSON-serializable"),
        ({"a": {1, 2}}, "metadata must be JSON-serializable"),
        ({"a": float("nan")}, "metadata must be JSON-serializable"),
        ({"a": "x\x00y"}, "metadata cannot hold a NUL character"),
        ({"a": "\ud800"}, "metadata must be valid UTF-8 text"),
        ({"a": 2**64}, "metadata integers must be from -2**63 to 2**64 - 1"),
        ({"a": [-(2**63) - 1]}, "metadata integers must be from -2**63 to 2**64 - 1"),
    ],
)
def test_invalid_metadata_is_refused_with_invalid_task(metadata, message):
    with pytest.raises(InvalidTask, match=None) as refused:
        metadata_tasks.plain_ok.using(metadata=metadata)
    assert message in str(refused.value)


@pytest.mark.django_db
def test_metadata_over_the_limit_is_refused_at_enqueue():
    backend = default_task_backend
    big = {"blob": "x" * backend.metadata_max_bytes}
    with pytest.raises(InvalidTask, match="more than the 65536-byte limit"):
        metadata_tasks.plain_ok.using(metadata=big)
    assert OxTask.objects.count() == 0


@override_settings(
    TASKS={
        "default": {
            "BACKEND": "django_ox.backend.OxBackend",
            "QUEUES": ["default", "emails", "isolated-recipe"],
            "OPTIONS": {"MAX_ATTEMPTS": 3},
        },
        "stock": {"BACKEND": DUMMY_BACKEND_PATH},
    }
)
@pytest.mark.django_db
def test_a_plain_task_rebound_onto_the_backend_refuses_the_keyword():
    plain = task(backend="stock")(metadata_tasks.stock_job)
    assert type(plain) is Task
    with pytest.raises(TypeError, match="metadata"):
        plain.using(backend="default", metadata={"a": 1})

    # Rebound without the keyword, it enqueues as before, with none.
    rebound = plain.using(backend="default")
    assert task_metadata(rebound) == {}
    assert type(task_backends["default"]).supports_metadata is True
