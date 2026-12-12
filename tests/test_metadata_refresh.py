"""
What refresh() and arefresh() put in a result's metadata.

A result OxBackend builds from the row holds the column's value in normal
form, and refresh() copies it. A result any other backend hands back may be
one something else holds and changes: the stock DummyBackend's get_result()
returns the very result it keeps, and a task_enqueued receiver or a test can
put tuples and bytes in its dict. refresh() then gives what normalize_json
gives, sharing no container with it, as it does for every result built
elsewhere.

The result a running attempt's context holds is the exception: refresh()
leaves its dict alone. After a reap that is still so, and the rest of what
refresh() reloads is the row's, whichever attempt wrote it.
"""

import math
import threading
from collections import OrderedDict, UserList
from datetime import timedelta
from types import MappingProxyType

import pytest
from asgiref.sync import async_to_sync
from django.db import connections
from django.test import override_settings
from django.utils import timezone

from django_ox.compat import normalize_json, task_backends, task_enqueued
from django_ox.models import OxTask
from django_ox.worker import Worker

from . import metadata_refresh_tasks as rt
from .tasks import STATE

DUMMY = {"default": {"BACKEND": "django_ox.testing.DummyBackend"}}
KEEPS = {
    "default": {
        "BACKEND": "tests.metadata_refresh_tasks.KeepsItsResults",
        "QUEUES": ["default"],
    }
}

# Values the rules accept that are not in normal form: normalize_json turns
# each into JSON's own types.
RAW = {
    "window": (0, 50),
    "raw": b"abc",
    "ordered": OrderedDict([("b", 1), ("a", (2, 3))]),
    "proxy": MappingProxyType({"k": [1, (2,)]}),
    "listish": UserList([1, 2]),
    "span": range(3),
    "nested": [({"t": (1,)},)],
    "plain": {"flag": True, "n": 1, "f": 1.5, "s": "x", "none": None},
}
# DummyBackend deep-copies the result after task_enqueued, and a mapping proxy
# does not deep-copy, so a receiver adds the rest.
COPYABLE = {key: value for key, value in RAW.items() if key != "proxy"}


def typed_equal(a, b, path="metadata"):
    """None when ``a`` and ``b`` are equal value for value and type for type."""
    if type(a) is not type(b):
        return f"{path}: {type(a).__name__} is not {type(b).__name__}"
    if isinstance(a, dict):
        if list(a) != list(b):
            return f"{path}: keys {list(a)} are not {list(b)}"
        return next(
            (p for k in a if (p := typed_equal(a[k], b[k], f"{path}[{k!r}]"))), None
        )
    if isinstance(a, list):
        if len(a) != len(b):
            return f"{path}: {len(a)} items, not {len(b)}"
        return next(
            (
                p
                for i, (x, y) in enumerate(zip(a, b, strict=True))
                if (p := typed_equal(x, y, f"{path}[{i}]"))
            ),
            None,
        )
    if isinstance(a, float) and math.copysign(1, a) != math.copysign(1, b):
        return f"{path}: {a!r} is not {b!r}"
    return None if a == b else f"{path}: {a!r} is not {b!r}"


def containers(value):
    """The id() of every container in ``value``, whatever its type."""
    found = []
    stack = [value]
    while stack:
        node = stack.pop()
        if isinstance(node, (str, bytes)):
            continue
        if hasattr(node, "items"):
            found.append(id(node))
            stack.extend(node.values())
        elif hasattr(node, "__iter__") and not isinstance(node, range):
            found.append(id(node))
            stack.extend(node)
    return set(found)


def refreshed(result, how):
    if how == "refresh":
        result.refresh()
    else:
        async_to_sync(result.arefresh)()
    return result.metadata


@pytest.fixture
def stamps_raw_values():
    """A task_enqueued receiver that adds COPYABLE to the result it is sent."""

    def receiver(sender, task_result, **kwargs):
        task_result.metadata.update(COPYABLE)

    task_enqueued.connect(receiver)
    yield
    task_enqueued.disconnect(receiver)


@override_settings(TASKS=DUMMY)
@pytest.mark.parametrize("how", ["refresh", "arefresh"])
def test_refresh_normalizes_what_a_dummy_backend_receiver_put_in_its_result(
    how, stamps_raw_values
):
    # DummyBackend sends task_enqueued with the result it keeps.
    result = rt.noted.using(metadata={"k": 1}).enqueue()
    kept = task_backends["default"].get_result(result.id)
    assert kept.metadata["window"] == (0, 50)

    metadata = refreshed(result, how)
    assert typed_equal(metadata, normalize_json(kept.metadata)) is None
    assert metadata["window"] == [0, 50]
    assert metadata["raw"] == "abc"
    assert not containers(metadata) & containers(kept.metadata)


@override_settings(TASKS=DUMMY)
@pytest.mark.parametrize("how", ["refresh", "arefresh"])
def test_refresh_normalizes_what_a_test_put_in_a_dummy_backends_result(how):
    result = rt.noted.using(metadata={"k": 1}).enqueue()
    kept = task_backends["default"].get_result(result.id)
    kept.metadata.update(RAW)

    metadata = refreshed(result, how)
    assert typed_equal(metadata, normalize_json(kept.metadata)) is None
    assert not containers(metadata) & containers(kept.metadata)
    # A value normalize_json refuses is refused by refresh() too, not shared.
    kept.metadata["seen"] = {1, 2}
    with pytest.raises(TypeError, match="Unsupported type"):
        refreshed(result, how)


@pytest.mark.django_db
@override_settings(TASKS=KEEPS)
@pytest.mark.parametrize("how", ["refresh", "arefresh"])
def test_refresh_normalizes_a_result_an_oxbackend_subclass_keeps(how):
    # Its get_result() is not OxBackend's, so the result it returns is not
    # taken to be one built from the row just now.
    result = rt.noted.using(metadata={"k": 1}).enqueue()
    kept = task_backends["default"].get_result(result.id)
    kept.metadata["window"] = (0, 50)

    metadata = refreshed(result, how)
    assert metadata == {"k": 1, "window": [0, 50]}
    assert not containers(metadata) & containers(kept.metadata)


# -- the working result after a reap ----------------------------------------------


def new_worker():
    return Worker(backoff_initial=0, poll_interval=0.05)


def age_lease(pk, worker):
    stale = timezone.now() - timedelta(seconds=worker.lock_timeout + 10)
    OxTask.objects.filter(pk=pk).update(locked_at=stale, lease_expires_at=stale)


def execute_in_thread(worker, db_task):
    def run():
        try:
            worker.execute(db_task)
        finally:
            connections.close_all()

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    return thread


@pytest.mark.django_db(transaction=True)
def test_after_a_reap_the_working_results_refresh_takes_the_row_and_keeps_its_dict():
    STATE["running-1"] = threading.Event()
    STATE["release-1"] = threading.Event()
    result = rt.refreshes_after_its_row_is_taken.using(metadata={"total": 1}).enqueue()
    first, second = new_worker(), new_worker()
    one = execute_in_thread(first, first.claim_one())
    try:
        assert STATE["running-1"].wait(30)
        # The reaper takes the row from the first attempt, and a second
        # attempt runs to the end and saves.
        age_lease(result.id, first)
        assert second.reap() == 1
        claimed = second.claim_one()
        assert claimed is not None
        second.execute(claimed)
        row = OxTask.objects.get(pk=result.id)
        assert (row.status, row.attempts) == (OxTask.Status.SUCCESSFUL, 2)
        assert row.metadata == {"total": 1, "by": "second"}
    finally:
        STATE["release-1"].set()
        one.join(60)
    assert not one.is_alive()

    # The first attempt's refresh: the row's status and attempts, its own dict.
    assert STATE["read"] == {
        "status": "SUCCESSFUL",
        "attempts": 2,
        "metadata": {"total": 1, "by": "first"},
    }
    # Fenced, it stored nothing over the second attempt's value.
    assert OxTask.objects.get(pk=result.id).metadata == {"total": 1, "by": "second"}
