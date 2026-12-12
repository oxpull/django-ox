"""
Task metadata at the edges of its public API.

What a value may hold and what it costs to refuse one, the context a task is
given (copies of it, a refresh inside the attempt, a sync save from async
code), using() and the backends a task can be sent to, the test backends
beside a worker, and the typed ``task`` decorator.

The tasks live in this module, at module level as django.tasks requires.
Where a test names a runner, the same task runs on a worker, under
run_tasks() and on the ImmediateBackend, and the same thing is asserted of
each.
"""

import asyncio
import copy
import dataclasses
import inspect
import logging
import pickle
import threading
import uuid
from datetime import timedelta

import pytest
from django.core.exceptions import SynchronousOnlyOperation
from django.test import override_settings
from django.utils import timezone

import django_ox
from django_ox import OxTaskContext, OxTaskResult, PolicyTask
from django_ox import tasks as tasks_module
from django_ox.backend import OxBackend
from django_ox.bulk import enqueue_many
from django_ox.compat import (
    DUMMY_BACKEND_PATH,
    IMMEDIATE_BACKEND_PATH,
    InvalidTask,
    Task,
    TaskContext,
    default_task_backend,
    task,
    task_backends,
    task_started,
)
from django_ox.metadata import MAX_DEPTH, clean_metadata, is_too_large
from django_ox.models import OxTask
from django_ox.testing import run_tasks
from django_ox.worker import Worker

from .policy_tasks import policy_task
from .tasks import STATE

OX = {
    "BACKEND": "django_ox.backend.OxBackend",
    "QUEUES": ["default", "emails", "isolated-recipe"],
    "OPTIONS": {"MAX_ATTEMPTS": 3},
}
IMMEDIATE = {"default": {"BACKEND": "django_ox.testing.ImmediateBackend"}}

#: The largest and smallest integers the rules accept, and two between them:
#: the first past a signed 64-bit integer and the first a float cannot hold.
EDGES = [2**64 - 1, -(2**63), 2**63, 2**53 + 1]
#: Integers just past each edge, and two a project could plausibly hold: a
#: decimal count and a 128-bit trace id.
OUTSIDE = [
    2**64,
    -(2**63) - 1,
    10**30,
    uuid.UUID("0af7651916cd43dd8448eb211c80319c").int,
]


def outcome(call):
    """What a call did: its return value, or the exception it raised."""
    try:
        return call()
    except Exception as exc:
        return exc


def nested(depth):
    value = {"leaf": 1}
    for _ in range(depth - 1):
        value = {"down": value}
    return value


def stored(pk):
    return OxTask.objects.values_list("metadata", flat=True).get(pk=pk)


def events(caplog, name):
    return [r for r in caplog.records if getattr(r, "event", None) == name]


def new_worker(**kwargs):
    return Worker(backoff_initial=0, poll_interval=0.05, **kwargs)


# -- tasks ----------------------------------------------------------------------


@task
def plain():
    return 1


@task(takes_context=True)
def returns_its_attempt(context):
    return context.attempt


@task(takes_context=True)
def saves_an_integer(context, digits):
    """Save an integer given as text, so the row's kwargs hold no big number."""
    context.metadata["n"] = int(digits)
    STATE["save"] = outcome(context.save_metadata)
    return "done"


@task(takes_context=True)
def fills_then_empties(context):
    context.metadata["filled"] = True
    STATE["refused"] = outcome(context.save_metadata)
    context.metadata.clear()
    STATE["emptied"] = outcome(context.save_metadata)
    return "done"


@task(takes_context=True)
def empties_its_metadata(context):
    context.metadata.clear()
    return "done"


@policy_task(takes_context=True, max_attempts=1)
def saves_too_much(context):
    context.metadata["blob"] = "x" * 70000
    context.save_metadata()


@task(takes_context=True)
async def saves_the_sync_way(context):
    """An async task that calls the sync save, then the one it should await."""
    context.metadata["n"] = 1
    STATE["sync_save"] = outcome(context.save_metadata)
    await context.asave_metadata()
    return "done"


@task(takes_context=True)
def saves_as_a_sync_task(context):
    context.metadata["n"] = 1
    context.save_metadata()
    return "done"


def _copies(context):
    """Each way of copying a context, and what the copy is and can do."""
    report = {}
    for name, make in (
        ("copy", copy.copy),
        ("deepcopy", copy.deepcopy),
        ("replace", dataclasses.replace),
        ("pickle", lambda c: pickle.loads(pickle.dumps(c))),  # noqa: S301 - our own bytes
    ):
        made = outcome(lambda make=make: make(context))
        if isinstance(made, Exception):
            report[name] = type(made).__name__
            continue
        report[name] = type(made).__name__
        if isinstance(made, OxTaskContext):
            report[f"{name} reads"] = dict(made.metadata)
            report[f"{name} saves"] = type(outcome(made.save_metadata)).__name__
    as_dict = outcome(lambda: dataclasses.asdict(context))
    report["asdict"] = (
        type(as_dict).__name__ if isinstance(as_dict, Exception) else sorted(as_dict)
    )
    return report


@task(takes_context=True)
def copies_its_context(context):
    context.metadata["n"] = 1
    STATE["given"] = _copies(context)
    # The framework's own context for the same result: what 1.10.0 handed a
    # task, and so what each copy did there.
    STATE["stock"] = _copies(TaskContext(task_result=context.task_result))
    return "done"


@task(takes_context=True)
def refreshes_its_own_result(context):
    working = context.metadata
    working["done"] = 5
    moved = timezone.now() - timedelta(days=1)
    OxTask.objects.filter(pk=context.task_result.id).update(enqueued_at=moved)
    context.task_result.refresh()
    STATE["refreshed"] = {
        "same_dict": context.metadata is working,
        "metadata": dict(context.metadata),
        "enqueued_at_reloaded": context.task_result.enqueued_at == moved,
    }
    working["after"] = True
    STATE["result"] = context.task_result
    return "done"


class Watched(list):
    """A list that notes which thread walks it while STATE['watching'] is set."""

    def __iter__(self):
        if STATE.get("watching"):
            STATE.setdefault("walked_on", set()).add(threading.get_ident())
        return super().__iter__()


@task(takes_context=True)
async def asaves_a_watched_value(context):
    STATE["loop_thread"] = threading.get_ident()
    context.metadata["rows"] = Watched([1, 2, 3])
    STATE["watching"] = True
    try:
        await context.asave_metadata()
    finally:
        STATE["watching"] = False
    return "done"


# -- runners --------------------------------------------------------------------


def on_a_worker(enqueue, **worker_options):
    result = enqueue()
    assert new_worker(**worker_options).run_once() is True
    row = OxTask.objects.get(pk=result.id)
    return row.status, row.metadata or {}


def under_run_tasks(enqueue):
    enqueue()
    (ran,) = run_tasks()
    return ran.status, ran.metadata


def on_the_immediate_backend(enqueue):
    with override_settings(TASKS=IMMEDIATE):
        result = enqueue()
    return result.status, result.metadata


transactional = pytest.mark.django_db(transaction=True)
RUNNERS = [
    pytest.param(on_a_worker, marks=transactional, id="worker"),
    pytest.param(under_run_tasks, marks=pytest.mark.django_db, id="run_tasks"),
    pytest.param(on_the_immediate_backend, id="immediate"),
]


# -- what a value may hold --------------------------------------------------------


@pytest.mark.parametrize("number", OUTSIDE)
def test_an_integer_outside_64_bits_is_refused_with_its_path(number):
    with pytest.raises(InvalidTask) as refused:
        plain.using(metadata={"ids": [{"trace": number}]})
    assert str(refused.value) == (
        "metadata integers must be from -2**63 to 2**64 - 1: "
        f"metadata['ids'][0]['trace'] is {number}, outside the range MySQL keeps "
        "exactly. Store it as a string."
    )


def test_an_integer_too_long_to_print_is_refused_by_its_size():
    number = 10**5000
    with pytest.raises(ValueError, match="Store it as a string") as refused:
        clean_metadata({"n": number}, max_bytes=65536)
    assert f"metadata['n'] is an integer of {number.bit_length()} bits" in str(
        refused.value
    )


def test_true_and_false_are_not_integers_to_refuse():
    cleaned = clean_metadata({"yes": True, "no": False}, max_bytes=65536)
    assert cleaned.value == {"yes": True, "no": False}
    assert cleaned.text == '{"no":false,"yes":true}'


@pytest.mark.django_db
@pytest.mark.parametrize("number", EDGES)
def test_an_integer_at_the_edge_of_64_bits_reads_back_exact(number):
    result = plain.using(metadata={"n": number}).enqueue()
    back = default_task_backend.get_result(result.id).metadata["n"]
    assert (back, type(back)) == (number, int)


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("number", [2**64, -(2**63) - 1])
def test_a_save_of_an_integer_outside_64_bits_raises_and_stores_nothing(number, caplog):
    caplog.set_level(logging.WARNING, logger="django_ox")
    result = saves_an_integer.using(metadata={"kept": 1}).enqueue(str(number))
    assert new_worker().run_once() is True
    assert isinstance(STATE["save"], ValueError)
    assert "metadata['n']" in str(STATE["save"])
    # The task returned with the value still in its dict: the outcome stands
    # and the row keeps what it held.
    row = OxTask.objects.get(pk=result.id)
    assert (row.status, row.metadata) == (OxTask.Status.SUCCESSFUL, {"kept": 1})
    assert [e.reason for e in events(caplog, "task_metadata_unsaved")] == ["invalid"]


def test_a_lone_surrogate_names_the_databases_that_refuse_it():
    with pytest.raises(ValueError, match="valid UTF-8") as refused:
        clean_metadata({"a": {"b": "x\ud800"}}, max_bytes=65536)
    assert str(refused.value) == (
        "metadata must be valid UTF-8 text: metadata['a']['b'] holds '\\ud800', "
        "a lone surrogate, which PostgreSQL and MySQL refuse."
    )


def test_the_walk_names_the_place_of_what_it_refuses():
    for value, kind, message in [
        ({"a": [{"b": {3: 1}}]}, TypeError, "metadata['a'][0]['b'] has the key 3"),
        ({"a": [0, float("nan")]}, ValueError, "metadata['a'][1] is nan"),
        ({"a": {"b\x00": 1}}, ValueError, "metadata['a']['b\\x00'] contains one"),
        ({"a": (b"ok", b"\x00")}, ValueError, "metadata['a'][1] contains one"),
        ({"k\ud800": 1}, ValueError, "metadata['k\\ud800'] holds '\\ud800'"),
    ]:
        with pytest.raises(kind) as refused:
            clean_metadata(value, max_bytes=65536)
        assert message in str(refused.value), value
    # The first fault in the value's own order is the one reported.
    with pytest.raises(ValueError, match=r"metadata\['first'\] is nan"):
        clean_metadata({"first": float("nan"), "second": "x\x00"}, max_bytes=65536)


def test_nesting_is_refused_one_level_past_the_limit():
    assert clean_metadata(nested(MAX_DEPTH), max_bytes=65536).value == nested(MAX_DEPTH)
    with pytest.raises(ValueError, match="nested at most 32 levels deep") as refused:
        clean_metadata(nested(MAX_DEPTH + 1), max_bytes=65536)
    assert "metadata" + "['down']" * MAX_DEPTH + " is deeper." in str(refused.value)
    # A value that contains itself is stopped by the same bound.
    loop = {}
    loop["again"] = loop
    with pytest.raises(ValueError, match="nested at most 32 levels deep"):
        clean_metadata(loop, max_bytes=65536)


class Untouchable(list):
    """A list of a stated length that fails the test if anything walks it."""

    def __init__(self, length):
        super().__init__()
        self.length = length

    def __len__(self):
        return self.length

    def __iter__(self):
        raise AssertionError("the walk reached the items of a list too long to keep")

    def __getitem__(self, index):
        raise AssertionError("the walk reached the items of a list too long to keep")


def test_a_container_too_wide_for_the_limit_is_refused_before_it_is_walked():
    for value in (
        {"rows": Untouchable(65536)},
        {"a": {"b": [1, 2, Untouchable(65531)]}},
        {"rows": range(10**12)},
    ):
        with pytest.raises(ValueError, match="larger than the 65536-byte") as refused:
            clean_metadata(value, max_bytes=65536)
        assert is_too_large(refused.value)
    # Within the limit's room the list is walked and kept.
    assert clean_metadata({"rows": [0] * 100}, max_bytes=1000).value == {
        "rows": [0] * 100
    }
    # One node more than the limit has bytes for is too large by count alone.
    with pytest.raises(ValueError, match="larger than the 10-byte limit"):
        clean_metadata({"rows": [0] * 9}, max_bytes=10)


def test_a_refusal_for_size_is_a_plain_value_error():
    with pytest.raises(ValueError, match="more than the 10-byte limit") as refused:
        clean_metadata({"blob": "x" * 100}, max_bytes=10)
    assert type(refused.value) is ValueError
    assert is_too_large(refused.value)
    with pytest.raises(ValueError, match="NUL") as other:
        clean_metadata({"blob": "\x00"}, max_bytes=10)
    assert type(other.value) is ValueError
    assert not is_too_large(other.value)
    with pytest.raises(TypeError, match="JSON-serializable") as unsupported:
        clean_metadata({"blob": {1, 2}}, max_bytes=65536)
    assert type(unsupported.value) is TypeError


@pytest.mark.django_db(transaction=True)
def test_a_too_large_save_records_a_value_error_and_no_private_name(caplog):
    caplog.set_level(logging.WARNING, logger="django_ox")
    result = saves_too_much.enqueue()
    assert new_worker().run_once() is True
    row = OxTask.objects.get(pk=result.id)
    assert row.status == OxTask.Status.FAILED
    assert [error["exception_class_path"] for error in row.errors] == [
        "builtins.ValueError"
    ]
    assert "_TooLarge" not in row.errors[0]["traceback"]
    assert "more than the 65536-byte limit" in row.errors[0]["traceback"]
    (error,) = default_task_backend.get_result(result.id).errors
    assert error.exception_class is ValueError
    for record in caplog.records:
        assert "_TooLarge" not in record.getMessage()
        assert "_TooLarge" not in str(getattr(record, "exception", ""))


# -- the limit --------------------------------------------------------------------


def test_empty_metadata_is_clean_under_any_limit():
    cleaned = clean_metadata({}, max_bytes=1)
    assert (cleaned.value, cleaned.text, cleaned.empty) == ({}, "{}", True)
    with pytest.raises(ValueError, match="the 1-byte limit") as refused:
        clean_metadata({"a": 1}, max_bytes=1)
    assert is_too_large(refused.value)


@pytest.mark.django_db(transaction=True)
def test_under_the_smallest_limit_a_task_can_empty_its_metadata(settings):
    settings.TASKS = {"default": {**OX, "OPTIONS": {"METADATA_MAX_BYTES": 1}}}
    result = fills_then_empties.enqueue()
    assert new_worker().run_once() is True
    assert isinstance(STATE["refused"], ValueError)
    assert "the 1-byte limit" in str(STATE["refused"])
    assert STATE["emptied"] is None
    row = OxTask.objects.get(pk=result.id)
    assert (row.status, stored(result.id)) == (OxTask.Status.SUCCESSFUL, None)


# -- the context a task is given --------------------------------------------------


@pytest.mark.parametrize(
    "runner",
    [
        *RUNNERS,
        pytest.param(
            lambda enqueue: on_a_worker(enqueue, task_timeout=30),
            marks=transactional,
            id="worker_with_a_timeout",
        ),
    ],
)
def test_a_sync_save_in_an_async_task_is_refused_the_same_way_everywhere(runner):
    status, metadata = runner(saves_the_sync_way.enqueue)
    refused = STATE["sync_save"]
    assert type(refused) is SynchronousOnlyOperation
    assert str(refused) == (
        "save_metadata() was called from an async task's event loop. "
        "Await context.asave_metadata() there instead."
    )
    # The awaited save, two lines later in the same task, went through.
    assert (status, metadata) == ("SUCCESSFUL", {"n": 1})


@override_settings(TASKS=IMMEDIATE)
def test_a_sync_task_enqueued_from_a_running_loop_saves_on_the_immediate_backend():
    async def enqueue_inside_a_loop():
        return saves_as_a_sync_task.enqueue()

    result = asyncio.run(enqueue_inside_a_loop())
    assert (result.status, result.metadata) == ("SUCCESSFUL", {"n": 1})


@pytest.mark.parametrize("runner", RUNNERS)
def test_a_context_copies_as_the_frameworks_does_and_the_copy_cannot_save(runner):
    status, metadata = runner(copies_its_context.enqueue)
    given, stock = STATE["given"], STATE["stock"]
    for name in ("copy", "deepcopy", "replace", "pickle"):
        # A Task pickles from Django 6.1; where it does not, neither context
        # does, and the comparison below still holds.
        if stock[name] == "TaskContext":
            assert given[name] == "OxTaskContext", (name, given)
            assert given[f"{name} reads"] == {"n": 1}
            assert given[f"{name} saves"] == "RuntimeError"
        else:
            assert given[name] == stock[name], (name, given, stock)
    assert given["asdict"] == stock["asdict"] == ["task_result"]
    # Copying changed nothing for the attempt itself.
    assert (status, metadata) == ("SUCCESSFUL", {"n": 1})


def test_a_context_has_the_fields_the_frameworks_has():
    def names(cls):
        return [f.name for f in dataclasses.fields(cls)]

    assert names(OxTaskContext) == names(TaskContext) == ["task_result"]
    result = OxTaskResult(
        task=plain,
        id="r",
        status="READY",
        enqueued_at=None,
        started_at=None,
        last_attempted_at=None,
        finished_at=None,
        args=[],
        kwargs={},
        backend="default",
        errors=[],
        worker_ids=[],
    )
    context = OxTaskContext(task_result=result)
    assert not hasattr(context, "__dict__")
    with pytest.raises(dataclasses.FrozenInstanceError, match="metadata"):
        context.metadata = {}
    with pytest.raises(RuntimeError, match="belongs to no attempt"):
        context.save_metadata()
    # Both spellings of the annotation are the class.
    assert OxTaskContext[..., int].__origin__ is OxTaskContext


@pytest.mark.parametrize("runner", RUNNERS[:2])
def test_a_refresh_inside_the_attempt_keeps_the_dict_the_task_is_changing(runner):
    status, metadata = runner(refreshes_its_own_result.using(metadata={"a": 1}).enqueue)
    assert STATE["refreshed"] == {
        "same_dict": True,
        "metadata": {"a": 1, "done": 5},
        "enqueued_at_reloaded": True,
    }
    assert (status, metadata) == ("SUCCESSFUL", {"a": 1, "done": 5, "after": True})


@pytest.mark.django_db(transaction=True)
def test_a_result_kept_past_its_attempt_refreshes_like_any_other():
    result = refreshes_its_own_result.using(metadata={"a": 1}).enqueue()
    assert new_worker().run_once() is True
    kept = STATE["result"]
    held = kept.metadata
    OxTask.objects.filter(pk=result.id).update(metadata={"by": "someone else"})
    kept.refresh()
    assert kept.metadata == {"by": "someone else"}
    assert kept.metadata is not held
    assert kept.status == "SUCCESSFUL"


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("timeout", [None, 30], ids=["no_timeout", "timeout"])
def test_asave_metadata_checks_the_value_on_the_calling_thread(timeout):
    result = asaves_a_watched_value.enqueue()
    assert new_worker(task_timeout=timeout).run_once() is True
    # The task's coroutine ran on an event loop's thread, not on this one,
    # which is the attempt's. The value was walked there and nowhere else.
    assert STATE["loop_thread"] != threading.get_ident()
    assert STATE["walked_on"] == {STATE["loop_thread"]}
    assert stored(result.id) == {"rows": [1, 2, 3]}


@pytest.mark.django_db(transaction=True)
def test_a_stored_value_the_rules_refuse_gives_way_when_the_task_empties_it():
    result = empties_its_metadata.enqueue()
    # Written around django-ox: 40 levels deep, which every database stores
    # and clean_metadata() refuses. The attempt cannot know it as a value to
    # compare with, so emptying the dict must still be saved.
    OxTask.objects.filter(pk=result.id).update(metadata=nested(40))
    assert new_worker().run_once() is True
    row = OxTask.objects.get(pk=result.id)
    assert (row.status, stored(result.id)) == (OxTask.Status.SUCCESSFUL, None)


# -- using() and the backend a task is sent to ------------------------------------


def test_using_is_task_using_for_every_keyword_the_framework_takes():
    ours = set(inspect.signature(PolicyTask.using).parameters)
    theirs = set(inspect.signature(Task.using).parameters)
    # A keyword the framework adds must be added to the override, which
    # would otherwise refuse it.
    assert theirs <= ours
    assert ours - theirs == {"metadata"}
    later = timezone.now() + timedelta(hours=1)
    with override_settings(TASKS={"default": OX, "other": OX}):
        for change in (
            {"priority": 7},
            {"queue_name": "emails"},
            {"run_after": later},
            {"backend": "other"},
            {"priority": 3, "queue_name": "emails", "backend": "other"},
            {},
        ):
            assert plain.using(**change) == Task.using(plain, **change), change
        both = plain.using(priority=7, metadata={"a": 1})
        assert (both.priority, both.metadata) == (7, {"a": 1})
        assert isinstance(both, PolicyTask)


def test_using_holds_only_the_new_metadata_to_the_new_backend():
    small = {**OX, "OPTIONS": {"METADATA_MAX_BYTES": 64}}
    with override_settings(TASKS={"default": OX, "small": small}):
        big = plain.using(metadata={"blob": "x" * 500})
        moved = big.using(backend="small", metadata={})
        assert (moved.backend, moved.metadata) == ("small", {})
        moved = big.using(backend="small", metadata={"a": 1})
        assert (moved.backend, moved.metadata) == ("small", {"a": 1})
        # Kept, the old metadata is held to the new backend's limit.
        with pytest.raises(InvalidTask, match="more than the 64-byte limit"):
            big.using(backend="small")


def test_using_keeps_a_copy_of_the_callers_dict():
    given = {"tags": ["a"], "pair": ("x", "y")}
    traced = plain.using(metadata=given)
    assert traced.metadata == {"tags": ["a"], "pair": ("x", "y")}
    assert traced.metadata is not given
    given["later"] = object()
    given["tags"].append("b")
    assert traced.metadata == {"tags": ["a"], "pair": ("x", "y")}
    assert hash(traced) == hash(plain)
    # A value that cannot be copied is still refused by name.
    with pytest.raises(InvalidTask, match="metadata must be JSON-serializable"):
        plain.using(metadata={"lock": threading.Lock()})


@pytest.mark.parametrize("stock", [DUMMY_BACKEND_PATH, IMMEDIATE_BACKEND_PATH])
def test_metadata_on_a_backend_that_keeps_none_is_refused_as_upstream_refuses_it(
    stock,
):
    with override_settings(TASKS={"default": OX, "stock": {"BACKEND": stock}}):
        assert not hasattr(task_backends["stock"], "supports_metadata")
        with pytest.raises(InvalidTask) as refused:
            plain.using(backend="stock", metadata={"trace_id": "abc123"})
        assert str(refused.value) == "Backend does not support metadata."
        with pytest.raises(InvalidTask, match="Backend does not support metadata"):
            plain.using(metadata={"trace_id": "abc123"}).using(backend="stock")
        with pytest.raises(InvalidTask) as refused:
            dataclasses.replace(plain, backend="stock", metadata=["a"])
        assert str(refused.value) == "metadata must be a dict. Got list."
        # Without metadata the task moves there as it always did.
        assert plain.using(backend="stock").metadata == {}
        assert plain.using(backend="stock", metadata={}).metadata == {}


@pytest.mark.django_db
def test_an_enqueue_cleans_its_metadata_once_and_a_bulk_enqueue_once_for_all_rows(
    monkeypatch,
):
    cleaned = []
    clean = tasks_module.clean_metadata

    def counting(value, *, max_bytes):
        cleaned.append(value)
        return clean(value, max_bytes=max_bytes)

    monkeypatch.setattr(tasks_module, "clean_metadata", counting)
    traced = plain.using(metadata={"trace": "t", "tags": ("a", "b")})
    stored_as = {"trace": "t", "tags": ["a", "b"]}

    cleaned.clear()
    one = traced.enqueue()
    assert len(cleaned) == 1
    assert stored(one.id) == stored_as

    cleaned.clear()
    many = enqueue_many(traced, [((), {})] * 5)
    assert len(cleaned) == 1
    assert [stored(result.id) for result in many] == [stored_as] * 5
    # One cleaned dict went into every row; each result still owns a copy.
    many[0].metadata["trace"] = "changed"
    assert many[1].metadata == stored_as

    # A task that carries none has nothing to clean.
    cleaned.clear()
    bare = plain.enqueue()
    enqueue_many(plain, [((), {})] * 3)
    assert cleaned == []
    assert stored(bare.id) is None


class NotingBackend(OxBackend):
    """An OxBackend whose validate_task hook notes each task it is asked about."""

    seen: list = []

    def validate_task(self, task):
        self.seen.append(task)
        super().validate_task(task)


@pytest.mark.django_db
def test_a_backend_that_overrides_validate_task_is_still_asked_at_enqueue():
    noting = {**OX, "BACKEND": f"{__name__}.NotingBackend"}
    with override_settings(TASKS={"default": OX, "noting": noting}):
        traced = plain.using(backend="noting", metadata={"trace": "t"})
        NotingBackend.seen.clear()
        result = traced.enqueue()
        assert NotingBackend.seen == [traced]
        assert stored(result.id) == {"trace": "t"}
        NotingBackend.seen.clear()
        many = enqueue_many(traced, [((), {})] * 2)
        assert NotingBackend.seen == [traced]
        assert [stored(r.id) for r in many] == [{"trace": "t"}] * 2


# -- the test backends beside a worker ---------------------------------------------


def _leaves_a_set(sender, task_result, **kwargs):
    task_result.metadata["started"] = {1, 2}


@pytest.fixture
def a_receiver_that_leaves_a_set():
    task_started.connect(_leaves_a_set)
    yield
    task_started.disconnect(_leaves_a_set)


@pytest.mark.parametrize("runner", RUNNERS)
def test_metadata_a_receiver_broke_never_decides_whether_the_task_runs(
    runner, a_receiver_that_leaves_a_set
):
    status, metadata = runner(returns_its_attempt.using(metadata={"kept": 1}).enqueue)
    # The body ran and its outcome stands; the value the receiver left could
    # not be stored, so what the task was enqueued with is what is kept.
    assert (status, metadata) == ("SUCCESSFUL", {"kept": 1})


@override_settings(TASKS=IMMEDIATE)
def test_the_immediate_backend_says_which_value_its_result_keeps(
    a_receiver_that_leaves_a_set, caplog
):
    caplog.set_level(logging.WARNING, logger="django_ox")
    result = returns_its_attempt.using(metadata={"kept": 1}).enqueue()
    assert (result.status, result.return_value) == ("SUCCESSFUL", 1)
    (unsaved,) = events(caplog, "task_metadata_unsaved")
    assert unsaved.reason == "invalid"
    assert unsaved.getMessage().endswith(
        "the result keeps the last value the task saved, or the one it was "
        "enqueued with"
    )


# -- the typed decorator ----------------------------------------------------------


def test_django_ox_task_is_the_frameworks_own_decorator():
    assert django_ox.task is task
    assert tasks_module.task is task
    assert "task" in django_ox.__all__
    declared = django_ox.task(takes_context=True)(returns_its_attempt.func)
    assert isinstance(declared, PolicyTask)
    assert declared == returns_its_attempt
