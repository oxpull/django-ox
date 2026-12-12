"""
The sync save on an event loop the attempt did not start on.

A worker's connection refuses a database call on an event loop's thread,
with Django's own message, and a backend that keeps metadata in memory would
take it. The context refuses it first, the same way on a worker, under
run_tasks() and on ImmediateBackend: on an async task's own loop, and on a
loop started inside a sync task. A loop that was already running where the
attempt began is the caller's, as when ImmediateBackend runs a sync task
from inside one, and a save there goes through.
"""

import asyncio
import threading

import pytest
from django.core.exceptions import SynchronousOnlyOperation
from django.test import override_settings

from django_ox.compat import task
from django_ox.models import OxTask
from django_ox.testing import run_tasks
from django_ox.worker import Worker

from .tasks import STATE

ON_A_LOOP_INSIDE_THE_TASK = (
    "save_metadata() was called on an event loop started inside the task. "
    "Await context.asave_metadata() there instead."
)


def outcome(call):
    try:
        return call()
    except Exception as exc:
        return exc


@task(takes_context=True)
def saves_on_a_loop_it_started(context):
    """A sync task that calls the sync save inside asyncio.run()."""

    async def inner():
        context.metadata["n"] = 1
        STATE["sync_save"] = outcome(context.save_metadata)
        context.metadata["n"] = 2
        await context.asave_metadata()

    asyncio.run(inner())
    return "done"


@task(takes_context=True)
def saves_on_a_thread_with_a_loop(context):
    """A sync task whose own thread runs a loop and saves the sync way."""

    def run():
        async def inner():
            context.metadata["n"] = 1
            STATE["sync_save"] = outcome(context.save_metadata)

        asyncio.run(inner())

    helper = threading.Thread(target=run)
    helper.start()
    helper.join()
    context.metadata["n"] = 2
    return "done"


def on_a_worker(enqueue):
    result = enqueue()
    assert Worker(backoff_initial=0, poll_interval=0.05).run_once() is True
    row = OxTask.objects.get(pk=result.id)
    return row.status, row.metadata


def under_run_tasks(enqueue):
    enqueue()
    (ran,) = run_tasks()
    return ran.status, ran.metadata


def on_the_immediate_backend(enqueue):
    with override_settings(
        TASKS={"default": {"BACKEND": "django_ox.testing.ImmediateBackend"}}
    ):
        result = enqueue()
    return result.status, result.metadata


RUNNERS = [
    pytest.param(
        on_a_worker, marks=pytest.mark.django_db(transaction=True), id="worker"
    ),
    pytest.param(
        under_run_tasks, marks=pytest.mark.django_db(transaction=True), id="run_tasks"
    ),
    pytest.param(on_the_immediate_backend, id="immediate"),
]


@pytest.mark.parametrize("runner", RUNNERS)
@pytest.mark.parametrize(
    "shape",
    [saves_on_a_loop_it_started, saves_on_a_thread_with_a_loop],
    ids=["task", "thread"],
)
def test_a_sync_save_on_a_loop_inside_the_task_is_refused_the_same_way(runner, shape):
    status, metadata = runner(shape.enqueue)
    refused = STATE["sync_save"]
    assert type(refused) is SynchronousOnlyOperation
    assert str(refused) == ON_A_LOOP_INSIDE_THE_TASK
    # Nothing else about the attempt changed: the task's own outcome, and
    # what it left in the dict, saved at the end or awaited.
    assert (status, metadata) == ("SUCCESSFUL", {"n": 2})
