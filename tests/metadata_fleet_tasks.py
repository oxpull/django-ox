"""
Tasks for tests/test_metadata_mixed_fleet.py.

A released django-ox 1.10.0 process imports this module as well as the
current code does, so it imports nothing 1.10.0 lacks. Only save_metadata()
touches context.metadata, and only the current worker runs it: on 1.10.0 a
context has no metadata.
"""

import time
from datetime import timedelta
from pathlib import Path

from django_ox.compat import task
from django_ox.models import OxTask

from .policy_tasks import policy_task


def retry_in_an_hour(exc, task_result):
    """A fixed delay, so a retried row is never due again while a test runs."""
    return timedelta(hours=1)


@task
def plain_succeeds():
    return "plain succeeded"


@policy_task(backoff=retry_in_an_hour)
def plain_retries():
    raise ValueError("plain_retries failed")


@policy_task(max_attempts=1)
def plain_fails():
    raise ValueError("plain_fails failed")


@task(takes_context=True)
def context_succeeds(context):
    return f"context succeeded on attempt {context.attempt}"


@policy_task(takes_context=True, backoff=retry_in_an_hour)
def context_retries(context):
    raise ValueError(f"context_retries failed on attempt {context.attempt}")


@policy_task(takes_context=True, max_attempts=1)
def context_fails(context):
    raise ValueError(f"context_fails failed on attempt {context.attempt}")


@task(takes_context=True)
def save_metadata(context):
    """
    Save onto whatever row this attempt runs, then read the column back
    while the attempt still runs: what the explicit save stored, before any
    end-of-attempt write could have.
    """
    seen = dict(context.metadata)
    context.metadata.update({"saved_by": "the current worker", "seen": seen})
    context.save_metadata()
    stored = OxTask.objects.values_list("metadata", flat=True).get(
        pk=context.task_result.id
    )
    return {"seen": seen, "stored_during_the_attempt": stored}


#: The longest a held attempt waits for its file. A test releases or kills
#: the worker long before; a process that outlived its test ends here.
HELD_FOR = 120


def _wait_for(path):
    """Block until `path` exists: the test in the other process creates it."""
    deadline = time.monotonic() + HELD_FOR
    while not Path(path).exists():
        if time.monotonic() > deadline:
            raise TimeoutError(f"{path} was never created")
        time.sleep(0.02)


@task
def runs_until_released(path):
    """Holds its attempt, and so its lease, until the test creates `path`."""
    _wait_for(path)
    return "released"


@task(takes_context=True)
def hangs_on_its_first_attempt(context, path):
    """
    An attempt for a worker to die holding: the first one waits for a file
    the test never creates, and any later one returns at once.
    """
    if context.attempt == 1:
        _wait_for(path)
    return f"finished on attempt {context.attempt}"
