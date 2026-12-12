"""
Tasks for the scenarios of tests/metadata_statements.py.

A released django-ox 1.10.0 process imports this module as well as the
current code does, which is how the current code's statements are compared
with what 1.10.0 really sends, so it imports nothing 1.10.0 lacks. Only the
``reads`` tasks touch ``context.metadata``, and only the current code runs
them.

Every task that returns, returns 1, and every pair of sync and async tasks
does the same thing, so one kind of task sends the same statements whichever
way it is called: only how the worker reached the function differs.

The ``sticks`` tasks are for the stuck-thread scenarios. Each blocks in a C
call until the scenario sets RELEASE, so the watchdog's grace passes while it
blocks and the watchdog records the attempt itself. A sync one takes the
TaskTimeout the watchdog raises in it and blocks again, as a task that caught
it and kept running does; an async one blocks its event loop, so its
cancellation never lands. Nothing is waited for on a clock.
"""

import threading

from django_ox.compat import task
from django_ox.exceptions import TaskTimeout

#: Set by a stuck-thread scenario once the watchdog has recorded the attempt.
RELEASE = threading.Event()


def _stick():
    """Block until RELEASE is set, through every TaskTimeout raised meanwhile."""
    while not RELEASE.is_set():
        try:
            RELEASE.wait(60)
        except TaskTimeout:
            continue


@task
def plain_ok():
    return 1


@task
def plain_fail():
    raise ValueError("plain_fail")


@task(takes_context=True)
def context_ok(context):
    return 1 if context.attempt else 0


@task(takes_context=True)
def context_fail(context):
    raise ValueError(f"context_fail on attempt {context.attempt}")


@task(takes_context=True)
def reads_ok(context):
    return 1 if isinstance(context.metadata, dict) else 0


@task(takes_context=True)
def reads_fail(context):
    raise ValueError(f"reads_fail saw {len(context.metadata)} key(s)")


@task
async def async_plain_ok():
    return 1


@task
async def async_plain_fail():
    raise ValueError("async_plain_fail")


@task(takes_context=True)
async def async_context_ok(context):
    return 1 if context.attempt else 0


@task(takes_context=True)
async def async_context_fail(context):
    raise ValueError(f"async_context_fail on attempt {context.attempt}")


@task(takes_context=True)
async def async_reads_ok(context):
    return 1 if isinstance(context.metadata, dict) else 0


@task(takes_context=True)
async def async_reads_fail(context):
    raise ValueError(f"async_reads_fail saw {len(context.metadata)} key(s)")


@task
def plain_sticks():
    _stick()
    return 1


@task(takes_context=True)
def context_sticks(context):
    _stick()
    return 1 if context.attempt else 0


@task(takes_context=True)
def reads_sticks(context):
    _stick()
    return 1 if isinstance(context.metadata, dict) else 0


@task
async def async_plain_sticks():
    _stick()
    return 1


@task(takes_context=True)
async def async_context_sticks(context):
    _stick()
    return 1 if context.attempt else 0


@task(takes_context=True)
async def async_reads_sticks(context):
    _stick()
    return 1 if isinstance(context.metadata, dict) else 0
