"""
Tasks for the task metadata tests. Module-level, as django.tasks requires.
"""

import asyncio
import contextlib
import copy
import threading
import time

from django.db import connections, transaction
from django.test.utils import CaptureQueriesContext

from django_ox.compat import task
from django_ox.exceptions import TaskLeaseLost, TaskTimeout
from django_ox.models import OxTask

from .policy_tasks import policy_task
from .tasks import STATE


@task
def plain_ok():
    return 1


@task
def plain_fail():
    raise ValueError("plain_fail")


@task(takes_context=True)
def context_ok(context):
    return context.attempt


@task(takes_context=True)
def context_fail(context):
    raise ValueError(f"context_fail on attempt {context.attempt}")


@task(takes_context=True)
def context_reads_ok(context):
    return dict(context.metadata)


@task(takes_context=True)
def context_reads_fail(context):
    raise ValueError(f"context_reads_fail saw {dict(context.metadata)!r}")


def stock_job():
    """Left undecorated, so a test can declare it on a backend of its own."""
    return 1


def names_metadata(sql):
    """Whether a statement names the metadata column, by its quoted name."""
    return '"metadata"' in sql or "`metadata`" in sql


# -- tasks that change metadata ------------------------------------------------


def _wait(name, timeout=30):
    """Block on STATE[name], an Event the test sets, in a C call."""
    event = STATE[name]
    assert event.wait(timeout), f"{name} was never set"


@task(takes_context=True)
def update_metadata(context, **values):
    context.metadata.update(values)
    return dict(context.metadata)


@task(takes_context=True)
def update_metadata_and_fail(context, **values):
    context.metadata.update(values)
    raise ValueError("failed after updating metadata")


@task(takes_context=True)
def clear_metadata(context):
    context.metadata.clear()


@task(takes_context=True)
def set_unsaveable(context, how, then="return"):
    """Leave metadata clean_metadata() refuses, then return or fail."""
    context.metadata["kept"] = "no"
    if how == "invalid":
        context.metadata["bad"] = {1, 2}
    else:
        context.metadata["bad"] = "x" * 70000
    if then == "fail":
        raise ValueError("failed with unsaveable metadata")
    return "returned"


@task(takes_context=True)
def count_through_retries(context):
    """Each attempt records what it started from, adds one, and fails twice."""
    STATE.setdefault("started_from", []).append(copy.deepcopy(context.metadata))
    context.metadata["done"] = context.metadata.get("done", 0) + 1
    context.metadata.setdefault("history", []).append(context.attempt)
    if context.attempt < 3:
        raise ValueError(f"attempt {context.attempt} fails")
    return context.metadata["done"]


@task(takes_context=True)
def set_then_spin(context, seconds):
    """Set metadata, then run in Python until a TaskTimeout lands."""
    context.metadata["phase"] = "spinning"
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        time.sleep(0.005)
    return "finished"


@task(takes_context=True)
async def async_set_then_sleep(context, seconds):
    context.metadata["phase"] = "sleeping"
    await asyncio.sleep(seconds)
    return "finished"


@task(takes_context=True)
def stuck_then_save(context):
    """
    Set metadata, then wait in a C call the watchdog cannot interrupt, so it
    gives up on the thread. Once released, save, and report what happened.
    """
    context.metadata["phase"] = "before"
    # A TaskTimeout is delivered once the wait returns; the thread carries on
    # regardless.
    with contextlib.suppress(TaskTimeout):
        _wait("release")
    context.metadata["phase"] = "after"
    try:
        context.save_metadata()
    except TaskLeaseLost as exc:
        STATE["lost"] = exc
        with CaptureQueriesContext(connections["default"]) as again:
            try:
                context.save_metadata()
            except TaskLeaseLost:
                STATE["lost_again"] = True
        STATE["statements_after_lost"] = len(again)
        raise
    return "saved"


@task(takes_context=True)
def save_and_observe(context, **values):
    """
    Save, and record the statements the save sent and the row as another
    connection reads it while the attempt still runs.
    """
    before = OxTask.objects.values("locked_at", "lease_expires_at").get(
        pk=context.task_result.id
    )
    context.metadata.update(values)
    with CaptureQueriesContext(connections["default"]) as captured:
        context.save_metadata()
    STATE["save_statements"] = [q["sql"] for q in captured.captured_queries]
    seen = {}

    def read():
        try:
            seen.update(
                OxTask.objects.values(
                    "metadata", "locked_at", "lease_expires_at", "status"
                ).get(pk=context.task_result.id)
            )
        finally:
            connections.close_all()

    reader = threading.Thread(target=read)
    reader.start()
    reader.join()
    STATE["before"] = before
    STATE["seen_elsewhere"] = seen
    # Saving the same value again sends nothing.
    with CaptureQueriesContext(connections["default"]) as again:
        context.save_metadata()
    STATE["resave_statements"] = len(again)
    return "saved"


@task(takes_context=True)
async def async_save(context, **values):
    context.metadata.update(values)
    await context.asave_metadata()
    # Left unsaveable, so what the row holds afterwards is the explicit save.
    context.metadata["after"] = {1, 2}
    return "saved"


@task(takes_context=True)
def save_on_attempt(context, values_by_attempt):
    """
    Save this attempt's value, then block until released; report a lost
    lease. Each attempt waits on its own event, STATE['release-<attempt>'].
    """
    attempt = context.attempt
    context.metadata.update(values_by_attempt[str(attempt)])
    if attempt == 1:
        STATE["first_running"].set()
        _wait("release-1")
    try:
        context.save_metadata()
    except TaskLeaseLost as exc:
        STATE[f"lost-{attempt}"] = exc
        with CaptureQueriesContext(connections["default"]) as again:
            try:
                context.save_metadata()
            except TaskLeaseLost:
                STATE[f"lost-again-{attempt}"] = True
        STATE[f"statements-after-lost-{attempt}"] = len(again)
        raise
    STATE[f"saved-{attempt}"] = True
    if attempt != 1:
        STATE[f"saved-running-{attempt}"].set()
        _wait(f"release-{attempt}")
    return attempt


@task(takes_context=True)
def save_inside_own_atomic(context):
    context.metadata["inside"] = True
    with transaction.atomic():
        try:
            context.save_metadata()
        except RuntimeError as exc:
            STATE["refused"] = str(exc)
        renew = STATE.get("renew")
        if renew is not None:
            STATE["renewal_returned"] = renew()
    # Outside the block the same save goes through.
    context.save_metadata()
    return "saved"


@task(takes_context=True)
def save_twice_identically(context, **values):
    context.metadata.update(values)
    context.save_metadata()
    # As if the save had landed and its record of it had not: the next save
    # sends the same value again.
    context._handle.baseline = None
    context.save_metadata()
    return "saved"


def _nested(depth):
    value = {"leaf": 1}
    for _ in range(depth - 1):
        value = {"down": value}
    return value


#: Values save_metadata() refuses, by name, and the exception each raises.
INVALID = {
    "not_a_dict": (lambda: [1, 2], TypeError),
    "nested_non_string_key": (lambda: {"a": {1: "b"}}, TypeError),
    "a_set": (lambda: {"a": {1, 2}}, TypeError),
    "nan": (lambda: {"a": float("nan")}, ValueError),
    "infinity": (lambda: {"a": float("inf")}, ValueError),
    "nul": (lambda: {"a": "x\x00y"}, ValueError),
    "lone_surrogate": (lambda: {"a": "\ud800"}, ValueError),
    "too_deep": (lambda: _nested(40), ValueError),
    "too_large": (lambda: {"a": "x" * 70000}, ValueError),
}


def invalid_value(name):
    return INVALID[name][0]()


@task(takes_context=True)
def try_invalid_saves(context, cases):
    """Save each invalid value in turn, recording the error and the cost."""
    original = context.metadata
    verdicts = {}
    for name in cases:
        value = invalid_value(name)
        object.__setattr__(context.task_result, "metadata", value)
        with CaptureQueriesContext(connections["default"]) as captured:
            try:
                context.save_metadata()
            except (TypeError, ValueError) as exc:
                kind = "TypeError" if isinstance(exc, TypeError) else "ValueError"
                verdicts[name] = (kind, str(exc)[:80])
            else:
                verdicts[name] = ("saved", "")
        verdicts[name] = (*verdicts[name], len(captured))
    object.__setattr__(context.task_result, "metadata", original)
    STATE["verdicts"] = verdicts
    return "done"


@task(takes_context=True)
def set_true(context):
    context.metadata["flag"] = True
    context.save_metadata()
    return "saved"


@task(takes_context=True)
def keep_context(context):
    STATE["context"] = context
    context.metadata["kept"] = 1
    return "kept"


@task(takes_context=True)
def observe_context(context):
    from django_ox import OxTaskContext, OxTaskResult

    STATE.setdefault("contexts", []).append(
        {
            "is_ox_context": isinstance(context, OxTaskContext),
            "is_ox_result": isinstance(context.task_result, OxTaskResult),
            "same_dict": context.metadata is context.task_result.metadata,
            "bound": context._handle is not None,
        }
    )
    return "observed"


@task(takes_context=True)
async def async_observe_context(context):
    from django_ox import OxTaskContext, OxTaskResult

    STATE.setdefault("contexts", []).append(
        {
            "is_ox_context": isinstance(context, OxTaskContext),
            "is_ox_result": isinstance(context.task_result, OxTaskResult),
            "same_dict": context.metadata is context.task_result.metadata,
            "bound": context._handle is not None,
        }
    )
    return "observed"


def seen_by_backoff(exc, task_result):
    STATE.setdefault("backoff_saw", []).append(dict(task_result.metadata))
    return 0


@policy_task(takes_context=True, backoff=seen_by_backoff)
def update_and_fail_with_backoff(context, **values):
    context.metadata.update(values)
    raise ValueError("failed after updating metadata")


@task(takes_context=True)
def save_from_another_thread(context):
    context.metadata["from"] = "thread"
    errors = []

    def save():
        try:
            context.save_metadata()
        except Exception as exc:
            errors.append(exc)
        finally:
            connections.close_all()

    helper = threading.Thread(target=save)
    helper.start()
    helper.join(30)
    STATE["helper_alive"] = helper.is_alive()
    STATE["thread_errors"] = errors
    return "done"
