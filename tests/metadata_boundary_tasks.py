"""
Tasks for tests/test_metadata_attempt_boundaries.py. Module-level, as django.tasks
requires.

They save from threads the task starts, inside a caller's transaction, and
on a session the server ends under the attempt, and they leave their metadata
untouched. Attempts that must be held open block on an Event in STATE, which
the test sets; nothing here waits on a clock to decide an order.
"""

import asyncio
import contextlib
import threading
import time

from django.contrib.auth.models import User
from django.db import connections, transaction
from django.test.utils import CaptureQueriesContext

from django_ox.compat import task
from django_ox.exceptions import TaskTimeout
from django_ox.models import OxTask

from .dead_connection_tasks import end_session, from_another_connection, session_id
from .policy_tasks import policy_task
from .tasks import STATE


def end_own_session(alias="default"):
    """
    Have the server end this thread's session on `alias`, from another
    connection, so nothing on this thread sees it happen: the next statement
    here is the first to find the connection gone.
    """
    own = session_id(alias)
    from_another_connection(lambda other: end_session(other, own), alias)
    return own


# -- an attempt that leaves its metadata as it found it --------------------------


@task(takes_context=True)
def ignores_metadata(context):
    return context.attempt


@task(takes_context=True)
def saves_without_changing(context):
    """An explicit save of the dict exactly as the attempt found it."""
    with CaptureQueriesContext(connections["default"]) as captured:
        try:
            context.save_metadata()
        except Exception as exc:
            STATE["save_error"] = exc
    STATE["save_statements"] = len(captured)
    return "saved"


@task(takes_context=True)
def changes_then_saves(context, **values):
    """Change the dict, save, and record what the save raised, if anything."""
    context.metadata.update(values)
    try:
        context.save_metadata()
    except Exception as exc:
        STATE["save_error"] = exc
    return "saved"


@task(takes_context=True)
def swaps_one_for_true(context):
    """Equal by ==, different in what is stored."""
    context.metadata["flag"] = True
    return "swapped"


# -- a caller's transaction ------------------------------------------------------


@task(takes_context=True)
def saves_then_duplicates_a_user(context):
    """A save, then the commonest database failure: a duplicate key."""
    context.metadata["done"] = 5
    context.save_metadata()
    User.objects.create(username="metadata-worker-duplicate")
    User.objects.create(username="metadata-worker-duplicate")
    return "unreachable"


@task(takes_context=True)
def saves_then_runs_a_refused_statement(context):
    context.metadata["done"] = 5
    context.save_metadata()
    with connections["default"].cursor() as cursor:
        cursor.execute("SELECT * FROM r1_worker_no_such_table")
    return "unreachable"


@task(takes_context=True)
def saves_then_fails(context):
    context.metadata["done"] = 5
    context.save_metadata()
    raise ValueError("fails after a save, with no database error")


@task(takes_context=True)
def saves_in_a_commit_callback_that_fails(context):
    """One save in the body, and one in a commit callback that then raises."""
    context.metadata["done"] = 1
    context.save_metadata()

    def later():
        context.metadata["done"] = 2
        context.save_metadata()
        raise ValueError("the callback fails after it saved")

    transaction.on_commit(later, robust=True)
    return "ok"


@task(takes_context=True)
def leaves_a_helper_saving(context):
    """Start a thread that saves, and return without waiting for it."""
    context.metadata["by"] = "first"

    def save():
        try:
            context.save_metadata()
        except Exception as exc:
            STATE["helper_error"] = exc
        else:
            STATE["helper_saved"] = True
        finally:
            connections.close_all()

    helper = threading.Thread(target=save, name="metadata-helper", daemon=True)
    STATE["helper"] = helper
    helper.start()
    # Until the helper is about to send its UPDATE, or was refused before it.
    while helper.is_alive() and not STATE["helper_at_update"].wait(0.05):
        pass
    return "done"


# -- threads the task starts -----------------------------------------------------


@task(takes_context=True)
def helper_saves_and_reports(context, query_first):
    """
    A helper thread saves and does not close anything. It reports whether
    its connection to the worker's database is open afterwards.
    """
    report = {}

    def work():
        conn = connections["default"]
        try:
            if query_first:
                OxTask.objects.count()
            report["open_before"] = conn.connection is not None
            context.metadata["from"] = "helper"
            context.save_metadata()
        except Exception as exc:
            report["error"] = exc
        finally:
            report["open_after"] = conn.connection is not None
            # The thread's own, where it opened one; nothing is left behind
            # for the next test either way.
            connections.close_all()

    helper = threading.Thread(target=work, name="metadata-helper")
    helper.start()
    helper.join(60)
    STATE["helper_report"] = report
    return "done"


@task(takes_context=True)
def saves_again_after_a_helper_saved(context):
    """A helper thread saves; then the attempt's own thread saves, twice."""
    errors = []

    def work():
        try:
            context.metadata["from"] = "helper"
            context.save_metadata()
        except Exception as exc:
            errors.append(exc)
        finally:
            connections.close_all()

    with CaptureQueriesContext(connections["default"]) as before:
        context.metadata["own"] = 1
        context.save_metadata()
        context.save_metadata()
    helper = threading.Thread(target=work, name="metadata-helper")
    helper.start()
    helper.join(60)
    with CaptureQueriesContext(connections["default"]) as after:
        context.save_metadata()
    STATE["helper_errors"] = errors
    STATE["statements_before"] = len(before)
    STATE["statements_after"] = len(after)
    return "done"


@task(takes_context=True)
def fan_out_saving(context, threads):
    """A fan-out that reports progress from its helper threads, closing nothing."""
    lock = threading.Lock()
    errors = []

    def work():
        try:
            with lock:
                context.metadata["done"] = context.metadata.get("done", 0) + 1
            context.save_metadata()
        except Exception as exc:
            errors.append(repr(exc))

    helpers = [threading.Thread(target=work) for _ in range(threads)]
    for helper in helpers:
        helper.start()
    for helper in helpers:
        helper.join(120)
    STATE.setdefault("fan_out_errors", []).extend(errors)
    return "done"


@task(takes_context=True)
def runs_its_own_loop(context):
    """A sync task that drives an event loop of its own and awaits the save."""

    async def go():
        context.metadata["n"] = 1
        await context.asave_metadata()

    asyncio.run(go())
    return "ok"


@task(takes_context=True)
def two_threads_save(context):
    """
    Two helper threads each set a count and save. The test's wrapper around
    Worker._save_metadata decides the order the statements land in and the
    order the threads record them.
    """
    errors = []

    def step(value, started, announced):
        try:
            assert started.wait(30)
            context.metadata["done"] = value
            announced.set()
            context.save_metadata()
        except Exception as exc:
            errors.append(exc)
        finally:
            connections.close_all()

    first = threading.Thread(
        target=step, args=(1, STATE["start-a"], STATE["set-a"]), name="metadata-saver-a"
    )
    second = threading.Thread(
        target=step, args=(2, STATE["start-b"], STATE["set-b"]), name="metadata-saver-b"
    )
    first.start()
    second.start()
    STATE["start-a"].set()
    first.join(30)
    second.join(30)
    STATE["errors"] = errors
    STATE["final_dict"] = dict(context.metadata)
    return "done"


# -- a session the server ends under the attempt ---------------------------------


@task(takes_context=True)
def loses_its_session_then(context, then="return"):
    """Change the dict, lose the session unnoticed, then return or fail."""
    context.metadata["done"] = 10
    STATE["ended"] = end_own_session()
    if then == "fail":
        raise ValueError("fails after losing its session")
    return "returned"


def backoff_that_queries(exc, task_result):
    """A backoff that reads the database, as an application's might."""
    try:
        STATE["backoff_count"] = OxTask.objects.count()
    except Exception as error:
        STATE["backoff_error"] = error
    return 0


@policy_task(takes_context=True, backoff=backoff_that_queries)
def changes_then_fails_with_a_querying_backoff(context):
    context.metadata["done"] = 1
    raise ValueError("fails; its backoff reads the database")


# -- the watchdog gives up on the thread -----------------------------------------


@task(takes_context=True)
def saves_then_sticks(context):
    context.metadata["phase"] = "saved-explicitly"
    context.save_metadata()
    # Left in the dict and never saved: nothing may read it from here.
    context.metadata["unsaved"] = True
    STATE["saved"].set()
    while not STATE["release"].is_set():
        with contextlib.suppress(TaskTimeout):
            STATE["release"].wait(60)
    return "late"


# -- a straggler whose row was taken ---------------------------------------------


@task(takes_context=True)
def straggler(context, plan):
    """
    plan[str(attempt)] = {"set": {...}, "save": bool, "lose_session": bool,
    "end": "return" | "raise" | "timeout"}. Each attempt announces itself,
    then waits for its own release. "timeout" then runs in Python until the
    TaskTimeout lands, which it does at once when the deadline passed
    during the wait, so the attempt ends by its timeout whichever came
    first.
    """
    attempt = context.attempt
    mine = plan[str(attempt)]
    context.metadata.update(mine["set"])
    if mine.get("save"):
        context.save_metadata()
    if mine.get("lose_session"):
        end_own_session()
    STATE[f"running-{attempt}"].set()
    assert STATE[f"release-{attempt}"].wait(60)
    if mine["end"] == "timeout":
        while True:
            time.sleep(0.005)
    if mine["end"] == "raise":
        raise ValueError(f"attempt {attempt} fails")
    return attempt


@task(takes_context=True)
def stuck_straggler(context, plan):
    """Its first attempt ignores TaskTimeout, so the watchdog gives up on it."""
    attempt = context.attempt
    mine = plan[str(attempt)]
    context.metadata.update(mine["set"])
    if mine.get("save"):
        context.save_metadata()
    STATE[f"running-{attempt}"].set()
    release = STATE[f"release-{attempt}"]
    while not release.is_set():
        try:
            release.wait(60)
        except TaskTimeout:
            if attempt != 1:
                raise
    return attempt
