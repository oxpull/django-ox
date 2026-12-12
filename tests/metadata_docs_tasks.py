"""
Tasks for tests/test_metadata_docs.py. Module-level, as django.tasks
requires.

Each task reports what it saw through its return value, which the worker
stores on the row, so a test reads the task's own account from the database
instead of from a shared dict.
"""

import threading

from django.db import connections, transaction

from django_ox.compat import task

from .policy_tasks import DECORATOR_TAKES_POLICY
from .tasks import STATE

if DECORATOR_TAKES_POLICY:
    # Django 6.0's decorator forwards no keyword, so the declaration exists
    # only where the framework takes it.
    @task(metadata={"source": "nightly"})
    def declared_default():
        return "ran"

else:
    declared_default = None


@task
def plain():
    return "plain"


@task(takes_context=True)
def reads_then_touches(context):
    """What the attempt found in its metadata, before it adds a key."""
    found = dict(context.metadata)
    context.metadata["touched"] = True
    return found


def stock_reads(context):
    """Left undecorated, so a test can declare it on a backend of its own."""
    return dict(context.metadata)


def _verdict(save):
    try:
        save()
    except RuntimeError:
        return "RuntimeError"
    return "returned"


@task(takes_context=True)
def saves_inside_its_own_transaction(context):
    """
    A save with nothing new to store, then one with a change, both inside
    an atomic block the task opened.
    """
    context.metadata["step"] = 1
    context.save_metadata()
    with transaction.atomic():
        unchanged = _verdict(context.save_metadata)
        context.metadata["step"] = 2
        changed = _verdict(context.save_metadata)
    return {"unchanged": unchanged, "changed": changed}


@task(takes_context=True)
def keeps_underscore_keys(context):
    found = dict(context.metadata)
    context.metadata["_mine"] = "set by the task"
    return found


@task(takes_context=True)
def leaves_a_thread_behind(context):
    """
    Start a thread that saves only once STATE["release"] is set, which the
    test does after this attempt has ended. The thread reports what its save
    did in STATE["late_save"] and sets STATE["late_done"].
    """

    def late():
        STATE["release"].wait(30)
        try:
            context.metadata["late"] = True
            context.save_metadata()
            STATE["late_save"] = "stored"
        except Exception as exc:
            STATE["late_save"] = f"{type(exc).__name__}: {exc}"
        finally:
            connections.close_all()
            STATE["late_done"].set()

    threading.Thread(target=late, daemon=True).start()
    return "returned"
