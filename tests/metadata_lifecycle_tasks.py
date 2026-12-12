"""
Tasks for tests/test_metadata_attempt_lifecycle.py. Module-level, as
django.tasks requires.

Attempts that must be held at a point block on an Event in STATE, which the
test sets; nothing here waits on a clock to decide an order.
"""

import asyncio
import threading

from django.db import connections, transaction

from django_ox.compat import task

from .tasks import STATE


@task(takes_context=True)
def changes_then_refreshes(context):
    """Change the dict, then refresh the attempt's own result."""
    context.metadata["mine"] = 1
    context.task_result.refresh()
    return dict(context.metadata)


@task(takes_context=True)
def starts_beside_it(context):
    return "other"


@task(takes_context=True)
def leaves_a_saver_behind(context):
    """Start a thread that saves once the outcome is written, and return at once."""

    def save_later():
        try:
            assert STATE["outcome_written"].wait(30)
            context.metadata["late"] = True
            try:
                context.save_metadata()
                STATE["late_save"] = "returned"
            except BaseException as exc:
                STATE["late_save"] = exc
        finally:
            connections.close_all()
            STATE["saver_done"].set()

    threading.Thread(target=save_later, daemon=True).start()
    return "returned"


@task(takes_context=True)
def saves_into_a_held_row_lock(context):
    """Save while another session holds the row's lock, so the save waits."""
    context.metadata["phase"] = "in-flight"
    STATE["about_to_save"].set()
    assert STATE["lock_held"].wait(30)
    context.save_metadata()
    return "done"


@task(takes_context=True)
def saves_then_rolls_back_its_own_savepoint(context):
    """
    transaction.savepoint() does nothing in autocommit. Inside a caller's
    transaction it opens a real savepoint, and the rollback undoes the save.
    Django 6.1 renames it savepoint_create().
    """
    create = getattr(transaction, "savepoint_create", None) or transaction.savepoint
    sid = create()
    context.metadata["in_savepoint"] = 1
    context.save_metadata()
    if sid is not None:
        transaction.savepoint_rollback(sid)
    return "returned"


@task(takes_context=True)
def saves_on_its_own_event_loop(context):
    """A sync task that starts an event loop and awaits asave_metadata() there."""
    context.metadata["from"] = "own-loop"

    async def main():
        await context.asave_metadata()

    asyncio.run(main())
    return "saved"


@task(takes_context=True)
def returns_while_a_threads_save_is_held(context):
    """
    Start a thread that changes the dict and saves, and return once that
    save is under way: the test holds its statement.
    """

    def save():
        try:
            context.metadata["late"] = True
            try:
                context.save_metadata()
                STATE["late_save"] = "returned"
            except BaseException as exc:
                STATE["late_save"] = exc
        finally:
            connections.close_all()
            STATE["saver_done"].set()

    threading.Thread(target=save, daemon=True).start()
    assert STATE["save_held"].wait(30)
    return "returned"


@task(takes_context=True)
def saves_unchanged_in_its_own_atomic_after_a_thread_saved(context):
    """A thread the task starts saves; then an unchanged save in atomic()."""

    def save():
        try:
            context.metadata["from"] = "thread"
            context.save_metadata()
        finally:
            connections.close_all()

    thread = threading.Thread(target=save)
    thread.start()
    thread.join()
    with transaction.atomic():
        try:
            context.save_metadata()
            STATE["unchanged_save"] = "returned"
        except BaseException as exc:
            STATE["unchanged_save"] = exc
    return "returned"
