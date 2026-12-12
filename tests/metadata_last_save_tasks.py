"""
Tasks for tests/test_metadata_last_save.py. Module-level, as django.tasks
requires.
"""

import threading

from django.db import connection

from django_ox.compat import task

from .tasks import STATE


@task(takes_context=True)
def returns_while_a_thread_saves(context):
    """
    Start a thread that saves {"step": 1}, wait until that save has been
    prepared and is held on its way to the check write() makes, then leave
    {"step": 2} in the dict and return. The test decides when the held save
    goes on; the thread's own result lands in STATE["late_save"].
    """
    STATE["attempt_thread"] = threading.get_ident()

    def save_from_a_thread():
        try:
            context.save_metadata()
            STATE["late_save"] = "returned"
        except BaseException as exc:
            STATE["late_save"] = exc
        finally:
            connection.close()
            STATE["saver_done"].set()

    context.metadata["step"] = 1
    thread = threading.Thread(target=save_from_a_thread, daemon=True)
    STATE["saver"] = thread
    thread.start()
    assert STATE["save_held"].wait(30)
    context.metadata["step"] = 2
    return "returned"
