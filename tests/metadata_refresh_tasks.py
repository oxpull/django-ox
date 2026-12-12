"""
Tasks and a backend for tests/test_metadata_refresh.py. Module-level, as
django.tasks requires.
"""

from django_ox.backend import OxBackend
from django_ox.compat import task

from .tasks import STATE


@task
def noted():
    return "noted"


@task(takes_context=True)
def refreshes_after_its_row_is_taken(context):
    """
    The first attempt changes its dict, waits while the test takes its row
    and a second attempt saves, then refreshes the result its context holds
    and records what it read. The second attempt saves a value of its own.
    """
    if context.attempt == 1:
        context.metadata["by"] = "first"
        STATE["running-1"].set()
        assert STATE["release-1"].wait(60)
        context.task_result.refresh()
        STATE["read"] = {
            "status": str(context.task_result.status),
            "attempts": context.task_result.attempts,
            "metadata": dict(context.task_result.metadata),
        }
        return "first"
    context.metadata["by"] = "second"
    context.save_metadata()
    return "second"


class KeepsItsResults(OxBackend):
    """
    An OxBackend whose get_result() hands back the result it built the first
    time, as a caching subclass might: that result is one something else
    holds, as the stock DummyBackend's is.
    """

    def __init__(self, alias, params):
        super().__init__(alias, params)
        self.kept = {}

    def get_result(self, result_id):
        if result_id not in self.kept:
            self.kept[result_id] = super().get_result(result_id)
        return self.kept[result_id]
