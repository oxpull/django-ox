"""
Task metadata and the optional app's callbacks.

A batch or workflow callback is stored as its dotted path, and the path
imports the task as it was declared. Metadata given to a callback with
using() could not be kept, so it is refused where the callback is given,
by the name of what would be lost. Metadata the module-level name itself
carries is kept: that is the task the path imports.
"""

import pytest
from django.core.exceptions import ImproperlyConfigured

from django_ox.models import OxTask
from oxpull import batches, workflows
from oxpull.models import OxpullBatch, OxpullWorkflow

from . import metadata_callback_tasks, tasks

pytestmark = pytest.mark.django_db


@pytest.mark.parametrize("module", [batches, workflows], ids=["batch", "workflow"])
def test_a_callback_given_metadata_with_using_is_refused_by_name(module):
    traced = tasks.record_callback.using(metadata={"trace_id": "abc123"})
    with pytest.raises(ImproperlyConfigured) as refused:
        module.create("traced", on_complete=traced)
    message = str(refused.value)
    assert "carries using() override(s) metadata, which cannot be stored" in message
    assert "does not import back to itself" not in message

    both = tasks.record_callback.using(priority=5, metadata={"trace_id": "abc123"})
    with pytest.raises(ImproperlyConfigured) as refused:
        module.create("traced", on_success=both)
    assert "carries using() override(s) metadata, priority, which" in str(refused.value)

    assert not OxpullBatch.objects.exists()
    assert not OxpullWorkflow.objects.exists()
    # The task as it was declared is still a callback.
    module.create("declared", on_complete=tasks.record_callback)


def _decorator_takes_metadata():
    import inspect

    from django.tasks import task

    return any(
        p.kind is inspect.Parameter.VAR_KEYWORD
        for p in inspect.signature(task).parameters.values()
    )


@pytest.mark.parametrize("module", [batches, workflows], ids=["batch", "workflow"])
def test_the_refusal_gives_advice_the_installed_django_can_follow(module):
    """
    The refusal's advice is to declare the overrides on @task. Django 6.0's
    @task takes no metadata keyword, so there the advice for metadata names
    the route that does hold, the module-level name, and the advice for the
    rest still stands.
    """
    alone = tasks.record_callback.using(metadata={"trace_id": "abc123"})
    with pytest.raises(ImproperlyConfigured) as refused:
        module.create("traced", on_complete=alone)
    message = str(refused.value)

    both = tasks.record_callback.using(priority=5, metadata={"trace_id": "abc123"})
    with pytest.raises(ImproperlyConfigured) as refused:
        module.create("traced", on_complete=both)
    message_for_both = str(refused.value)

    if _decorator_takes_metadata():
        assert message.endswith("Declare the overrides on the @task decorator instead.")
        assert message_for_both.endswith(
            "Declare the overrides on the @task decorator instead."
        )
    else:
        six_oh = (
            "On Django 6.0, @task takes no metadata keyword, so declare the "
            "metadata on the module-level name instead: record_callback = "
            "record_callback.using(metadata={...})."
        )
        assert message.endswith(f"with the module-level defaults. {six_oh}")
        assert message_for_both.endswith(
            "Declare the other overrides on the @task decorator instead. " + six_oh
        )


@pytest.mark.parametrize("module", [batches, workflows], ids=["batch", "workflow"])
def test_a_callback_whose_module_level_name_carries_metadata_is_enqueued_with_it(
    module,
):
    """
    The route the refusal names on Django 6.0, and one that holds on 6.1 as
    well: the module-level name is the using() copy, so the stored path
    imports the task with its metadata, and the callback's row carries it.
    """
    callback = metadata_callback_tasks.traced_callback
    assert callback.metadata == {"trace_id": "abc123"}
    group = module.create("traced", on_complete=callback, on_complete_args=["done"])
    group.seal()
    reconcile = batches.reconcile.call if module is batches else workflows._reconcile
    assert reconcile() == 1

    model = OxpullBatch if module is batches else OxpullWorkflow
    row = OxTask.objects.get(pk=model.objects.get(pk=group.id).callback_task_id)
    assert row.task_path == "tests_oxpull.metadata_callback_tasks.traced_callback"
    assert (row.args, row.metadata) == (["done"], {"trace_id": "abc123"})
