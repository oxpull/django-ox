"""Tasks for tests_oxpull/test_metadata.py. Module-level, as django.tasks requires."""

from django.tasks import task

from oxpull.unique import unique


@task(backend="flows", takes_context=True)
def node_updates_metadata(context, label):
    context.metadata["ran"] = label
    return label


@task(backend="flows", takes_context=True)
def node_updates_metadata_and_fails(context, label):
    context.metadata["ran"] = label
    raise ValueError(f"node {label} fails")


@task(backend="flows")
def node_step(label):
    return label


@unique
@task
def unique_with_metadata(value):
    return value


@task
def batch_member(value):
    return value
