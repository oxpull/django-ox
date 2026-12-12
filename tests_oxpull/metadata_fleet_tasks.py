"""
Tasks for tests_oxpull/test_metadata_mixed_fleet.py. Module-level, as
django.tasks requires.

A released django-ox 1.10.0 process imports this module as well as the
current code does, so it imports nothing 1.10.0 lacks and no task here
touches context.metadata.
"""

from django.tasks import task

from oxpull.unique import unique


@task(backend="flows")
def node(label):
    return label


@task(backend="flows", takes_context=True)
def node_with_context(context, label):
    return f"{label} on attempt {context.attempt}"


@task(backend="flows")
def node_that_fails(label):
    raise ValueError(f"node {label} fails")


@task
def member(value):
    return value


@task
def member_that_fails(value):
    raise ValueError(f"member {value} fails")


@unique
@task
def unique_task(key):
    # The argument is the uniqueness key and nothing else: two builds of the
    # same shapes need two keys, and must still record the same outcome.
    return "ran once"


@task
def finished(label):
    return f"{label} finished"
