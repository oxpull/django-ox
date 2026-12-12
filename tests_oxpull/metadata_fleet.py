"""
One django-ox process for tests_oxpull/test_metadata_mixed_fleet.py, on
whichever django_ox and oxpull PYTHONPATH puts first: a producer, the
reconcilers, or the real `ox_worker` command.

    python -m tests_oxpull.metadata_fleet VERSION SOURCE COLUMN produce LABEL
    python -m tests_oxpull.metadata_fleet VERSION SOURCE COLUMN reconcile
    python -m tests_oxpull.metadata_fleet VERSION SOURCE COLUMN ox_worker [ARGS...]

Before it does anything else, the process checks what it imported:
`django_ox.__version__` equal to VERSION, both packages inside the directory
SOURCE, and an OxTask model with (COLUMN "yes") or without (COLUMN "no") the
metadata field. A process on the wrong source exits PREMISE_FAILED having
touched nothing. The version alone need not tell the two sides apart:
unreleased code reports the last release's version.

Each fact the test reads comes back as one line on stdout, MARKER and a JSON
object.

build() is also what the test itself calls, in its own process, to enqueue
the same shapes with the current code.
"""

import dataclasses
import json
import sys
from pathlib import Path

PREMISE_FAILED = 3
MARKER = "FLEET "


def premise(condition, message):
    if not condition:
        sys.stderr.write(f"premise: {message}\n")
        sys.stderr.flush()
        sys.exit(PREMISE_FAILED)


def report(**fields):
    sys.stdout.write(MARKER + json.dumps(fields) + "\n")
    sys.stdout.flush()


def check_source(version, source, column):
    import django_ox
    import oxpull

    premise(
        django_ox.__version__ == version,
        f"django_ox {django_ox.__version__} imported, expected {version}",
    )
    for package in (django_ox, oxpull):
        imported = Path(package.__file__).resolve()
        premise(
            source in imported.parents,
            f"{package.__name__} imported from {imported}, which is outside {source}",
        )

    import django

    django.setup()

    from django.core.exceptions import FieldDoesNotExist

    from django_ox.models import OxTask

    try:
        OxTask._meta.get_field("metadata")
    except FieldDoesNotExist:
        has_column = False
    else:
        has_column = True
    premise(
        has_column == (column == "yes"),
        f"the OxTask model {'has a' if has_column else 'has no'} metadata field",
    )
    report(
        process={
            "version": django_ox.__version__,
            "django_ox": str(Path(django_ox.__file__).resolve()),
            "oxpull": str(Path(oxpull.__file__).resolve()),
            "metadata_field": has_column,
        }
    )


def build(label, carry=None):
    """
    Enqueue, through the optional app, a workflow, a batch and a unique task,
    and return {name: task id} for every row of them.

    The workflow has a chain of three nodes, the second one taking context,
    and a node that fails on its only attempt with a node waiting on it. The
    batch has a member that succeeds and one that fails on its only attempt.
    The unique task is enqueued twice under one key. Workflow and batch each
    name a callback.

    `carry` gives the metadata a row is enqueued with, by the row's name. It
    is None on a release that has no metadata, and for the rows a test
    compares the carrying ones with.
    """
    from oxpull import batches, workflows

    from . import metadata_fleet_tasks as tasks

    def enqueued_as(task, name, *, attempts=None):
        if attempts is not None:
            # On the task as it is enqueued: Django 6.0's decorator forwards
            # no keyword, and the row stores the budget either way.
            task = dataclasses.replace(task, max_attempts=attempts)
        return task if carry is None else task.using(metadata=carry(name))

    ids = {}
    flow = workflows.create(
        f"fleet-{label}", on_complete=tasks.finished, on_complete_args=[label]
    )
    ids["root"] = flow.add("root", enqueued_as(tasks.node, "root"), "root").id
    ids["mid"] = flow.add(
        "mid", enqueued_as(tasks.node_with_context, "mid"), "mid", depends_on="root"
    ).id
    ids["leaf"] = flow.add(
        "leaf", enqueued_as(tasks.node, "leaf"), "leaf", depends_on=["mid"]
    ).id
    ids["failing"] = flow.add(
        "failing", enqueued_as(tasks.node_that_fails, "failing", attempts=1), "failing"
    ).id
    ids["blocked"] = flow.add(
        "blocked", enqueued_as(tasks.node, "blocked"), "blocked", depends_on="failing"
    ).id
    flow.seal()

    batch = batches.create(
        f"fleet-{label}", on_complete=tasks.finished, on_complete_args=[label]
    )
    ids["member"] = batch.add(enqueued_as(tasks.member, "member"), "a").id
    ids["failing_member"] = batch.add(
        enqueued_as(tasks.member_that_fails, "failing_member", attempts=1), "b"
    ).id
    batch.seal()

    key = f"key-{label}"
    first = enqueued_as(tasks.unique_task, "unique").enqueue(key)
    again = enqueued_as(tasks.unique_task, "unique_again").enqueue(key)
    assert again.id == first.id, (first.id, again.id)
    ids["unique"] = first.id
    return {name: str(pk) for name, pk in ids.items()}


def reconcile():
    """
    The two reconcilers, as their schedules run them, twice over: the first
    pass cancels the node behind the failed one, the second finds every node
    settled and completes the workflow.
    """
    from oxpull import batches, workflows

    completed = []
    for _ in range(2):
        completed.append([batches._reconcile(), workflows._reconcile()])
    report(reconciled=completed)


def main(argv):
    version, source, column, mode, *rest = argv
    premise(column in ("yes", "no"), f"COLUMN must be yes or no, not {column!r}")
    premise(mode in ("produce", "reconcile", "ox_worker"), f"unknown mode {mode!r}")
    check_source(version, Path(source).resolve(), column)
    if mode == "produce":
        report(produced=build(rest[0]))
        return 0
    if mode == "reconcile":
        reconcile()
        return 0

    from django.core.management import execute_from_command_line

    # The command line an operator types, so ox_worker parses its options,
    # runs its system checks and exits as it does in production.
    execute_from_command_line([sys.argv[0], "ox_worker", *rest])
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
