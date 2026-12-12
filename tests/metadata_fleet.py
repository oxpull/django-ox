"""
One django-ox process for tests/test_metadata_mixed_fleet.py: a producer, the
real `ox_worker` command, or the statement capture, on whichever django_ox
source PYTHONPATH puts first.

    python -m tests.metadata_fleet VERSION SOURCE COLUMN produce
    python -m tests.metadata_fleet VERSION SOURCE COLUMN ox_worker [ARGS...]
    python -m tests.metadata_fleet VERSION SOURCE COLUMN statements

Before it does anything else, the process checks which django_ox it
imported: `__version__` equal to VERSION, the package inside the directory
SOURCE, and an OxTask model with (COLUMN "yes") or without (COLUMN "no") the
metadata field. A process on the wrong source exits PREMISE_FAILED having
touched nothing. The version alone need not tell the two apart: unreleased
code reports the last release's version.

Each fact the test reads comes back as one line on stdout, MARKER and a JSON
object.
"""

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

    imported = Path(django_ox.__file__).resolve()
    premise(
        django_ox.__version__ == version,
        f"django_ox {django_ox.__version__} imported from {imported}, "
        f"expected {version}",
    )
    premise(
        source in imported.parents,
        f"django_ox imported from {imported}, which is outside {source}",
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
        f"the OxTask model imported from {imported} "
        f"{'has a' if has_column else 'has no'} metadata field",
    )
    report(
        process={
            "version": django_ox.__version__,
            "file": str(imported),
            "metadata_field": has_column,
        }
    )


def produce():
    """
    Enqueue as a producer does, through enqueue() and enqueue_many(), and
    report each row's id and every INSERT the producer sent.
    """
    from django.db import connections, router
    from django.test.utils import CaptureQueriesContext

    from django_ox.bulk import enqueue_many
    from django_ox.models import OxTask

    from . import metadata_fleet_tasks as fleet

    alias = router.db_for_write(OxTask)
    with CaptureQueriesContext(connections[alias]) as captured:
        plain = fleet.plain_succeeds.enqueue()
        saving = fleet.save_metadata.enqueue()
        (bulk,) = enqueue_many(fleet.plain_succeeds, [((), {})])
    report(
        produced={
            "ids": {"plain": plain.id, "saving": saving.id, "bulk": bulk.id},
            "inserts": [
                query["sql"]
                for query in captured.captured_queries
                if query["sql"].lstrip().upper().startswith("INSERT")
            ],
        }
    )


def statements():
    """
    Every scenario of tests/metadata_statements.py, as this process's
    django_ox sends it: what the current code's statements are compared
    with, when this process is 1.10.0.
    """
    from . import metadata_statements

    report(statements=metadata_statements.capture_every_scenario())


def main(argv):
    version, source, column, mode, *rest = argv
    premise(column in ("yes", "no"), f"COLUMN must be yes or no, not {column!r}")
    premise(mode in ("produce", "ox_worker", "statements"), f"unknown mode {mode!r}")
    check_source(version, Path(source).resolve(), column)
    if mode == "produce":
        produce()
        return 0
    if mode == "statements":
        statements()
        return 0

    from django.core.management import execute_from_command_line

    # The command line an operator types, so ox_worker parses its options,
    # runs its system checks and exits as it does in production.
    execute_from_command_line([sys.argv[0], "ox_worker", *rest])
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
