"""
Task metadata in a mixed fleet, on the optional app's paths, with real
django-ox 1.10.0 processes.

Between `migrate` and the last restart, a rolling deploy runs 1.10.0 beside
this release on the table migration 0009 gave a metadata column. The optional
app claims, gates, releases, cancels and completes through code of its own,
and 1.10.0's is what a worker still on it runs: the claim with the node flag,
the release of a waiting node, the reconcilers, the unique key's holder. The
tests here run that code itself, the source tag v1.10.0 shipped, unpacked
from tests_oxpull/fixtures/ and never installed, in processes of their own on
this test's database.

  * 1.10.0 workers and reconcilers finish a workflow, a batch and a unique
    task the current code enqueued with metadata on every row. Each row,
    node record and edge ends as its twin enqueued without metadata does, in
    the same run, and the metadata stays as stored.
  * A 1.10.0 producer builds the same shapes without naming the column.
    They read as empty, and the current workers and reconcilers finish them
    as they finish the ones the current code built.

Every process first checks what it imported (tests_oxpull/metadata_fleet.py)
and is waited on with a bound, then killed if it is still running.
"""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest
from django.conf import settings
from django.db import connection
from django.db.migrations.recorder import MigrationRecorder

import django_ox
from django_ox import OxTaskResult
from django_ox.models import OxTask
from oxpull.models import (
    OxpullBatch,
    OxpullWorkflow,
    OxpullWorkflowEdge,
    OxpullWorkflowNode,
)

from . import metadata_fleet as fleet
from . import metadata_fleet_tasks as fleet_tasks
from ._released import VERSION, extract_released_django_ox

REPO_ROOT = Path(__file__).resolve().parent.parent

#: A side of the fleet: the directory its django_ox and oxpull are imported
#: from, the version django_ox must report, and whether its OxTask model has
#: the metadata field ("yes" or "no").
CURRENT = (
    Path(django_ox.__file__).resolve().parent.parent,
    django_ox.__version__,
    "yes",
)

#: Long enough for an ox_worker to start, run its checks and drain a dozen
#: rows on a loaded machine; reached only when a process hangs.
PROCESS_TIMEOUT = 120

#: Every JSON type, nesting, non-ASCII text, and a true that must not come
#: back as 1.
STORED = {
    "stage": "parse",
    "done": 3,
    "ratio": 0.25,
    "flag": True,
    "none": None,
    "label": "naïve ✓ 日本",
    "nested": {"items": [1, "two", False, None], "empty": {}},
}

pytestmark = pytest.mark.django_db(transaction=True)


@pytest.fixture(scope="module")
def released(tmp_path_factory):
    """The 1.10.0 side, both of its apps unpacked from the vendored archive."""
    source = extract_released_django_ox(tmp_path_factory.mktemp("django-ox-1.10.0"))
    return (source, VERSION, "no")


def metadata_for(name):
    """STORED, marked with its row, so no row can pass on another's value."""
    return {**STORED, "row": name}


def canonical(value):
    """JSON text that tells true from 1 and ignores key order."""
    return json.dumps(value, sort_keys=True, ensure_ascii=False)


def require_the_table_at_0009():
    """The premise of both tests: the current code migrated this database."""
    applied = MigrationRecorder(connection).applied_migrations()
    assert ("django_ox", "0009_metadata") in applied, sorted(applied)
    with connection.cursor() as cursor:
        described = connection.introspection.get_table_description(
            cursor, OxTask._meta.db_table
        )
    assert "metadata" in {column.name for column in described}


# -- processes ------------------------------------------------------------------


class Finished:
    def __init__(self, name, code, stdout, stderr):
        self.name, self.code, self.stdout, self.stderr = name, code, stdout, stderr

    def reported(self, key):
        """The value the process reported under `key`."""
        for line in self.stdout.splitlines():
            if line.startswith(fleet.MARKER):
                fields = json.loads(line.removeprefix(fleet.MARKER))
                if key in fields:
                    return fields[key]
        raise AssertionError(f"{self.name} reported no {key!r}\n{self.describe()}")

    def describe(self):
        return (
            f"{self.name} exited {self.code}\n--- stdout\n{self.stdout[-4000:]}"
            f"\n--- stderr\n{self.stderr[-8000:]}"
        )


def fleet_environment(tmp_path, source):
    """
    The environment for a process on this test's database: `source` first on
    the path, and the session's settings as an operator would have them.
    `flows_ungated` is a deliberate oxpull.E007 fixture that stops
    `ox_worker` at its system checks; its alias stays, because
    tests_oxpull.tasks declares a task on it, but it stops declaring
    WORKFLOWS. Coverage's subprocess hooks stay out of the child, which
    would otherwise trace the unpacked 1.10.0 tree as well.
    """
    (tmp_path / "fleet_settings.py").write_text(
        "import copy\n"
        f"from {settings.SETTINGS_MODULE} import *  # noqa: F403\n"
        "TASKS = copy.deepcopy(TASKS)\n"
        "TASKS['flows_ungated']['OPTIONS']['WORKFLOWS'] = False\n"
    )
    name = connection.settings_dict["NAME"]
    if connection.vendor == "sqlite":
        name = Path(name).resolve()
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith("COV_CORE") and key != "COVERAGE_PROCESS_START"
    }
    env.update(
        DJANGO_SETTINGS_MODULE="fleet_settings",
        OX_TEST_DB_NAME=str(name),
        # The source under test first, so it wins over any installed or
        # editable django-ox; then the settings written above, and the
        # repository root for this package.
        PYTHONPATH=os.pathsep.join([str(source), str(tmp_path), str(REPO_ROOT)]),
    )
    return env


def run_fleet_process(name, side, *args, tmp_path):
    """tests_oxpull/metadata_fleet.py on one side of the fleet, to completion."""
    source, version, column = side
    out, err = tmp_path / f"{name}.out", tmp_path / f"{name}.err"
    with out.open("w") as stdout, err.open("w") as stderr:
        process = subprocess.Popen(  # noqa: S603
            [
                sys.executable,
                "-m",
                "tests_oxpull.metadata_fleet",
                version,
                str(source),
                column,
                *args,
            ],
            env=fleet_environment(tmp_path, source),
            cwd=REPO_ROOT,
            stdout=stdout,
            stderr=stderr,
        )
        try:
            code = process.wait(timeout=PROCESS_TIMEOUT)
        except subprocess.TimeoutExpired:
            code = None
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
    finished = Finished(name, code, out.read_text(), err.read_text())
    if code is None:
        pytest.fail(
            f"{name} was still running after {PROCESS_TIMEOUT}s and was killed\n"
            f"{finished.describe()}"
        )
    assert code == 0, finished.describe()
    return finished


def finish_everything(side, label, tmp_path):
    """
    What a fleet on one side does to finish what was enqueued: its workflow
    workers, its other workers, its reconcilers, and its workers once more
    for the callbacks the reconcilers enqueued. Each is a process of its own.
    """
    worker = ("ox_worker", "--batch", "--interval", "0.05", "--backend")
    steps = [
        ("flows", (*worker, "flows")),
        ("default", (*worker, "default")),
        ("reconcile", ("reconcile",)),
        ("callbacks", (*worker, "default")),
    ]
    for step, args in steps:
        finished = run_fleet_process(f"{label}-{step}", side, *args, tmp_path=tmp_path)
        process = finished.reported("process")
        assert process["metadata_field"] == (side[2] == "yes"), finished.describe()


# -- what the fleet left -----------------------------------------------------------


def recorded(ids):
    """
    Every row, node record and edge of one build, by the row's name and
    without ids or instants: what a second build of the same shapes can be
    compared on.
    """
    names = {pk: name for name, pk in ids.items()}
    rows = {}
    for row in OxTask.objects.filter(pk__in=list(names)):
        rows[names[str(row.pk)]] = {
            "status": row.status,
            "attempts": row.attempts,
            "max_attempts": row.max_attempts,
            "return_value": row.return_value,
            "errors": [
                (
                    error["exception_class_path"],
                    error["traceback"].strip().splitlines()[-1],
                )
                for error in row.errors
            ],
            "workers": len(row.worker_ids),
            "lease_epoch": row.lease_epoch,
            "locked_by": row.locked_by,
            "backend_name": row.backend_name,
            "started": row.started_at is not None,
            "finished": row.finished_at is not None,
        }
    nodes = {
        names[str(node.task_id)]: (node.outcome, node.outcome_epoch, node.succeeded)
        for node in OxpullWorkflowNode.objects.filter(task_id__in=list(names))
    }
    edges = sorted(
        (
            names[str(edge.downstream_task_id)],
            names[str(edge.upstream_task_id)],
            edge.satisfied,
        )
        for edge in OxpullWorkflowEdge.objects.filter(
            downstream_task_id__in=list(names)
        )
    )
    return {"rows": rows, "nodes": nodes, "edges": edges}


def callbacks(label):
    """The callback rows a build's workflow and batch enqueued, as recorded."""
    rows = OxTask.objects.filter(task_path=fleet_tasks.finished.module_path)
    return sorted(
        (row.status, row.return_value, row.metadata)
        for row in rows
        if row.args == [label]
    )


def assert_finished_as_built(label, got):
    """One build, finished: each row as its task and its place in the shape say."""
    rows = {name: row["status"] for name, row in got["rows"].items()}
    assert rows == {
        "root": "SUCCESSFUL",
        "mid": "SUCCESSFUL",
        "leaf": "SUCCESSFUL",
        "failing": "FAILED",
        "blocked": "DISCARDED",
        "member": "SUCCESSFUL",
        "failing_member": "FAILED",
        "unique": "SUCCESSFUL",
    }, got
    assert got["rows"]["mid"]["return_value"] == "mid on attempt 1", got
    assert got["rows"]["failing"]["errors"] == [
        ("builtins.ValueError", "ValueError: node failing fails")
    ], got
    assert (got["rows"]["blocked"]["attempts"], got["rows"]["blocked"]["workers"]) == (
        0,
        0,
    ), got
    assert got["nodes"] == {
        "root": ("SUCCESSFUL", 1, True),
        "mid": ("SUCCESSFUL", 1, True),
        "leaf": ("SUCCESSFUL", 1, True),
        "failing": ("FAILED", 1, False),
        "blocked": ("DISCARDED", 0, False),
    }, got
    assert got["edges"] == [
        ("blocked", "failing", False),
        ("leaf", "mid", True),
        ("mid", "root", True),
    ], got
    assert OxpullWorkflow.objects.get(name=f"fleet-{label}").status == "COMPLETE"
    assert OxpullBatch.objects.get(name=f"fleet-{label}").status == "COMPLETE"
    # The workflow's callback and the batch's, each run, neither with metadata.
    assert callbacks(label) == [("SUCCESSFUL", f"{label} finished", None)] * 2


def column_is_null(pk):
    """SQL NULL in the column. A JSON null would also read back as None."""
    return OxTask.objects.filter(pk=pk, metadata__isnull=True).exists()


# -- real 1.10.0 workers, rows the current code enqueued --------------------------


def test_real_1_10_0_workers_finish_what_the_current_code_enqueued_with_metadata(
    released, tmp_path
):
    require_the_table_at_0009()
    carrying = fleet.build("carrying", metadata_for)
    bare = fleet.build("bare")
    for name, pk in carrying.items():
        stored = OxTask.objects.values_list("metadata", flat=True).get(pk=pk)
        assert canonical(stored) == canonical(metadata_for(name)), name
    assert [name for name, pk in bare.items() if not column_is_null(pk)] == []

    finish_everything(released, "released", tmp_path)

    got, control = recorded(carrying), recorded(bare)
    # As 1.10.0 records the same shapes without metadata, in the same run.
    assert got == control
    assert_finished_as_built("carrying", got)
    assert_finished_as_built("bare", control)

    # The metadata, read by the current code, is what was stored: on a node
    # released from WAITING, on one cancelled, on a batch member, on the
    # unique key's holder.
    backend = fleet_tasks.member.get_backend()
    for name, pk in carrying.items():
        result = backend.get_result(pk)
        assert isinstance(result, OxTaskResult), type(result)
        assert canonical(result.metadata) == canonical(metadata_for(name)), name
        stored = OxTask.objects.values_list("metadata", flat=True).get(pk=pk)
        assert canonical(stored) == canonical(metadata_for(name)), name
    assert [name for name, pk in bare.items() if not column_is_null(pk)] == []


# -- a real 1.10.0 producer, rows the current workers run --------------------------


def test_what_a_real_1_10_0_producer_builds_is_finished_by_the_current_workers(
    released, tmp_path
):
    require_the_table_at_0009()
    producer = run_fleet_process(
        "producer-1.10.0", released, "produce", "released", tmp_path=tmp_path
    )
    process = producer.reported("process")
    assert (process["version"], process["metadata_field"]) == (VERSION, False)
    produced = producer.reported("produced")
    control = fleet.build("current")

    # Rows 1.10.0 inserted without naming the column: NULL, and empty to read.
    backend = fleet_tasks.member.get_backend()
    for name, pk in produced.items():
        assert column_is_null(pk), name
        result = backend.get_result(pk)
        assert isinstance(result, OxTaskResult), type(result)
        assert result.metadata == {}, name

    finish_everything(CURRENT, "current", tmp_path)

    got, expected = recorded(produced), recorded(control)
    assert got == expected
    assert_finished_as_built("released", got)
    assert_finished_as_built("current", expected)
    assert [name for name, pk in produced.items() if not column_is_null(pk)] == []
