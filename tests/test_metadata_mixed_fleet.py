"""
Task metadata in a mixed fleet, with real django-ox 1.10.0 processes.

Between `migrate` and the last restart, a rolling deploy runs 1.10.0 beside
this release on the table migration 0009 gave a metadata column. Tests 2 and
3 in test_metadata_schema.py send 1.10.0's statements from this process,
built from the 0008 model state. The tests here run 1.10.0 itself: the source
tag v1.10.0 shipped, unpacked from tests/fixtures/ and never installed, in a
process of its own on this test's database.

  * A 1.10.0 ox_worker finishes rows the current code enqueued with metadata.
    It records each outcome exactly as it records the same task enqueued
    without metadata, in the same run, and the metadata stays as stored.
  * A 1.10.0 ox_worker renews the lease on such a row while it runs it, and a
    1.10.0 reaper takes one back from a worker that died, to READY or to LOST.
    Each is recorded as the same task without metadata is, and the metadata
    stays as stored.
  * A 1.10.0 producer inserts rows without naming the column. They read as
    empty, and the current ox_worker runs them, where a takes_context task
    saves metadata onto one.
  * A 1.10.0 process runs every scenario of tests/metadata_statements.py, once
    a session. What it sends is what tests/test_metadata_worker.py holds an
    attempt of the current code to, statement for statement.

Every process first checks which django_ox it imported (tests/metadata_fleet.py)
and is waited on with a bound, then killed if it is still running.
"""

import dataclasses
import json
import os
import re
import subprocess
import sys
from datetime import timedelta
from pathlib import Path
from types import MappingProxyType

import pytest
from django.conf import settings
from django.db import connections, router
from django.db.migrations.recorder import MigrationRecorder
from django.utils import timezone

import django_ox
from django_ox import OxTaskResult
from django_ox.compat import default_task_backend
from django_ox.models import OxTask

from . import metadata_fleet_tasks as fleet
from . import metadata_statements
from ._historical import VERSION, extract_released_django_ox
from .conftest import wait_for
from .metadata_fleet import MARKER, PREMISE_FAILED
from .metadata_tasks import names_metadata

REPO_ROOT = Path(__file__).resolve().parent.parent

#: A side of the fleet: the directory its django_ox is imported from, the
#: version that django_ox must report, and whether its OxTask model has the
#: metadata field ("yes" or "no"). Unreleased code reports the last release's
#: version, so the directory and the field are what tell the two apart.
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


#: Where the vendored archive was unpacked, once it has been: one copy a
#: process, whichever fixture asks first.
_UNPACKED = []


def released_side(tmp_path_factory):
    """The 1.10.0 side, its source unpacked from the vendored archive."""
    if not _UNPACKED:
        directory = tmp_path_factory.mktemp("django-ox-1.10.0")
        _UNPACKED.append(extract_released_django_ox(directory))
    return (_UNPACKED[0], VERSION, "no")


@pytest.fixture(scope="module")
def released_django_ox(tmp_path_factory):
    """The 1.10.0 side, for the tests of this module."""
    return released_side(tmp_path_factory)


def alias():
    return router.db_for_write(OxTask)


def canonical(value):
    """JSON text that tells true from 1 and ignores key order."""
    return json.dumps(value, sort_keys=True, ensure_ascii=False)


def stored_column(pk):
    return OxTask.objects.using(alias()).values_list("metadata", flat=True).get(pk=pk)


def column_is_null(pk):
    """SQL NULL in the column. A JSON null would also read back as None."""
    return OxTask.objects.using(alias()).filter(pk=pk, metadata__isnull=True).exists()


def require_the_table_at_0009():
    """The premise of both tests: the current code migrated this database."""
    conn = connections[alias()]
    applied = MigrationRecorder(conn).applied_migrations()
    assert ("django_ox", "0009_metadata") in applied, sorted(applied)
    with conn.cursor() as cursor:
        columns = {
            col.name
            for col in conn.introspection.get_table_description(
                cursor, OxTask._meta.db_table
            )
        }
    assert "metadata" in columns, columns


class Finished:
    def __init__(self, name, code, stdout, stderr):
        self.name, self.code, self.stdout, self.stderr = name, code, stdout, stderr

    def reported(self, key):
        """The value the process reported under `key`."""
        for line in self.stdout.splitlines():
            if line.startswith(MARKER):
                fields = json.loads(line.removeprefix(MARKER))
                if key in fields:
                    return fields[key]
        raise AssertionError(f"{self.name} reported no {key!r}\n{self.describe()}")

    def describe(self):
        return (
            f"{self.name} exited {self.code}\n--- stdout\n{self.stdout[-4000:]}"
            f"\n--- stderr\n{self.stderr[-8000:]}"
        )


class Running:
    """A fleet process that has been started and not yet waited for."""

    def __init__(self, name, process, out, err):
        self.name, self.process, self.out, self.err = name, process, out, err

    def finish(self, timeout=None):
        """Wait for the process to end by itself, and say how it ended."""
        try:
            code = self.process.wait(timeout=timeout or PROCESS_TIMEOUT)
        except subprocess.TimeoutExpired:
            code = None
        finally:
            self.stop()
        finished = Finished(self.name, code, self.out.read_text(), self.err.read_text())
        if code is None:
            pytest.fail(
                f"{self.name} was still running after {timeout or PROCESS_TIMEOUT}s "
                f"and was killed\n{finished.describe()}"
            )
        assert code != PREMISE_FAILED, finished.describe()
        return finished

    def stop(self):
        """SIGKILL, as a worker dies that is given no chance to finish."""
        if self.process.poll() is None:
            self.process.kill()
        self.process.wait()

    def describe(self):
        return Finished(
            self.name, self.process.poll(), self.out.read_text(), self.err.read_text()
        ).describe()


def start_fleet_process(name, side, *args, log_dir):
    """
    tests/metadata_fleet.py on one side of the fleet, against this test's
    database, started and left running. Coverage's subprocess hooks stay out
    of the child, which would otherwise trace the unpacked 1.10.0 tree as
    well.
    """
    source, version, column = side
    conn = connections[alias()]
    db_name = conn.settings_dict["NAME"]
    if conn.vendor == "sqlite":
        db_name = Path(db_name).resolve()
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith("COV_CORE") and key != "COVERAGE_PROCESS_START"
    }
    env.update(
        DJANGO_SETTINGS_MODULE=settings.SETTINGS_MODULE,
        OX_TEST_DB_NAME=str(db_name),
        OX_TEST_LOG_LEVEL="INFO",
        # The source under test first, so it wins over any installed or
        # editable django-ox; the repository root for the tests package.
        PYTHONPATH=os.pathsep.join([str(source), str(REPO_ROOT)]),
    )
    out, err = log_dir / f"{name}.out", log_dir / f"{name}.err"
    with out.open("w") as stdout, err.open("w") as stderr:
        process = subprocess.Popen(  # noqa: S603
            [
                sys.executable,
                "-m",
                "tests.metadata_fleet",
                version,
                str(source),
                column,
                *args,
            ],
            env=env,
            cwd=REPO_ROOT,
            stdout=stdout,
            stderr=stderr,
        )
    return Running(name, process, out, err)


def run_fleet_process(name, side, *args, log_dir):
    """The same process, run to completion."""
    return start_fleet_process(name, side, *args, log_dir=log_dir).finish()


# -- 4: a real 1.10.0 worker, rows the current code enqueued --------------------


#: Each task, what 1.10.0 records for one attempt of it: status, attempts,
#: max_attempts, return value, and each error as its class and last line.
EXPECTED = {
    "plain_succeeds": ("SUCCESSFUL", 1, 3, "plain succeeded", []),
    "plain_retries": (
        "READY",
        1,
        3,
        None,
        [("builtins.ValueError", "ValueError: plain_retries failed")],
    ),
    "plain_fails": (
        "FAILED",
        1,
        1,
        None,
        [("builtins.ValueError", "ValueError: plain_fails failed")],
    ),
    "context_succeeds": ("SUCCESSFUL", 1, 3, "context succeeded on attempt 1", []),
    "context_retries": (
        "READY",
        1,
        3,
        None,
        [("builtins.ValueError", "ValueError: context_retries failed on attempt 1")],
    ),
    "context_fails": (
        "FAILED",
        1,
        1,
        None,
        [("builtins.ValueError", "ValueError: context_fails failed on attempt 1")],
    ),
}


def metadata_for(name):
    """STORED, marked with its row, so no row can pass on another's value."""
    return {**STORED, "row": name}


def outcome(pk):
    """
    What the worker wrote, in the terms a second row with the same task can
    be compared on: everything but ids and instants.
    """
    row = OxTask.objects.using(alias()).get(pk=pk)
    return {
        "status": row.status,
        "attempts": row.attempts,
        "max_attempts": row.max_attempts,
        "return_value": row.return_value,
        "errors": [
            (error["exception_class_path"], error["traceback"].strip().splitlines()[-1])
            for error in row.errors
        ],
        "worker_ids": row.worker_ids,
        "lease_epoch": row.lease_epoch,
        "locked_by": row.locked_by,
        "locked_at": row.locked_at is not None,
        "lease_expires_at": row.lease_expires_at is not None,
        "started_at": row.started_at is not None,
        "finished_at": row.finished_at is not None,
        "run_after": row.run_after is not None,
    }


def test_a_real_1_10_0_worker_finishes_a_row_that_carries_metadata(
    released_django_ox, tmp_path
):
    require_the_table_at_0009()
    carrying = {
        name: getattr(fleet, name).using(metadata=metadata_for(name)).enqueue().id
        for name in EXPECTED
    }
    bare = {name: getattr(fleet, name).enqueue().id for name in EXPECTED}
    as_enqueued = {name: canonical(stored_column(pk)) for name, pk in carrying.items()}
    assert as_enqueued == {name: canonical(metadata_for(name)) for name in EXPECTED}
    assert [name for name, pk in bare.items() if not column_is_null(pk)] == []

    before = timezone.now()
    worker = run_fleet_process(
        "ox_worker-1.10.0",
        released_django_ox,
        "ox_worker",
        "--batch",
        "--interval",
        "0.05",
        log_dir=tmp_path,
    )
    after = timezone.now()
    assert worker.code == 0, worker.describe()
    process = worker.reported("process")
    assert (process["version"], process["metadata_field"]) == (VERSION, False)

    for name, (status, attempts, max_attempts, value, errors) in EXPECTED.items():
        got, control = outcome(carrying[name]), outcome(bare[name])
        # As 1.10.0 records the task without metadata, in the same run.
        assert got == control, (name, got, control, worker.describe())
        assert (
            got["status"],
            got["attempts"],
            got["max_attempts"],
            got["return_value"],
            got["errors"],
        ) == (status, attempts, max_attempts, value, errors), (name, got)
        assert len(got["worker_ids"]) == 1, (name, got)
        assert (got["locked_by"], got["locked_at"], got["lease_expires_at"]) == (
            None,
            False,
            False,
        ), (name, got)
        if status == "READY":
            # The backoff's hour, on the worker's clock, which is this one.
            for pk in (carrying[name], bare[name]):
                run_after = OxTask.objects.using(alias()).get(pk=pk).run_after
                assert (
                    before + timedelta(hours=1)
                    <= run_after
                    <= after + timedelta(hours=1)
                ), (name, before, run_after, after)

        # The metadata, read by the current code, is what was stored.
        result = default_task_backend.get_result(carrying[name])
        assert isinstance(result, OxTaskResult), type(result)
        assert canonical(result.metadata) == canonical(metadata_for(name)), name
        assert canonical(stored_column(carrying[name])) == as_enqueued[name], name
        assert default_task_backend.get_result(bare[name]).metadata == {}, name
        assert column_is_null(bare[name]), name


# -- a real 1.10.0 worker renews, and reaps, rows that carry metadata -----------

#: Seconds, passed to ox_worker as --lock-timeout. The worker renews every
#: third of it, so the first renewal is two seconds away, and its renewals
#: would have to stall for four before the worker reaped its own task.
LOCK_TIMEOUT = 6


def lease(pk):
    row = OxTask.objects.using(alias()).values("status", "lease_expires_at").get(pk=pk)
    return row["status"], row["lease_expires_at"]


def running(*pks):
    return all(lease(pk)[0] == "RUNNING" for pk in pks)


def renewed(pk, since):
    """Still RUNNING, on a lease that ends later than the one seen at `since`."""
    status, expires = lease(pk)
    return status == "RUNNING" and expires > since


def assert_metadata_as_enqueued(name, carrying, bare):
    """The carrying row holds what it was enqueued with; the bare one, NULL."""
    result = default_task_backend.get_result(carrying)
    assert canonical(result.metadata) == canonical(metadata_for(name)), name
    assert canonical(stored_column(carrying)) == canonical(metadata_for(name)), name
    assert default_task_backend.get_result(bare).metadata == {}, name
    assert column_is_null(bare), name


def test_a_real_1_10_0_worker_renews_the_lease_on_a_row_that_carries_metadata(
    released_django_ox, tmp_path
):
    require_the_table_at_0009()
    release = tmp_path / "release"
    task = fleet.runs_until_released
    carrying = task.using(metadata=metadata_for("renewed")).enqueue(str(release)).id
    bare = task.enqueue(str(release)).id

    worker = start_fleet_process(
        "ox_worker-1.10.0",
        released_django_ox,
        "ox_worker",
        "--batch",
        "--interval",
        "0.05",
        "--concurrency",
        "2",
        "--lock-timeout",
        str(LOCK_TIMEOUT),
        log_dir=tmp_path,
    )
    try:
        assert wait_for(lambda: running(carrying, bare), timeout=60), worker.describe()
        claimed = {pk: lease(pk)[1] for pk in (carrying, bare)}
        # Both attempts are held open, so the only thing that moves a lease
        # is the worker's renewal: 1.10.0's UPDATE of the lease columns.
        assert wait_for(
            lambda: all(renewed(pk, claimed[pk]) for pk in (carrying, bare)),
            timeout=60,
        ), worker.describe()
        assert canonical(stored_column(carrying)) == canonical(metadata_for("renewed"))
        release.touch()
        finished = worker.finish()
    finally:
        worker.stop()
    assert finished.code == 0, finished.describe()

    got, control = outcome(carrying), outcome(bare)
    assert got == control, (got, control, finished.describe())
    assert (got["status"], got["attempts"], got["return_value"]) == (
        "SUCCESSFUL",
        1,
        "released",
    ), got
    assert_metadata_as_enqueued("renewed", carrying, bare)


@pytest.mark.parametrize(
    ("budget", "status", "attempts", "epoch", "value"),
    [
        (3, "SUCCESSFUL", 2, 3, "finished on attempt 2"),
        (1, "LOST", 1, 1, None),
    ],
    ids=["requeued_and_run_again", "out_of_attempts"],
)
def test_a_real_1_10_0_reaper_takes_back_a_row_that_carries_metadata(
    budget, status, attempts, epoch, value, released_django_ox, tmp_path
):
    require_the_table_at_0009()
    never = tmp_path / "never-created"
    task = dataclasses.replace(fleet.hangs_on_its_first_attempt, max_attempts=budget)
    carrying = task.using(metadata=metadata_for("reaped")).enqueue(str(never)).id
    bare = task.enqueue(str(never)).id
    options = ("--interval", "0.05", "--concurrency", "2")

    dying = start_fleet_process(
        "dying-ox_worker-1.10.0",
        released_django_ox,
        "ox_worker",
        *options,
        log_dir=tmp_path,
    )
    try:
        assert wait_for(lambda: running(carrying, bare), timeout=60), dying.describe()
    finally:
        dying.stop()
    # The worker died holding both rows. Their leases are aged here, as the
    # clock would age them, so nothing below waits out a LOCK_TIMEOUT.
    stale = timezone.now() - timedelta(hours=1)
    aged = OxTask.objects.using(alias()).filter(pk__in=[carrying, bare])
    assert aged.update(locked_at=stale, lease_expires_at=stale) == 2

    reaper = run_fleet_process(
        "reaping-ox_worker-1.10.0",
        released_django_ox,
        "ox_worker",
        "--batch",
        *options,
        log_dir=tmp_path,
    )
    assert reaper.code == 0, reaper.describe()

    got, control = outcome(carrying), outcome(bare)
    assert got == control, (got, control, reaper.describe())
    assert (
        got["status"],
        got["attempts"],
        got["lease_epoch"],
        got["return_value"],
    ) == (status, attempts, epoch, value), (got, reaper.describe())
    if status == "LOST":
        assert [path for path, _ in got["errors"]] == [
            "django_ox.exceptions.TaskAbandoned"
        ], got
    assert_metadata_as_enqueued("reaped", carrying, bare)


# -- 5: a real 1.10.0 producer, rows the current worker runs --------------------


SAVED = {"saved_by": "the current worker", "seen": {}}

INSERT = re.compile(r"INSERT INTO [`\"]?(\w+)[`\"]? \((.*?)\) VALUES", re.DOTALL)


def inserted_columns(sql):
    """
    The column list of an INSERT into the task table. Only the list: the
    captured text carries the values too, and a task path in this suite says
    "metadata" in its module name.
    """
    match = INSERT.match(sql.lstrip())
    assert match is not None, sql
    assert match.group(1) == OxTask._meta.db_table, sql
    return {name.strip().strip('`"') for name in match.group(2).split(",")}


def test_a_real_1_10_0_producer_row_is_run_by_the_new_worker(
    released_django_ox, tmp_path
):
    require_the_table_at_0009()
    producer = run_fleet_process(
        "producer-1.10.0", released_django_ox, "produce", log_dir=tmp_path
    )
    assert producer.code == 0, producer.describe()
    process = producer.reported("process")
    assert (process["version"], process["metadata_field"]) == (VERSION, False)
    produced = producer.reported("produced")
    ids, inserts = produced["ids"], produced["inserts"]

    # One INSERT per enqueue() and one for the enqueue_many() call, each
    # naming every column but metadata.
    assert len(inserts) == 3, inserts
    before_0009 = {f.column for f in OxTask._meta.concrete_fields} - {"metadata"}
    for sql in inserts:
        assert inserted_columns(sql) == before_0009, sql
    for name, pk in ids.items():
        assert column_is_null(pk), name
        result = default_task_backend.get_result(pk)
        assert isinstance(result, OxTaskResult), type(result)
        assert (str(result.status), result.metadata) == ("READY", {}), name

    worker = run_fleet_process(
        "ox_worker-current",
        CURRENT,
        "ox_worker",
        "--batch",
        "--interval",
        "0.05",
        log_dir=tmp_path,
    )
    assert worker.code == 0, worker.describe()
    process = worker.reported("process")
    assert (process["version"], process["metadata_field"]) == (CURRENT[1], True)

    for name in ("plain", "bulk"):
        result = default_task_backend.get_result(ids[name])
        assert (str(result.status), result.metadata) == ("SUCCESSFUL", {}), (
            name,
            worker.describe(),
        )
        assert result.return_value == "plain succeeded", name
        assert column_is_null(ids[name]), name

    saved = default_task_backend.get_result(ids["saving"])
    assert str(saved.status) == "SUCCESSFUL", (saved.errors, worker.describe())
    # The context started from {}; the explicit save stored the value while
    # the attempt ran, and the row holds it now.
    assert canonical(saved.return_value) == canonical(
        {"seen": {}, "stored_during_the_attempt": SAVED}
    ), saved.return_value
    assert canonical(saved.metadata) == canonical(SAVED)
    assert canonical(stored_column(ids["saving"])) == canonical(SAVED)


# -- the statements a real 1.10.0 sends ----------------------------------------

#: What released_statements captured, once it has. A test module that imports
#: the fixture registers it again, and each registration runs it: this is
#: what keeps the capture to one a process.
_CAPTURED = []


# Named apart from the function, so a module that imports the function can
# still take the fixture as an argument called released_statements.
@pytest.fixture(scope="session", name="released_statements")
def released_statements_fixture(django_db_setup, django_db_blocker, tmp_path_factory):
    """
    What a real 1.10.0 process sends for every scenario of
    tests/metadata_statements.py, as scenario -> phase -> masked statements:
    what the current code's statements are compared with.

    Captured live, once a session, on this session's database and under its
    settings, so both sides of the comparison come from one Django, one
    driver and one database server, and no statement text is kept in the
    repository to go stale when one of them changes how it writes SQL.

    The 1.10.0 process clears the task table between scenarios. A session
    fixture is set up before the first test that asks for it opens its own
    transaction or writes a row, which is what makes that safe.

    Every test of a session is handed the same capture, so it is read-only.
    """
    if not _CAPTURED:
        with django_db_blocker.unblock():
            require_the_table_at_0009()
            try:
                capture = run_fleet_process(
                    "statements-1.10.0",
                    released_side(tmp_path_factory),
                    "statements",
                    log_dir=tmp_path_factory.mktemp("statements-1.10.0"),
                )
            finally:
                # No test's flush or rollback follows a session fixture. If
                # the process died part way, the row of the scenario it was
                # in must not be there for whichever test runs next.
                OxTask.objects.using(alias()).all().delete()
        assert capture.code == 0, capture.describe()
        process = capture.reported("process")
        assert (process["version"], process["metadata_field"]) == (VERSION, False)
        sent = capture.reported("statements")
        assert sorted(sent) == sorted(metadata_statements.every_scenario_key())
        _CAPTURED.append(
            MappingProxyType(
                {
                    key: MappingProxyType(
                        {phase: tuple(sql) for phase, sql in phases.items()}
                    )
                    for key, phases in sent.items()
                }
            )
        )
    return _CAPTURED[0]


def sets_status(sql, status):
    """Whether an UPDATE assigns `status` to the status column."""
    return re.search(rf"""[`"]status[`"] = '{status}'""", sql) is not None


def test_a_real_1_10_0_runs_every_scenario_an_attempt_is_held_to(released_statements):
    """
    What makes the comparison in tests/test_metadata_worker.py mean
    something: the 1.10.0 process ran every scenario to the outcome the
    scenario is named for, each with one claim and one outcome written, and
    nothing it sent names a metadata column.
    """
    # Both kinds 1.10.0 can run, to each outcome of each mode, through every
    # call: worker and run_tasks to three outcomes through their 4 and 3
    # calls, stuck to two through 2, locking to three through 1.
    assert len(released_statements) == 2 * 3 * (4 + 3) + 2 * 2 * 2 + 2 * 3 * 1
    for key, phases in released_statements.items():
        mode, _kind, outcome = key.split("/")[:3]
        expected_phases = ["run_tasks"] if mode == "run_tasks" else ["claim", "execute"]
        assert sorted(phases) == expected_phases, key
        sent = [sql for phase in expected_phases for sql in phases[phase]]
        assert not [sql for sql in sent if names_metadata(sql)], key

        updates = metadata_statements.updates(phases)
        assert len(updates) == 2, (key, updates)
        claim, write = updates
        assert sets_status(claim, "RUNNING"), (key, claim)
        status = metadata_statements.expected_status(outcome)
        assert sets_status(write, status), (key, write)
        # The outcome is the last thing an attempt sends.
        assert sent[-1] == write, key
        if mode == "worker":
            assert phases["execute"] == (write,), key
