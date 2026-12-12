"""
Under Django's own test setup, run_tasks() and a run_once() loop run every
task of a project with a second database configured with "AUTOCOMMIT":
False, as 1.10.0 does. The refusal of a manual transaction checks the
worker's database only.

The setup leaves that database's connection open and out of autocommit, on
PostgreSQL inside a transaction, and a TestCase holds it in an atomic block
that Django opens while autocommit is off. A refusal that checked every
database would refuse each case here before its first claim, and the
TestCase case could not follow the message's advice: Django refuses
commit(), rollback() and set_autocommit() inside an atomic block.

Each case in tests/autocommit_off_database_runner_cases.py runs alone in a
pytest session of its own, under tests/settings_autocommit_off_database.py,
through this repository's pytest-django configuration. Run alone, nothing
closes the connection between the setup and the test. The sessions share
two databases, which this module creates and drops: the primary engine's
and legacy's.
"""

import os
import subprocess
import sys
from pathlib import Path

import pytest
from django.conf import settings
from django.db import connection

REPO = Path(__file__).resolve().parent.parent
CASES = "tests/autocommit_off_database_runner_cases.py"

pytestmark = pytest.mark.skipif(
    connection.vendor == "sqlite",
    reason="Django's test setup cannot prepare an SQLite database with "
    "AUTOCOMMIT off: its schema editor refuses to run on such a connection",
)


def _without_a_database(sql):
    with connection._nodb_cursor() as cursor:
        cursor.execute(sql)


def _drop(names):
    for name in names:
        _without_a_database(
            f"DROP DATABASE IF EXISTS {connection.ops.quote_name(name)}"
        )


@pytest.fixture(scope="module")
def sessions_name(django_db_blocker):
    """
    The OX_TEST_DB_NAME the sessions run under. On PostgreSQL legacy's test
    database is created here: Django's test setup cannot create it, because
    CREATE DATABASE refuses to run in the transaction that a connection with
    autocommit off opens. The sessions reuse it, as a project's runner with
    --keepdb does, and every session reuses the primary one the first made.
    """
    name = f"ox_runner_{os.getpid()}"
    made = [f"test_{name}", f"test_{name}_legacy"]
    with django_db_blocker.unblock():
        _drop(made)
        if connection.vendor == "postgresql":
            _without_a_database(f"CREATE DATABASE {connection.ops.quote_name(made[1])}")
    try:
        yield name
    finally:
        with django_db_blocker.unblock():
            _drop(made)


@pytest.mark.parametrize(
    "case",
    [
        "RunTasksInATestCase",
        "RunTasksInATransactionTestCase",
        "ARunOnceLoopInATransactionTestCase",
    ],
)
def test_every_task_runs_under_djangos_test_setup(sessions_name, case):
    session = subprocess.run(  # noqa: S603
        [
            sys.executable,
            "-m",
            "pytest",
            "-p",
            "no:cacheprovider",
            "-q",
            "--no-header",
            "--reuse-db",
            "--ds=tests.settings_autocommit_off_database",
            f"{CASES}::{case}",
        ],
        cwd=REPO,
        env={
            **os.environ,
            "OX_BASE_SETTINGS": settings.SETTINGS_MODULE,
            "OX_TEST_DB_NAME": sessions_name,
        },
        capture_output=True,
        text=True,
        timeout=300,
        check=False,
    )
    output = session.stdout + session.stderr
    assert session.returncode == 0, "\n".join(output.splitlines()[-60:])
    assert "1 passed" in output
