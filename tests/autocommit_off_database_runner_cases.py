"""
Tests as a project writes them, for tasks that read from "legacy", a second
database configured with "AUTOCOMMIT": False and a persistent connection.

tests/test_autocommit_off_database_runner.py runs each class in a pytest
session of its own, under tests/settings_autocommit_off_database.py. So
Django's own test setup prepares legacy, and nothing has touched its
connection since. A TestCase holds it in an atomic block, which Django
opens while autocommit is off. A TransactionTestCase finds it as the setup
left it: open and out of autocommit, and on PostgreSQL inside a
transaction. 1.10.0 runs every task in each of them.
"""

from django.db import connections
from django.test import TestCase, TransactionTestCase

from django_ox.compat import task
from django_ox.models import OxTask
from django_ox.testing import run_tasks
from django_ox.worker import Worker

from .tasks import STATE


@task
def reads_legacy(label):
    with connections["legacy"].cursor() as cursor:
        cursor.execute("SELECT 1")
    STATE.setdefault("ran", []).append(label)
    return label


def enqueue_three():
    for label in ("t0", "t1", "t2"):
        reads_legacy.enqueue(label)


def assert_every_task_ran(case):
    case.assertEqual(STATE.get("ran"), ["t0", "t1", "t2"])
    statuses = list(OxTask.objects.values_list("status", flat=True))
    case.assertEqual(statuses, [OxTask.Status.SUCCESSFUL] * 3)


class RunTasksInATestCase(TestCase):
    databases = {"default", "legacy"}

    def test_run_tasks_runs_every_task(self):
        legacy = connections["legacy"]
        self.assertTrue(legacy.in_atomic_block)
        self.assertFalse(legacy.commit_on_exit)
        enqueue_three()

        self.assertEqual(len(run_tasks()), 3)

        assert_every_task_ran(self)


class RunTasksInATransactionTestCase(TransactionTestCase):
    databases = {"default", "legacy"}

    def test_run_tasks_runs_every_task(self):
        legacy = connections["legacy"]
        self.assertIsNotNone(legacy.connection)
        self.assertFalse(legacy.autocommit)
        self.assertFalse(legacy.in_atomic_block)
        enqueue_three()

        self.assertEqual(len(run_tasks()), 3)

        assert_every_task_ran(self)


class ARunOnceLoopInATransactionTestCase(TransactionTestCase):
    databases = {"default", "legacy"}

    def test_a_run_once_loop_runs_every_task(self):
        legacy = connections["legacy"]
        self.assertIsNotNone(legacy.connection)
        self.assertFalse(legacy.autocommit)
        enqueue_three()
        worker = Worker(backoff_initial=0)

        ran = 0
        while worker.run_once():
            ran += 1

        self.assertEqual(ran, 3)
        assert_every_task_ran(self)
