"""
Task metadata in the test helpers, the admin, the operator commands and the
configuration: the test backends, run_tasks(), retry, discard and prune, the
detail page, and METADATA_MAX_BYTES.
"""

import json
import logging
import os
import subprocess
import sys
from datetime import timedelta
from io import StringIO

import pytest
from asgiref.sync import async_to_sync
from django.contrib.auth.models import User
from django.core.exceptions import ImproperlyConfigured
from django.core.management import call_command
from django.test import TestCase, override_settings
from django.urls import reverse
from django.utils import timezone

from django_ox import OxTaskResult
from django_ox.actions import retry
from django_ox.compat import (
    InvalidTask,
    default_task_backend,
    task,
    task_backends,
    task_finished,
)
from django_ox.models import OxTask
from django_ox.testing import run_tasks
from django_ox.worker import Worker

from . import metadata_tasks as mt
from .tasks import STATE

IMMEDIATE = {"default": {"BACKEND": "django_ox.testing.ImmediateBackend"}}
DUMMY = {"default": {"BACKEND": "django_ox.testing.DummyBackend"}}


def events(caplog, name):
    return [r for r in caplog.records if getattr(r, "event", None) == name]


# -- 33 -----------------------------------------------------------------------


@override_settings(TASKS=IMMEDIATE)
def test_immediate_backend_runs_a_metadata_task(caplog):
    caplog.set_level(logging.WARNING, logger="django_ox")
    backend = task_backends["default"]
    assert type(backend).supports_metadata is True

    result = mt.update_metadata.using(metadata={"total": 2}).enqueue(done=2)
    assert isinstance(result, OxTaskResult)
    assert result.status == "SUCCESSFUL"
    assert result.metadata == {"total": 2, "done": 2}
    assert result.return_value == {"total": 2, "done": 2}

    # Kept on failure too, and the receivers see it.
    finished = []

    def receiver(sender, task_result, **kwargs):
        finished.append(dict(task_result.metadata))

    task_finished.connect(receiver)
    try:
        failed = mt.update_metadata_and_fail.using(metadata={"total": 2}).enqueue(
            done=1
        )
    finally:
        task_finished.disconnect(receiver)
    assert failed.status == "FAILED"
    assert failed.metadata == {"total": 2, "done": 1}
    assert finished == [{"total": 2, "done": 1}]

    # An explicit save, sync and async.
    saved = mt.set_true.using(metadata={"flag": 1}).enqueue()
    assert saved.metadata == {"flag": True}
    asaved = async_to_sync(mt.async_save.using(metadata={"total": 2}).aenqueue)(done=1)
    assert asaved.status == "SUCCESSFUL"
    # The value left after the save could not be kept; the saved one is.
    assert asaved.metadata == {"total": 2, "done": 1}

    # Unsaveable metadata never changes the outcome, and is logged.
    caplog.clear()
    kept = mt.set_unsaveable.using(metadata={"total": 1}).enqueue("too_large")
    assert kept.status == "SUCCESSFUL"
    assert kept.metadata == {"total": 1}
    (unsaved,) = events(caplog, "task_metadata_unsaved")
    assert (unsaved.task_path, unsaved.backend, unsaved.reason) == (
        "tests.metadata_tasks.set_unsaveable",
        "default",
        "too_large",
    )

    # Invalid metadata at enqueue is refused as OxBackend refuses it.
    with pytest.raises(InvalidTask, match=r"metadata must be a dict\."):
        mt.update_metadata.using(metadata=["a"])

    # The context is bound only while its attempt runs.
    mt.keep_context.enqueue()
    with pytest.raises(RuntimeError, match="after the attempt"):
        STATE["context"].save_metadata()


@override_settings(TASKS=DUMMY)
def test_dummy_backend_keeps_enqueue_metadata():
    backend = task_backends["default"]
    assert type(backend).supports_metadata is True
    result = mt.plain_ok.using(metadata={"trace_id": "t", "tags": ("a",)}).enqueue()
    assert isinstance(result, OxTaskResult)
    assert result.status == "READY"
    assert result.metadata == {"trace_id": "t", "tags": ["a"]}

    stored = backend.get_result(result.id)
    assert isinstance(stored, OxTaskResult)
    assert stored.metadata == {"trace_id": "t", "tags": ["a"]}
    # The caller's copy and the stored one do not share the dict.
    result.metadata["trace_id"] = "changed"
    assert stored.metadata["trace_id"] == "t"
    result.refresh()
    assert result.metadata == {"trace_id": "t", "tags": ["a"]}

    assert mt.plain_ok.enqueue().metadata == {}
    with pytest.raises(InvalidTask, match=r"metadata keys must be strings\."):
        mt.plain_ok.using(metadata={1: "a"})


# -- 34 -----------------------------------------------------------------------


class TestRunTasksStoresMetadata(TestCase):
    def test_run_tasks_stores_metadata_in_a_testcase_and_returns_it(self):
        changed = mt.update_metadata.using(metadata={"total": 2}).enqueue(done=2)
        saved = mt.set_true.using(metadata={"flag": 1}).enqueue()
        untouched = mt.context_reads_ok.using(metadata={"a": 1}).enqueue()

        results = {result.id: result for result in run_tasks()}

        assert results[changed.id].metadata == {"total": 2, "done": 2}
        assert results[saved.id].metadata == {"flag": True}
        assert results[untouched.id].metadata == {"a": 1}
        assert all(isinstance(r, OxTaskResult) for r in results.values())
        assert OxTask.objects.get(pk=changed.id).metadata == {"total": 2, "done": 2}
        assert default_task_backend.get_result(saved.id).metadata == {"flag": True}
        changed.refresh()
        assert changed.metadata == {"total": 2, "done": 2}


# -- 35 -----------------------------------------------------------------------


def a_finished_row(status, metadata, *, days_ago=30):
    result = mt.plain_ok.using(metadata=metadata).enqueue()
    OxTask.objects.filter(pk=result.id).update(
        status=status,
        attempts=1,
        finished_at=timezone.now() - timedelta(days=days_ago),
    )
    return result.id


def metadata_of(pk):
    return OxTask.objects.values_list("metadata", flat=True).get(pk=pk)


@pytest.mark.django_db(transaction=True)
def test_retry_discard_and_prune_leave_or_remove_metadata_as_documented():
    kept = {"total": 4, "done": 2}

    by_action = a_finished_row(OxTask.Status.FAILED, kept)
    assert retry(by_action) is True
    assert OxTask.objects.get(pk=by_action).status == OxTask.Status.READY
    assert metadata_of(by_action) == kept

    by_command = a_finished_row(OxTask.Status.LOST, kept)
    call_command("ox_retry", str(by_command), stdout=StringIO())
    assert OxTask.objects.get(pk=by_command).status == OxTask.Status.READY
    assert metadata_of(by_command) == kept

    discarded = a_finished_row(OxTask.Status.FAILED, kept)
    call_command("ox_discard", str(discarded), stdout=StringIO())
    assert OxTask.objects.get(pk=discarded).status == OxTask.Status.DISCARDED
    assert metadata_of(discarded) == kept

    pruned = a_finished_row(OxTask.Status.SUCCESSFUL, kept)
    call_command("ox_prune", "--older-than", "7d", stdout=StringIO())
    assert not OxTask.objects.filter(pk=pruned).exists()
    # The rows that were not finished long enough ago keep theirs.
    assert metadata_of(by_action) == kept


@pytest.mark.django_db
def test_the_admin_detail_page_shows_metadata_read_only(client):
    user = User.objects.create_superuser("ops", "ops@example.com", "pw")
    client.force_login(user)
    pk = a_finished_row(OxTask.Status.FAILED, {"stage": "parse-7f3a", "done": 2})
    url = reverse("admin:django_ox_oxtask_change", args=[pk])

    response = client.get(url)
    assert response.status_code == 200
    body = response.content.decode()
    assert "parse-7f3a" in body
    assert 'name="metadata"' not in body
    assert "field-metadata" in body

    listing = client.get(reverse("admin:django_ox_oxtask_changelist")).content
    assert b"parse-7f3a" not in listing


# -- 36 -----------------------------------------------------------------------


def tasks_setting(**options):
    return {
        "default": {
            "BACKEND": "django_ox.backend.OxBackend",
            "QUEUES": ["default", "emails", "isolated-recipe"],
            "OPTIONS": {"MAX_ATTEMPTS": 3, **options},
        }
    }


REFUSED = [0, -1, 16 * 1024 * 1024 + 1, True, 2.5, "65536", None]


@pytest.mark.django_db
@pytest.mark.parametrize("value", [1, 1024, 65536, 16 * 1024 * 1024])
def test_a_valid_metadata_max_bytes_raises_nothing(settings, value):
    settings.TASKS = tasks_setting(METADATA_MAX_BYTES=value)
    backend = task_backends["default"]
    assert backend.check() == []
    assert backend.metadata_max_bytes == value
    Worker()
    # At every valid limit, the smallest included, a task that carries no
    # metadata is declared, enqueued and run: empty metadata takes no bytes.
    assert task(mt.stock_job).metadata == {}
    plain, in_context = mt.plain_ok.enqueue(), mt.context_ok.enqueue()
    worker = Worker(backoff_initial=0)
    assert [worker.run_once(), worker.run_once()] == [True, True]
    for result in (plain, in_context):
        row = OxTask.objects.get(pk=result.id)
        assert (row.status, row.metadata) == (OxTask.Status.SUCCESSFUL, None)


@pytest.mark.django_db
@pytest.mark.parametrize("value", REFUSED, ids=repr)
def test_metadata_max_bytes_is_checked_at_check_enqueue_and_worker_start(
    settings, value
):
    settings.TASKS = tasks_setting(METADATA_MAX_BYTES=value)
    backend = task_backends["default"]
    errors = backend.check()
    assert [e.id for e in errors] == ["django_ox.E012"]
    assert errors[0].msg == (
        "OPTIONS['METADATA_MAX_BYTES'] must be a whole number of bytes from 1 "
        f"to 16777216 that is not a bool, got {value!r}."
    )
    # Every enqueue refuses it, with metadata or without.
    with pytest.raises(ImproperlyConfigured, match="METADATA_MAX_BYTES"):
        mt.plain_ok.enqueue()
    with pytest.raises(ImproperlyConfigured, match="METADATA_MAX_BYTES"):
        mt.plain_ok.using(metadata={"a": 1}).enqueue()
    with pytest.raises(ImproperlyConfigured, match="METADATA_MAX_BYTES"):
        Worker()
    assert not OxTask.objects.exists()


@pytest.mark.django_db
def test_a_lower_limit_is_the_one_enqueue_and_a_save_hold_metadata_to(settings):
    settings.TASKS = tasks_setting(METADATA_MAX_BYTES=32)
    with pytest.raises(InvalidTask, match="more than the 32-byte limit"):
        mt.plain_ok.using(metadata={"blob": "x" * 40})
    fits = mt.update_metadata.using(metadata={"a": 1}).enqueue(b="y" * 40)
    worker = Worker(backoff_initial=0)
    assert worker.run_once() is True
    # Over the limit at the end of the attempt: the row keeps what it had.
    assert metadata_of(fits.id) == {"a": 1}


def ox_worker(options, *flags):
    """`manage.py ox_worker --batch` on this test database with extra OPTIONS."""
    from django.conf import settings
    from django.db import connection

    env = dict(os.environ)
    env["DJANGO_SETTINGS_MODULE"] = settings.SETTINGS_MODULE
    env["OX_TEST_TASKS_OPTIONS"] = options
    env["OX_TEST_DB_NAME"] = str(connection.settings_dict["NAME"])
    return subprocess.run(  # noqa: S603
        [sys.executable, "-m", "django", "ox_worker", "--batch", *flags],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize(
    ("flags", "message"),
    [([], "django_ox.E012"), (["--skip-checks"], "METADATA_MAX_BYTES")],
)
def test_ox_worker_refuses_to_start_on_a_refused_metadata_max_bytes(flags, message):
    completed = ox_worker(json.dumps({"METADATA_MAX_BYTES": 0}), *flags)
    assert completed.returncode == 1, completed.stdout + completed.stderr
    assert message in completed.stderr, completed.stderr


@pytest.mark.django_db(transaction=True)
def test_ox_worker_starts_on_a_valid_metadata_max_bytes():
    completed = ox_worker(json.dumps({"METADATA_MAX_BYTES": 1024}))
    assert completed.returncode == 0, completed.stdout + completed.stderr


def test_manage_py_check_reports_e012_in_a_plain_project():
    env = dict(os.environ)
    env["DJANGO_SETTINGS_MODULE"] = "tests.settings_plain"
    env["OX_TEST_TASKS_OPTIONS"] = json.dumps({"METADATA_MAX_BYTES": "64k"})
    completed = subprocess.run(
        [sys.executable, "-m", "django", "check"],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert completed.returncode == 1, completed.stdout + completed.stderr
    assert "django_ox.E012" in completed.stderr
