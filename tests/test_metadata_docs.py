"""
Task metadata as the documentation states it.

The first half runs code the pages print. The progress recipe in
docs/patterns.md, the first example and the typed snippet in
docs/configuration.md are cut from the page as it stands, written to a
package of the name the page gives them, and run: the recipe's two views
through the test client and its tasks through a Worker. A page that drifts
from the code fails here.

The second half holds behaviours the pages state and no other test ran:
what a schedule enqueues, what a result's task carries, what a signal
receiver's change does, how the test backends differ, what a 1.10.0 process
and an unmigrated table do, what each database returns changed, and how
many INSERTs a bulk enqueue sends.
"""

import ast
import importlib
import json
import logging
import math
import os
import pickle
import re
import subprocess
import sys
import threading
import types
from datetime import timedelta
from io import StringIO
from pathlib import Path
from types import SimpleNamespace

import django
import pytest
from django.conf import settings
from django.core.exceptions import ImproperlyConfigured
from django.core.management import call_command
from django.db import DatabaseError, connections, router
from django.db.migrations.exceptions import InconsistentMigrationHistory
from django.db.migrations.recorder import MigrationRecorder
from django.test import override_settings
from django.test.utils import CaptureQueriesContext
from django.urls import path
from django.utils import timezone

import django_ox
from django_ox import OxTaskResult
from django_ox.backend import INSERT_CHUNK_SIZE
from django_ox.bulk import enqueue_many
from django_ox.compat import (
    DUMMY_BACKEND_PATH,
    HAS_CORE_TASKS,
    IMMEDIATE_BACKEND_PATH,
    InvalidTask,
    default_task_backend,
    task,
    task_backends,
    task_finished,
    task_started,
)
from django_ox.models import OxSchedule, OxScheduleTick, OxTask
from django_ox.registry import ScheduleKind, register
from django_ox.stored import create_schedule
from django_ox.worker import Worker

from . import metadata_docs_tasks as dt
from . import metadata_fleet_tasks as fleet
from ._historical import VERSION
from .doc_pages import blocks, prose, section
from .policy_tasks import DECORATOR_TAKES_POLICY
from .tasks import STATE
from .test_metadata_mixed_fleet import (
    CURRENT,
    released_django_ox,  # noqa: F401
    run_fleet_process,
)
from .test_schedules import backdate_anchor, frozen_now  # noqa: F401

REPO = Path(__file__).resolve().parent.parent

OX = {
    "BACKEND": "django_ox.backend.OxBackend",
    "QUEUES": ["default", "emails", "isolated-recipe"],
    "OPTIONS": {"MAX_ATTEMPTS": 3},
}

#: The two imports the pages tell a Django 5.2 reader to change.
BACKPORT_IMPORTS = (
    ("from django.tasks import task", "from django_tasks import task"),
    ("from django.tasks.exceptions import", "from django_tasks.exceptions import"),
)


def new_worker(**kwargs):
    return Worker(backoff_initial=0, poll_interval=0.05, **kwargs)


def alias():
    return router.db_for_write(OxTask)


def row(pk):
    return OxTask.objects.get(pk=pk)


def stored(pk):
    return OxTask.objects.values_list("metadata", flat=True).get(pk=pk)


def events(caplog, name):
    return [r for r in caplog.records if getattr(r, "event", None) == name]


def metadata_updates(captured):
    """The captured UPDATEs that set the metadata column and nothing else."""
    found = []
    for query in captured.captured_queries:
        sql = query["sql"]
        upper = sql.upper()
        if not upper.lstrip().startswith("UPDATE"):
            continue
        assigned = sql[upper.index(" SET ") + 5 : upper.index(" WHERE ")]
        if re.findall(r'["`](\w+)["`]\s*=', assigned) == ["metadata"]:
            found.append(sql)
    return found


# -- reading the pages --------------------------------------------------------


def for_this_django(code):
    """The page's code with the imports it tells a Django 5.2 reader to use."""
    if HAS_CORE_TASKS:
        return code
    for core, backport in BACKPORT_IMPORTS:
        code = code.replace(core, backport)
    return code


@pytest.fixture
def page_package(tmp_path, monkeypatch):
    """
    Write code cut from a page into an importable package and import it.
    The modules leave sys.modules again when the test ends, so each test
    imports the page as it stands.
    """
    written = []

    def write(package, **modules):
        folder = tmp_path / package
        folder.mkdir(exist_ok=True)
        (folder / "__init__.py").write_text("")
        for name, code in modules.items():
            (folder / f"{name}.py").write_text(code)
        if not written:
            monkeypatch.syspath_prepend(str(tmp_path))
        written.append(package)
        importlib.invalidate_caches()
        return SimpleNamespace(
            **{name: importlib.import_module(f"{package}.{name}") for name in modules}
        )

    yield write
    for name in list(sys.modules):
        if name.split(".")[0] in written:
            del sys.modules[name]


# -- the progress recipe in docs/patterns.md ----------------------------------

RECIPE = "## Show progress for a long task"


@pytest.fixture
def recipe(page_package, settings):
    """
    The recipe as the page prints it: myapp/tasks.py, myapp/views.py, the
    two views routed where the page routes them, and the page's script.
    """
    text = section("patterns.md", RECIPE)
    tasks_block, views_block = blocks(text, "python")
    assert tasks_block.startswith("# myapp/tasks.py\n")
    assert views_block.startswith("# myapp/views.py\n")
    (script,) = blocks(text, "javascript")
    myapp = page_package(
        "myapp", tasks=for_this_django(tasks_block), views=for_this_django(views_block)
    )
    urlconf = types.ModuleType("recipe_urls")
    urlconf.urlpatterns = [
        path("imports/start/", myapp.views.start_import),
        path("imports/progress/", myapp.views.import_progress),
    ]
    settings.ROOT_URLCONF = urlconf
    return SimpleNamespace(
        tasks=myapp.tasks, views=myapp.views, script=script, text=text
    )


class Clock:
    """A stand-in for the recipe module's `time`: a clock the test moves."""

    def __init__(self):
        self.now = 0.0

    def monotonic(self):
        return self.now


def progress(client):
    return client.get("/imports/progress/")


@pytest.mark.django_db(transaction=True)
def test_the_recipe_on_the_page_reports_progress_through_its_two_views(
    recipe, client, monkeypatch
):
    assert progress(client).status_code == 404
    assert client.get("/imports/start/").status_code == 405

    started = client.post("/imports/start/", {"row_id": ["11", "12", "13"]})
    assert (started.status_code, started.json()) == (202, {"queued": True})
    queued = row(client.session["import_task_id"])
    assert (queued.task_path, queued.args) == (
        "myapp.tasks.import_rows",
        [[11, 12, 13]],
    )
    assert progress(client).json() == {
        "status": "READY",
        "is_finished": False,
        "metadata": {},
    }

    # A second passes for every row, so each row's count is saved, and the
    # view is asked from inside the task, while the attempt runs.
    clock = Clock()
    polled = []

    def handle_row(row_id):
        polled.append(progress(client).json())
        clock.now += 1

    monkeypatch.setattr(recipe.tasks, "time", clock)
    monkeypatch.setattr(recipe.tasks, "handle_row", handle_row)
    assert new_worker().run_once() is True

    assert polled == [
        {"status": "RUNNING", "is_finished": False, "metadata": {"total": 3, "done": n}}
        for n in (0, 1, 2)
    ]
    assert progress(client).json() == {
        "status": "SUCCESSFUL",
        "is_finished": True,
        "metadata": {"total": 3, "done": 3},
    }


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize(
    ("seconds_per_row", "stored_as_each_row_starts", "saves"),
    [
        # Half a second a row: a save is due at every second row.
        (0.5, [0, 0, 2, 2, 4], 4),
        # No time passes: the one save before the first row, and no other.
        (0, [0, 0, 0, 0, 0], 2),
    ],
    ids=["a_save_is_due_every_second_row", "no_save_is_due"],
)
def test_the_recipe_saves_before_the_first_row_then_at_most_once_a_second(
    recipe, monkeypatch, seconds_per_row, stored_as_each_row_starts, saves
):
    result = recipe.tasks.import_rows.enqueue([1, 2, 3, 4, 5])
    clock = Clock()
    stored_at_start = []

    def handle_row(row_id):
        stored_at_start.append(stored(result.id))
        clock.now += seconds_per_row

    monkeypatch.setattr(recipe.tasks, "time", clock)
    monkeypatch.setattr(recipe.tasks, "handle_row", handle_row)
    worker = new_worker()
    db_task = worker.claim_one()
    with CaptureQueriesContext(connections[worker._db_alias]) as captured:
        worker.execute(db_task)

    assert stored_at_start == [
        {"total": 5, "done": done} for done in stored_as_each_row_starts
    ]
    # The recipe makes no last save: the worker stores the dict when the
    # attempt ends, and that is the last of these statements.
    assert len(metadata_updates(captured)) == saves
    assert (row(result.id).status, stored(result.id)) == (
        "SUCCESSFUL",
        {"total": 5, "done": 5},
    )


@pytest.mark.django_db(transaction=True)
def test_the_recipes_resume_task_carries_on_and_its_reset_task_starts_over(
    recipe, monkeypatch
):
    handled, failed_once = [], []

    def handle_row(row_id):
        if row_id == 4 and not failed_once:
            failed_once.append(row_id)
            raise RuntimeError("row 4 failed")
        handled.append(row_id)

    monkeypatch.setattr(recipe.tasks, "handle_row", handle_row)
    worker = new_worker()

    resumed = recipe.tasks.import_rows.enqueue([1, 2, 3, 4, 5, 6, 7])
    assert worker.run_once() is True
    # The worker stored the dict though the task raised, and status says
    # the task has not finished.
    assert (row(resumed.id).status, stored(resumed.id)) == (
        "READY",
        {"total": 7, "done": 3},
    )
    assert handled == [1, 2, 3]
    assert worker.run_once() is True
    assert handled == [1, 2, 3, 4, 5, 6, 7]
    assert (row(resumed.id).status, stored(resumed.id)) == (
        "SUCCESSFUL",
        {"total": 7, "done": 7},
    )

    handled.clear()
    failed_once.clear()
    reset = recipe.tasks.rebuild_rows.enqueue([1, 2, 3, 4, 5])
    assert worker.run_once() is True
    assert (row(reset.id).status, stored(reset.id)) == (
        "READY",
        {"total": 5, "done": 3},
    )
    as_the_retry_starts = []

    def watch_the_first_row(row_id):
        if not as_the_retry_starts:
            as_the_retry_starts.append(stored(reset.id))
        handled.append(row_id)

    monkeypatch.setattr(recipe.tasks, "handle_row", watch_the_first_row)
    handled.clear()
    assert worker.run_once() is True
    # The bar dropped to zero, and every row ran again.
    assert as_the_retry_starts == [{"total": 5, "done": 0}]
    assert handled == [1, 2, 3, 4, 5]
    assert stored(reset.id) == {"total": 5, "done": 5}


@pytest.mark.django_db(transaction=True)
def test_the_recipes_view_answers_404_once_ox_prune_has_deleted_the_row(recipe, client):
    client.post("/imports/start/", {"row_id": ["1"]})
    task_id = client.session["import_task_id"]
    assert new_worker().run_once() is True
    assert progress(client).json()["status"] == "SUCCESSFUL"

    OxTask.objects.filter(pk=task_id).update(
        finished_at=timezone.now() - timedelta(days=30)
    )
    call_command("ox_prune", "--older-than", "7d", stdout=StringIO())
    assert not OxTask.objects.filter(pk=task_id).exists()
    assert progress(client).status_code == 404


def test_the_recipes_script_writes_text_and_stops_on_an_error_answer(recipe):
    script = recipe.script
    # Written as text, never parsed as HTML.
    assert "line.textContent =" in script
    assert "innerHTML" not in script
    # The path the page routes the view at, and nothing read from a 404.
    assert 'fetch("/imports/progress/")' in script
    assert script.index("if (!response.ok) return;") < script.index("response.json()")
    # Polling goes on only while the task has not finished.
    assert "if (!is_finished) setTimeout(poll, 1500);" in script


def test_the_recipe_names_the_imports_django_5_2_needs(recipe):
    tasks_block, _views = blocks(recipe.text, "python")
    assert (
        "from django.tasks import task  # On Django 5.2: from django_tasks import task"
        in tasks_block
    )
    assert (
        "On Django 5.2, import `TaskResultDoesNotExist` from "
        "`django_tasks.exceptions`." in prose(recipe.text)
    )
    # And those two are the only changes this file makes to the page's code.
    for core, _backport in BACKPORT_IMPORTS:
        assert core in recipe.text


# -- the examples in docs/configuration.md -------------------------------------


@pytest.mark.django_db(transaction=True)
def test_the_first_example_on_the_configuration_page_reads_as_its_comment_says(
    page_package,
):
    intro = section("configuration.md", "## Task metadata")
    intro = intro[: intro.index("### Where metadata is set and read")]
    task_block, caller_block = blocks(intro, "python")
    enqueue_line, _refresh, commented = [
        line for line in caller_block.splitlines() if line.strip()
    ]
    reading, _, comment = commented.partition("  # ")
    assert reading == "result.metadata"
    expected = ast.literal_eval(comment)

    # import_row is the reader's own function. This one reads the row as a
    # poller would, at two rows that tell a save every hundred rows from any
    # other spacing.
    stub = (
        "def import_row(row_id):\n"
        "    if row_id in (160, 230):\n"
        "        SEEN[row_id] = OxTask.objects.get().metadata\n\n\n"
    )
    example = page_package(
        "configuration_example",
        tasks="from django_ox.models import OxTask\n\nSEEN = {}\n\n\n"
        + stub
        + for_this_django(task_block),
    ).tasks
    scope = {"import_rows": example.import_rows, "row_ids": list(range(1, 251))}
    exec(enqueue_line, scope)  # noqa: S102 - the page's own line
    result = scope["result"]
    assert result.metadata == {"source": "upload"}

    assert new_worker().run_once() is True
    assert example.SEEN[160] == {"source": "upload", "total": 250, "done": 100}
    assert example.SEEN[230] == expected
    assert expected == {"source": "upload", "total": 250, "done": 200}
    result.refresh()
    assert result.metadata == {"source": "upload", "total": 250, "done": 250}


@pytest.mark.django_db(transaction=True)
def test_the_typed_snippet_on_the_configuration_page_runs_on_this_django(
    page_package,
):
    typing = section("configuration.md", "### Django versions and typing")
    (snippet,) = blocks(typing, "python")
    # One file for every supported Django: the page says so, and nothing
    # here is swapped.
    assert "from django_ox import OxTaskContext, task\n" in snippet
    assert "type: ignore" not in snippet
    assert "cast(" not in snippet

    typed = page_package("typed_snippet", tasks=snippet).tasks
    assert django_ox.task is task
    assert isinstance(typed.result, OxTaskResult)
    assert typed.progress == {"source": "upload"}
    assert new_worker().run_once() is True
    assert stored(typed.result.id) == {"source": "upload", "total": 3}


# -- 1: what a schedule enqueues ------------------------------------------------

needs_the_decorator_keyword = pytest.mark.skipif(
    not DECORATOR_TAKES_POLICY,
    reason="Django 6.0's task() forwards no keyword, so no default can be declared",
)


@needs_the_decorator_keyword
@pytest.mark.django_db
def test_a_decorator_default_reaches_the_row_a_settings_schedule_enqueues(
    settings,
    frozen_now,  # noqa: F811
):
    settings.TASKS = {
        "default": {
            **OX,
            "OPTIONS": {
                "SCHEDULES": {
                    "nightly": {
                        "task": "tests.metadata_docs_tasks.declared_default",
                        "cron": "* * * * *",
                    }
                }
            },
        }
    }
    worker = new_worker()
    assert worker.dispatch_schedules() == 0
    backdate_anchor("nightly", 1)
    assert worker.dispatch_schedules() == 1
    assert OxTask.objects.get().metadata == {"source": "nightly"}


@needs_the_decorator_keyword
@pytest.mark.django_db
def test_a_decorator_default_reaches_the_row_a_stored_schedule_enqueues(
    settings,
    monkeypatch,
    frozen_now,  # noqa: F811
):
    monkeypatch.setattr("django_ox.registry._registry", {})
    monkeypatch.setattr("django_ox.registry._discovered", True)
    register(ScheduleKind(key="nightly", task=dt.declared_default))
    settings.TASKS = {
        "default": {
            **OX,
            "OPTIONS": {"SCHEDULE_SOURCE": "django_ox.stored.DatabaseScheduleSource"},
        }
    }
    create_schedule(
        name="nightly",
        task_key="nightly",
        trigger="cron",
        cron="* * * * *",
        start_time=timezone.now() - timedelta(minutes=5),
    )
    assert new_worker().dispatch_schedules() == 1
    assert OxTask.objects.get().metadata == {"source": "nightly"}
    assert OxScheduleTick.objects.filter(task__isnull=False).count() == 1


# -- 2: a schedule cannot set metadata -------------------------------------------


@pytest.mark.django_db
def test_a_metadata_key_in_a_schedule_entry_is_e002_and_stops_the_worker(settings):
    settings.TASKS = {
        "default": {
            **OX,
            "OPTIONS": {
                "SCHEDULES": {
                    "nightly": {
                        "task": "tests.metadata_docs_tasks.plain",
                        "cron": "0 3 * * *",
                        "metadata": {"source": "nightly"},
                    }
                }
            },
        }
    }
    (error,) = task_backends["default"].check()
    assert error.id == "django_ox.E002"
    assert error.msg == "Schedule 'nightly' has unknown key(s): metadata."
    with pytest.raises(ImproperlyConfigured, match="unknown key"):
        new_worker()


@pytest.mark.django_db
def test_a_stored_schedule_has_no_metadata_field():
    assert "metadata" not in {f.name for f in OxSchedule._meta.get_fields()}
    with pytest.raises(TypeError, match="does not take metadata"):
        create_schedule(
            name="nightly",
            task_key="nightly",
            trigger="cron",
            cron="0 3 * * *",
            metadata={"source": "nightly"},
        )
    assert not OxSchedule.objects.exists()


# -- 3: result.task.metadata is not the row's metadata ---------------------------


@pytest.mark.django_db(transaction=True)
def test_result_task_metadata_is_what_the_task_was_enqueued_or_declared_with():
    enqueued = dt.reads_then_touches.using(metadata={"total": 3}).enqueue()
    # The result enqueue() returns carries the task that was enqueued.
    assert enqueued.task.metadata == {"total": 3}
    assert new_worker().run_once() is True

    read = default_task_backend.get_result(enqueued.id)
    assert read.metadata == {"total": 3, "touched": True}
    # A result read back is built from the declaration, and no save
    # changed either task.
    assert read.task.metadata == {}
    enqueued.refresh()
    assert enqueued.metadata == {"total": 3, "touched": True}
    assert enqueued.task.metadata == {"total": 3}


@needs_the_decorator_keyword
@pytest.mark.django_db
def test_a_declared_default_stays_on_result_task_when_using_replaced_it():
    replaced = dt.declared_default.using(metadata={"other": 1}).enqueue()
    read = default_task_backend.get_result(replaced.id)
    assert read.metadata == {"other": 1}
    assert read.task.metadata == {"source": "nightly"}


# -- 4: a task_started receiver's change ------------------------------------------


@pytest.mark.django_db(transaction=True)
def test_a_task_started_receivers_change_is_stored_for_a_context_task_only():
    def receiver(sender, task_result, **kwargs):
        task_result.metadata["from_receiver"] = 1

    finished = {}

    def on_finished(sender, task_result, **kwargs):
        finished[task_result.id] = dict(task_result.metadata)

    with_context = dt.reads_then_touches.enqueue()
    without = dt.plain.enqueue()
    task_started.connect(receiver)
    task_finished.connect(on_finished)
    try:
        worker = new_worker()
        assert worker.run_once() is True
        assert worker.run_once() is True
    finally:
        task_started.disconnect(receiver)
        task_finished.disconnect(on_finished)

    # The context reads the result the receiver was handed, so the task
    # found the receiver's key and the worker stored it.
    assert row(with_context.id).return_value == {"from_receiver": 1}
    assert stored(with_context.id) == {"from_receiver": 1, "touched": True}
    # A task without context has nothing that saves, so its row is as
    # enqueued.
    assert (row(without.id).status, stored(without.id)) == ("SUCCESSFUL", None)
    # task_finished receivers see what the attempt stored.
    assert finished == {
        with_context.id: {"from_receiver": 1, "touched": True},
        without.id: {},
    }


# -- 5: how the test backends differ ----------------------------------------------

TEST_BACKENDS = {
    "immediate": "django_ox.testing.ImmediateBackend",
    "dummy": "django_ox.testing.DummyBackend",
}


@pytest.mark.django_db
def test_the_immediate_backend_accepts_a_save_inside_the_tasks_own_transaction():
    setting = {"default": {"BACKEND": TEST_BACKENDS["immediate"]}}
    with override_settings(TASKS=setting):
        result = dt.saves_inside_its_own_transaction.enqueue()
    assert result.status == "SUCCESSFUL"
    assert result.return_value == {"unchanged": "returned", "changed": "returned"}
    assert result.metadata == {"step": 2}


@pytest.mark.django_db(transaction=True)
def test_a_worker_refuses_a_changed_save_inside_the_tasks_own_transaction():
    result = dt.saves_inside_its_own_transaction.enqueue()
    assert new_worker().run_once() is True
    # A save with nothing new to store returns before the check; one with a
    # change is refused. The worker's own save at the end still runs.
    assert row(result.id).return_value == {
        "unchanged": "returned",
        "changed": "RuntimeError",
    }
    assert stored(result.id) == {"step": 2}


@pytest.mark.parametrize("backend", sorted(TEST_BACKENDS))
def test_neither_test_backend_reports_e012_and_both_refuse_the_limit_at_enqueue(
    backend,
):
    setting = {
        "default": {
            "BACKEND": TEST_BACKENDS[backend],
            "OPTIONS": {"METADATA_MAX_BYTES": 0},
        }
    }
    with override_settings(TASKS=setting):
        assert task_backends["default"].check() == []
        with pytest.raises(ImproperlyConfigured, match="METADATA_MAX_BYTES"):
            dt.plain.enqueue()


@pytest.mark.parametrize("stock", [IMMEDIATE_BACKEND_PATH, DUMMY_BACKEND_PATH])
def test_the_frameworks_own_test_backends_have_no_metadata(stock):
    with override_settings(TASKS={"default": OX, "stock": {"BACKEND": stock}}):
        # Declared there, as a project's tasks are on a fresh import.
        declared = task(backend="stock", takes_context=True)(dt.stock_reads)
        with pytest.raises(TypeError, match="unexpected keyword argument 'metadata'"):
            declared.using(metadata={"source": "upload"})
        if stock == IMMEDIATE_BACKEND_PATH:
            result = declared.enqueue()
            assert result.status == "FAILED"
            assert result.errors[0].exception_class_path == "builtins.AttributeError"
            assert not hasattr(result, "metadata")
        # A task that carries metadata can't move there, and one that
        # carries none moves and stays without.
        carrying = dt.plain.using(metadata={"source": "upload"})
        with pytest.raises(InvalidTask, match="Backend does not support metadata"):
            carrying.using(backend="stock")
        assert dt.plain.using(backend="stock").metadata == {}
    # A task built under django-ox, with settings switched afterwards.
    with override_settings(TASKS={"default": {"BACKEND": stock}}):
        with pytest.raises(InvalidTask, match="Backend does not support metadata"):
            dt.reads_then_touches.using(metadata={"source": "upload"})
        if stock == IMMEDIATE_BACKEND_PATH:
            result = dt.reads_then_touches.enqueue()
            assert result.status == "FAILED"
            assert result.errors[0].exception_class_path == "builtins.AttributeError"


# -- 6: a 1.10.0 worker and a task that reads context.metadata ---------------------


@pytest.mark.django_db(transaction=True)
def test_a_1_10_0_worker_fails_a_task_that_reads_context_metadata_until_its_attempts_are_spent(  # noqa: E501
    released_django_ox,  # noqa: F811
    tmp_path,
):
    kept = {"total": 3}
    result = fleet.save_metadata.using(metadata=kept).enqueue()
    for attempt, status in ((1, "READY"), (2, "READY"), (3, "FAILED")):
        # The worker's own backoff would keep the row from being due.
        OxTask.objects.filter(pk=result.id).update(run_after=None)
        worker = run_fleet_process(
            f"ox_worker-1.10.0-attempt-{attempt}",
            released_django_ox,
            "ox_worker",
            "--batch",
            "--interval",
            "0.05",
            log_dir=tmp_path,
        )
        assert worker.code == 0, worker.describe()
        assert worker.reported("process")["version"] == VERSION
        seen = row(result.id)
        assert (seen.status, seen.attempts, seen.max_attempts) == (status, attempt, 3)
        last = seen.errors[-1]
        assert last["exception_class_path"] == "builtins.AttributeError"
        assert (
            last["traceback"]
            .strip()
            .endswith(
                "AttributeError: 'TaskContext' object has no attribute 'metadata'"
            )
        )
        # Its writes never name the column.
        assert stored(result.id) == kept

    # The same row on the current code, for contrast: one attempt, done.
    again = fleet.save_metadata.using(metadata=kept).enqueue()
    worker = run_fleet_process(
        "ox_worker-current", CURRENT, "ox_worker", "--batch", log_dir=tmp_path
    )
    assert worker.code == 0, worker.describe()
    assert row(again.id).status == "SUCCESSFUL"


def in_a_process_on(source, code, tmp_path, name):
    """
    Run `code` after django.setup(), in a process of its own on this test's
    database, with `source` first on the path: the way the fleet tests start
    a process, for code that needs no ox_worker.
    """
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
        PYTHONPATH=os.pathsep.join([str(source), str(REPO)]),
    )
    script = tmp_path / f"{name}.py"
    script.write_text("import django\n\ndjango.setup()\n" + code)
    return subprocess.run(  # noqa: S603
        [sys.executable, str(script)],
        env=env,
        cwd=REPO,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )


PICKLES = pytest.mark.skipif(
    not (HAS_CORE_TASKS and django.VERSION >= (6, 1)),
    reason="the framework pickles a Task from Django 6.1 on",
)

UNPICKLE = """
import pickle, sys
import django_ox
assert django_ox.__version__ == "1.10.0" and not hasattr(django_ox, "OxTaskResult")
for name in ("task", "result"):
    try:
        with open(sys.argv[1] + "/" + name + ".pickle", "rb") as handle:
            loaded = pickle.load(handle)
        print(name, "loaded", type(loaded).__name__)
    except Exception as exc:
        print(name, type(exc).__name__, exc)
"""


@PICKLES
@pytest.mark.django_db(transaction=True)
def test_a_1_10_0_process_cannot_unpickle_what_this_release_pickled(
    released_django_ox,  # noqa: F811
    tmp_path,
):
    result = fleet.plain_succeeds.enqueue()
    (tmp_path / "task.pickle").write_bytes(pickle.dumps(fleet.plain_succeeds))
    (tmp_path / "result.pickle").write_bytes(pickle.dumps(result))

    source, _version, _column = released_django_ox
    done = in_a_process_on(
        source, UNPICKLE.replace("sys.argv[1]", repr(str(tmp_path))), tmp_path, "load"
    )
    assert done.returncode == 0, done.stderr
    task_line, result_line = done.stdout.strip().splitlines()
    assert task_line == (
        "task TypeError PolicyTask.__init__() got an unexpected keyword "
        "argument 'metadata'"
    )
    assert result_line == (
        "result ModuleNotFoundError No module named 'django_ox.metadata'"
    )


PICKLE_ON_1_10_0 = """
import pickle, sys
import django_ox
assert django_ox.__version__ == "1.10.0" and not hasattr(django_ox, "OxTaskResult")
from tests import metadata_fleet_tasks as fleet
result = fleet.plain_succeeds.enqueue()
with open(sys.argv[1] + "/old-task.pickle", "wb") as handle:
    pickle.dump(fleet.plain_succeeds, handle)
with open(sys.argv[1] + "/old-result.pickle", "wb") as handle:
    pickle.dump(result, handle)
print(result.id)
"""


@PICKLES
@pytest.mark.django_db(transaction=True)
def test_this_release_unpickles_what_1_10_0_pickled(
    released_django_ox,  # noqa: F811
    tmp_path,
):
    source, _version, _column = released_django_ox
    done = in_a_process_on(
        source,
        PICKLE_ON_1_10_0.replace("sys.argv[1]", repr(str(tmp_path))),
        tmp_path,
        "dump",
    )
    assert done.returncode == 0, done.stderr
    with (tmp_path / "old-task.pickle").open("rb") as handle:
        old_task = pickle.load(handle)  # noqa: S301 - written by this test
    with (tmp_path / "old-result.pickle").open("rb") as handle:
        old_result = pickle.load(handle)  # noqa: S301 - written by this test
    assert old_task == fleet.plain_succeeds
    assert old_task.metadata == {}
    assert old_result.id == done.stdout.strip()
    assert default_task_backend.get_result(old_result.id).metadata == {}


# -- 7: this release against a table that has not been migrated --------------------


@pytest.mark.django_db(transaction=True)
def test_before_migrate_the_database_refuses_this_releases_enqueues_and_reads(caplog):
    caplog.set_level(logging.ERROR, logger="django_ox")
    plain = dt.plain.using(metadata={"trace": "t"}).enqueue()
    touching = dt.reads_then_touches.enqueue()
    conn = connections[alias()]
    try:
        call_command("migrate", "django_ox", "0008_waiting", verbosity=0)
        for refused in (
            dt.plain.enqueue,
            lambda: default_task_backend.get_result(plain.id),
            plain.refresh,
        ):
            with pytest.raises(DatabaseError, match="metadata"):
                refused()
            conn.close()

        worker = new_worker()
        if conn.vendor == "postgresql":
            # Its claim names no column, so a worker still claims and runs
            # tasks there. It cannot store metadata.
            assert worker.run_once() is True
            assert worker.run_once() is True
            unsaved = events(caplog, "task_metadata_unsaved")
            assert [record.reason for record in unsaved] == ["write_failed"]
        else:
            with pytest.raises(DatabaseError, match="metadata"):
                worker.run_once()
            conn.close()
    finally:
        call_command("migrate", "django_ox", verbosity=0)

    if conn.vendor == "postgresql":
        statuses = {
            r.status for r in OxTask.objects.filter(pk__in=[plain.id, touching.id])
        }
        assert statuses == {"SUCCESSFUL"}
    # Migrated, the same calls go through, and the column came back empty.
    assert default_task_backend.get_result(plain.id).metadata == {}
    assert dt.plain.enqueue().status == "READY"


INCONSISTENT = """
from django.core.management import call_command
import django_ox
assert django_ox.__version__ == "1.10.0" and not hasattr(django_ox, "OxTaskResult")
call_command("migrate", "django_ox", "0007", verbosity=0)
"""


@pytest.mark.django_db(transaction=True)
def test_the_way_back_to_0007_run_under_1_10_0_leaves_a_history_this_release_refuses(
    released_django_ox,  # noqa: F811
    tmp_path,
):
    source, _version, _column = released_django_ox
    recorder = MigrationRecorder(connections[alias()])
    try:
        done = in_a_process_on(source, INCONSISTENT, tmp_path, "back")
        assert done.returncode == 0, done.stderr
        recorded = {
            name
            for app, name in recorder.applied_migrations()
            if app == "django_ox" and name >= "0007"
        }
        # 1.10.0 knows nothing of 0009, so it unapplied 0008 alone.
        assert recorded == {"0007_oxschedule", "0009_metadata"}
        with pytest.raises(
            InconsistentMigrationHistory,
            match="0009_metadata is applied before its dependency",
        ):
            call_command("migrate", "django_ox", verbosity=0)
    finally:
        # 0008 changes no table, so its record is all 1.10.0 took away.
        if ("django_ox", "0008_waiting") not in recorder.applied_migrations():
            recorder.record_applied("django_ox", "0008_waiting")
    call_command("migrate", "django_ox", verbosity=0)
    assert dt.plain.using(metadata={"a": 1}).enqueue().metadata == {"a": 1}


# -- what the pages add about saves ------------------------------------------------


@pytest.mark.django_db(transaction=True)
def test_a_save_from_a_thread_that_outlives_the_attempt_raises():
    STATE["release"], STATE["late_done"] = threading.Event(), threading.Event()
    result = dt.leaves_a_thread_behind.enqueue()
    assert new_worker().run_once() is True
    assert row(result.id).status == "SUCCESSFUL"
    STATE["release"].set()
    assert STATE["late_done"].wait(30)
    assert STATE["late_save"].startswith(
        "RuntimeError: save_metadata() was called after the attempt"
    )
    assert stored(result.id) is None


@pytest.mark.django_db(transaction=True)
def test_a_key_that_starts_with_an_underscore_is_stored_and_returned_like_any_other():
    enqueued = dt.keeps_underscore_keys.using(
        metadata={"_ox_note": 1, "_private": "p"}
    ).enqueue()
    assert enqueued.metadata == {"_ox_note": 1, "_private": "p"}
    assert new_worker().run_once() is True
    assert row(enqueued.id).return_value == {"_ox_note": 1, "_private": "p"}
    assert default_task_backend.get_result(enqueued.id).metadata == {
        "_ox_note": 1,
        "_private": "p",
        "_mine": "set by the task",
    }


@pytest.mark.django_db
def test_a_limit_below_six_bytes_admits_only_empty_metadata():
    for limit in (1, 5):
        setting = {"default": {**OX, "OPTIONS": {"METADATA_MAX_BYTES": limit}}}
        with override_settings(TASKS=setting):
            assert task_backends["default"].check() == []
            assert dt.plain.enqueue().metadata == {}
            assert dt.plain.using(metadata={}).enqueue().metadata == {}
            with pytest.raises(InvalidTask, match=f"the {limit}-byte limit"):
                dt.plain.using(metadata={"": 0})
    with override_settings(
        TASKS={"default": {**OX, "OPTIONS": {"METADATA_MAX_BYTES": 6}}}
    ):
        assert dt.plain.using(metadata={"": 0}).enqueue().metadata == {"": 0}


# -- what each database returns changed ---------------------------------------------


@pytest.mark.django_db
def test_what_the_rules_accept_and_a_database_returns_in_another_form():
    vendor = connections[alias()].vendor
    given = {
        "big": 1e16,
        "low": -1e16,
        "under": 1e15,
        "negative_zero": -0.0,
        "b": 1,
        "a": 2,
    }
    read = default_task_backend.get_result(dt.plain.using(metadata=given).enqueue().id)
    floats = [read.metadata[key] for key in ("big", "low", "under")]
    zero = read.metadata["negative_zero"]
    if vendor == "postgresql":
        # A float of magnitude 1e16 or more comes back an integer, and -0.0
        # as 0.0. A smaller float stays one.
        assert [(type(f), f) for f in floats] == [
            (int, 10**16),
            (int, -(10**16)),
            (float, 1e15),
        ]
        assert str(zero) == "0.0"
    else:
        assert [(type(f), f) for f in floats] == [
            (float, 1e16),
            (float, -1e16),
            (float, 1e15),
        ]
        assert str(zero) == "-0.0"
    keys = list(read.metadata)
    if vendor == "sqlite":
        assert keys == list(given)
    else:
        # PostgreSQL and MySQL return an object's keys in their own order.
        assert keys != list(given)
        assert sorted(keys) == sorted(given)


@pytest.mark.django_db
def test_the_edges_of_the_integer_range_read_back_exact_and_one_past_is_refused():
    edges = {"low": -(2**63), "high": 2**64 - 1}
    read = default_task_backend.get_result(dt.plain.using(metadata=edges).enqueue().id)
    assert read.metadata == edges
    assert {type(value) for value in read.metadata.values()} == {int}
    for one_past in (-(2**63) - 1, 2**64):
        with pytest.raises(InvalidTask, match="Store it as a string"):
            dt.plain.using(metadata={"trace_id": one_past})


@pytest.mark.django_db
def test_sqlite_stores_non_ascii_text_escaped_and_the_limit_counts_it_compact():
    conn = connections[alias()]
    if conn.vendor != "sqlite":
        pytest.skip("PostgreSQL and MySQL store the text as it is")
    limit = default_task_backend.metadata_max_bytes
    value = {
        "a": "é" * ((limit - len(json.dumps({"a": ""}, separators=(",", ":")))) // 2)
    }
    result = dt.plain.using(metadata=value).enqueue()
    with conn.cursor() as cursor:
        cursor.execute(
            'SELECT length(CAST("metadata" AS BLOB)) FROM django_ox_oxtask '
            "WHERE id = %s",
            [result.id.replace("-", "")],
        )
        (in_the_row,) = cursor.fetchone()
    # At the limit as the rules count it, and about three times that in the row.
    assert (
        limit - 2
        <= len(json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode())
        <= limit
    )
    assert 2.9 * limit < in_the_row <= 3 * limit + 16


# -- the INSERTs the patterns page counts -------------------------------------------


@pytest.mark.django_db
def test_enqueue_many_sends_the_inserts_the_patterns_page_counts():
    said = prose(section("patterns.md", "## Enqueuing many tasks at once"))
    assert "The rows go in at most 1,000 per `INSERT`, inside one transaction" in said
    on_5_2_with_sqlite = (
        "On Django 5.2 with SQLite, Django limits a statement to 999 bound "
        "variables. An `INSERT` then carries 41 rows, and 1,000 rows take 25 "
        "statements."
    )
    assert on_5_2_with_sqlite in said
    assert INSERT_CHUNK_SIZE == 1000

    conn = connections[alias()]
    calls = [((), {})] * 1000
    with CaptureQueriesContext(conn) as captured:
        assert len(enqueue_many(dt.plain, calls)) == 1000
    inserts = [
        query
        for query in captured.captured_queries
        if query["sql"].lstrip().upper().startswith("INSERT")
    ]
    # A row binds one variable per column, so the count moves with the
    # table and with the limit Django reports for the database.
    rows_per_insert = min(
        INSERT_CHUNK_SIZE,
        conn.ops.bulk_batch_size(list(OxTask._meta.concrete_fields), calls),
    )
    assert len(inserts) == math.ceil(1000 / rows_per_insert)
    if conn.vendor == "sqlite" and django.VERSION < (6, 0):
        counted = (conn.features.max_query_params, rows_per_insert, len(inserts))
        assert counted == (999, 41, 25)
    elif conn.vendor != "sqlite":
        assert len(inserts) == 1


# -- the messages the configuration page prints -------------------------------------


def test_the_messages_on_the_configuration_page_are_the_ones_raised():
    values = section("configuration.md", "### Values and the size limit")
    printed = [block.strip() for block in blocks(values, "text")]
    raised = []
    for value in (
        ["a list"],
        {"a": {1: "b"}},
        {"a": "x" * 70000},
        {"trace_id": 2**64},
    ):
        with pytest.raises(InvalidTask) as refused:
            dt.plain.using(metadata=value)
        raised.append(str(refused.value))
    assert printed == raised
