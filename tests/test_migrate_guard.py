"""
The early refusal of a way back past 0008_waiting (django_ox._migrate_guard),
when the migrations `migrate` runs are not django-ox's own files.

A project can point MIGRATION_MODULES at a copy of an app's migrations, and
a squash replaces several migrations with one. Each test here builds such a
package from django-ox's own migrations, puts it on the path under a name of
its own and points MIGRATION_MODULES at it, then runs the command an operator
types.

- A copy of 0008 without the refusal, as makemigrations writes one, refuses
  nothing. The early check adds no refusal of its own and does not stand in
  the way back's path.
- A squash that replaces 0008 carries the refusal, copied in as Django's
  squashmigrations asks. Unapplying it removes the metadata column first,
  because its operations run in reverse, and on MySQL that removal commits
  before the refusal is reached. The early check refuses it before anything
  is unapplied, as it refuses 0008.
"""

import inspect
import shutil
import sys
import uuid
from importlib import import_module
from pathlib import Path

import pytest
from django.core.management import call_command
from django.db import connections
from django.db.migrations.exceptions import IrreversibleError
from django.db.migrations.recorder import MigrationRecorder
from django.test.utils import CaptureQueriesContext

from django_ox import _waiting
from django_ox.models import OxTask

from . import metadata_tasks as mt

pytestmark = pytest.mark.django_db(transaction=True)

STORED = {"trace_id": "t-1", "total": 5}

#: 0008 as makemigrations writes it from the model: the AlterField alone, with
#: none of the hand-written refusal.
GENERATED_0008 = """\
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("django_ox", "0007_oxschedule"),
    ]

    operations = [
        migrations.AlterField(
            model_name="oxtask",
            name="status",
            field=models.CharField(
                choices=[
                    ("READY", "Ready"),
                    ("RUNNING", "Running"),
                    ("FAILED", "Failed"),
                    ("SUCCESSFUL", "Successful"),
                    ("LOST", "Lost"),
                    ("DISCARDED", "Discarded"),
                    ("WAITING", "Waiting"),
                ],
                default="READY",
                max_length=10,
            ),
        ),
    ]
"""

SQUASH = "0008_waiting_squashed_0009_metadata"


def squash_of_0008_and_0009():
    """
    `squashmigrations django_ox 0008_waiting 0009_metadata` as Django 6.1
    writes it, with the manual porting it asks for done: 0008's refusal
    copied into the file and its RunPython pointed at the copy.
    """
    refusal = inspect.getsource(
        import_module("django_ox.migrations.0008_waiting").refuse_while_waiting
    )
    return f"""\
from django.db import migrations, models
from django.db.backends.base.schema import BaseDatabaseSchemaEditor
from django.db.migrations.exceptions import IrreversibleError
from django.db.migrations.state import StateApps


{refusal}

class Migration(migrations.Migration):
    replaces = [("django_ox", "0008_waiting"), ("django_ox", "0009_metadata")]

    dependencies = [
        ("django_ox", "0007_oxschedule"),
    ]

    operations = [
        migrations.AlterField(
            model_name="oxtask",
            name="status",
            field=models.CharField(
                choices=[
                    ("READY", "Ready"),
                    ("RUNNING", "Running"),
                    ("FAILED", "Failed"),
                    ("SUCCESSFUL", "Successful"),
                    ("LOST", "Lost"),
                    ("DISCARDED", "Discarded"),
                    ("WAITING", "Waiting"),
                ],
                default="READY",
                max_length=10,
            ),
        ),
        migrations.RunPython(
            code=migrations.RunPython.noop,
            reverse_code=refuse_while_waiting,
        ),
        migrations.AddField(
            model_name="oxtask",
            name="metadata",
            field=models.JSONField(blank=True, null=True),
        ),
    ]
"""


@pytest.fixture
def project_migrations(tmp_path, settings, monkeypatch):
    """
    django-ox's migrations, copied into a package of this test's own that
    MIGRATION_MODULES names. The test edits the copy before it migrates.
    Afterwards the database is migrated forward through the copy and the
    squash's own row is taken out of the migration record: Django records a
    squash once every migration it replaces is applied, and the record is
    not cleared between tests.
    """
    name = f"project_ox_migrations_{uuid.uuid4().hex}"
    package = tmp_path / name
    source = Path(import_module("django_ox.migrations").__file__).parent
    shutil.copytree(source, package, ignore=shutil.ignore_patterns("__pycache__"))
    monkeypatch.syspath_prepend(str(tmp_path))
    settings.MIGRATION_MODULES = {"django_ox": name}
    try:
        yield package
    finally:
        call_command("migrate", "django_ox", verbosity=0)
        MigrationRecorder(connections["default"]).migration_qs.filter(
            app="django_ox", name=SQUASH
        ).delete()
        for module in [m for m in sys.modules if m.split(".")[0] == name]:
            del sys.modules[module]


def applied():
    recorder = MigrationRecorder(connections["default"])
    return {name for app, name in recorder.applied_migrations() if app == "django_ox"}


def task_columns():
    conn = connections["default"]
    with conn.cursor() as cursor:
        described = conn.introspection.get_table_description(
            cursor, OxTask._meta.db_table
        )
    return {column.name for column in described}


def stored(pk):
    return OxTask.objects.values_list("metadata", flat=True).get(pk=pk)


# -- a copy of 0008 without the refusal -----------------------------------------


@pytest.mark.parametrize("waiting", [False, True], ids=["none_waiting", "one_waiting"])
def test_a_copy_of_0008_without_the_refusal_is_not_refused_early(
    project_migrations, waiting
):
    (project_migrations / "0008_waiting.py").write_text(GENERATED_0008)
    if waiting:
        held = _waiting.enqueue(mt.plain_ok, [], {}, using="default")

    call_command("migrate", "django_ox", "0007_oxschedule", verbosity=0)

    # The way back ran as the copy wrote it: 0009, then the copy's 0008, which
    # asks nothing about waiting rows, so a waiting row stays where it is.
    assert not {"0008_waiting", "0009_metadata"} & applied()
    assert "metadata" not in task_columns()
    if waiting:
        status = OxTask.objects.values_list("status", flat=True).get(pk=held.id)
        assert status == OxTask.Status.WAITING


# -- a squash that replaces 0008 --------------------------------------------------


@pytest.mark.parametrize("target", ["0007_oxschedule", "zero"])
def test_a_squash_that_replaces_0008_is_refused_before_it_is_unapplied(
    project_migrations, target
):
    (project_migrations / f"{SQUASH}.py").write_text(squash_of_0008_and_0009())
    carried = mt.plain_ok.using(metadata=STORED).enqueue()
    _waiting.enqueue(mt.plain_ok, [], {}, using="default")

    with (
        CaptureQueriesContext(connections["default"]) as captured,
        pytest.raises(
            IrreversibleError, match=r"Cannot unapply django_ox\.0008_waiting\. 1 task"
        ),
    ):
        call_command("migrate", "django_ox", target, verbosity=0)

    # Refused before the plan started: no statement touched the column the
    # squash's way back removes first, the column is there with what the
    # rows hold in it, and the record is as it was.
    sent = [query["sql"] for query in captured.captured_queries]
    assert not [sql for sql in sent if mt.names_metadata(sql)], sent
    assert "metadata" in task_columns()
    assert stored(carried.id) == STORED
    assert {"0008_waiting", "0009_metadata"} <= applied()
