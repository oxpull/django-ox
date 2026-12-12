"""
The early refusal of a way back past 0008_waiting (django_ox._migrate_guard)
on a database that has no task table.

`migrate --fake` is how an operator clears the migration record once the
tables it describes are gone. A database without the task table has no task
that could be WAITING, so the refusal has nothing to ask there, and the
faked way back runs as it did in 1.10.0. Where the table is there, the
refusal is asked as before: tests/test_metadata_loading_and_way_back.py
pins that a faked way back is refused while a task is WAITING.
"""

import pytest
from django.apps import apps
from django.core.management import call_command
from django.db import connections
from django.db.migrations.recorder import MigrationRecorder
from django.test.utils import CaptureQueriesContext

from django_ox.models import OxTask

pytestmark = pytest.mark.django_db(transaction=True)

ALIAS = "default"


def django_ox_tables():
    """The tables django_ox's models name that the database has."""
    conn = connections[ALIAS]
    with conn.cursor() as cursor:
        present = set(conn.introspection.table_names(cursor))
    return {
        model._meta.db_table
        for model in apps.get_app_config("django_ox").get_models()
        if model._meta.db_table in present
    }


def recorded():
    """The django_ox migrations the database's record says are applied."""
    recorder = MigrationRecorder(connections[ALIAS])
    return {name for app, name in recorder.applied_migrations() if app == "django_ox"}


def drop_every_django_ox_table():
    """
    Drop the app's tables and leave its record alone: what an operator has in
    front of them before `migrate --fake django_ox zero`. The tick table
    goes first, since it holds a foreign key to the task table.
    """
    models = sorted(
        apps.get_app_config("django_ox").get_models(),
        key=lambda model: model is OxTask,
    )
    with connections[ALIAS].schema_editor() as editor:
        for model in models:
            editor.delete_model(model)


def test_a_faked_way_back_runs_on_a_database_whose_tables_are_gone():
    drop_every_django_ox_table()
    assert django_ox_tables() == set()
    assert {"0008_waiting", "0009_metadata"} <= recorded()
    try:
        with CaptureQueriesContext(connections[ALIAS]) as captured:
            call_command("migrate", "django_ox", "zero", fake=True, verbosity=0)

        # The record is cleared, as 1.10.0 cleared it, and nothing asked the
        # missing table about waiting rows.
        assert recorded() == set()
        sent = [query["sql"] for query in captured.captured_queries]
        assert not [sql for sql in sent if OxTask._meta.db_table in sql], sent
    finally:
        # Whatever happened above, leave the database as every other test
        # expects it: the tables made again by the app's own migrations.
        if django_ox_tables():
            drop_every_django_ox_table()
        MigrationRecorder(connections[ALIAS]).migration_qs.filter(
            app="django_ox"
        ).delete()
        call_command("migrate", "django_ox", verbosity=0)

    assert OxTask._meta.db_table in django_ox_tables()
    assert {"0008_waiting", "0009_metadata"} <= recorded()
