"""
The recovery line the production page and the changelog print, run as
printed.

A way back to 0007 run under 1.10.0 unapplies 0008_waiting alone and leaves
0009_metadata recorded, and the next `migrate` on this release stops with
InconsistentMigrationHistory. The pages tell the reader to record 0008
again on the database that holds django-ox's tables, with one `manage.py
shell -c` line. This runs that line, cut from both pages, once with the
task table on the default database and once with a router that keeps it
on another, and requires `migrate` there to go through after it.
"""

import re
from pathlib import Path

import pytest
from django.core.management import call_command
from django.db import connections
from django.db.migrations.exceptions import InconsistentMigrationHistory
from django.db.migrations.recorder import MigrationRecorder
from django.test import override_settings

from .doc_pages import blocks, section

REPO = Path(__file__).resolve().parent.parent
WAITING = ("django_ox", "0008_waiting")
SHELL = re.compile(r'^python manage\.py shell -c "(?P<code>[^"]+)"$')


class TasksOnAlt:
    """Keeps django-ox's tables, and so the worker, on the alt database."""

    def db_for_read(self, model, **hints):
        return "alt" if model._meta.app_label == "django_ox" else None

    def db_for_write(self, model, **hints):
        return "alt" if model._meta.app_label == "django_ox" else None

    def allow_migrate(self, db, app_label, **hints):
        if app_label == "django_ox":
            return db == "alt"
        return None


def recovery_line(text):
    """The one `manage.py shell -c` block in `text` that records 0008."""
    (line,) = [
        block.strip()
        for block in blocks(text, "")
        if "record_applied('django_ox', '0008_waiting')" in block
    ]
    return line


def printed_line():
    """The line both pages print, which must be the same bytes on each."""
    on_the_page = recovery_line(
        section("production.md", "### Rolling out task metadata")
    )
    changelog = (REPO / "CHANGELOG.md").read_text()
    unreleased = changelog[: changelog.index("\n## [1.10.0]")]
    assert recovery_line(unreleased) == on_the_page
    return on_the_page


def test_both_pages_print_one_recovery_line_for_manage_py_shell():
    found = SHELL.match(printed_line())
    assert found is not None
    assert "connections[router.db_for_write(OxTask)]" in found["code"]


@pytest.mark.django_db(transaction=True, databases=["default", "alt"])
@pytest.mark.parametrize(
    ("alias", "routers"),
    [("default", []), ("alt", [TasksOnAlt()])],
    ids=["task_table_on_default", "task_table_on_alt"],
)
def test_the_printed_recovery_line_lets_migrate_go_through(alias, routers):
    code = SHELL.match(printed_line())["code"]
    with override_settings(DATABASE_ROUTERS=routers):
        recorder = MigrationRecorder(connections[alias])
        # What `migrate django_ox 0007` run under 1.10.0 leaves: 0008 gone
        # from the record, 0009, which 1.10.0 doesn't know, still in it.
        recorder.record_unapplied(*WAITING)
        try:
            with pytest.raises(InconsistentMigrationHistory, match="0009_metadata"):
                call_command("migrate", "django_ox", database=alias, verbosity=0)

            call_command("shell", command=code, verbosity=0)

            assert WAITING in recorder.applied_migrations()
            call_command("migrate", "django_ox", database=alias, verbosity=0)
        finally:
            if WAITING not in recorder.applied_migrations():
                recorder.record_applied(*WAITING)
