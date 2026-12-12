"""
The refusal that ends a way back past 0008_waiting, asked before the plan
starts.

Migration 0008's reverse refuses while any task is WAITING: a version from
before it can neither read a waiting task nor release one. On its own that
refusal comes too late. `migrate django_ox 0007` unapplies every later
migration first, newest first, and each one commits before the next begins.
So 0009 would drop the metadata column and every task's metadata, and only
then would 0008 refuse, leaving the release that is still installed reading
a column that is gone.

`migrate` sends pre_migrate with its whole plan before it runs any of it.
The receiver here looks in that plan for 0008 going backwards, or for a
squash that replaces it, and runs the refusal that migration carries on the
database being migrated. A refused way back then changes nothing: every
migration stays applied, as it did when 0008 was the newest one.

A squash needs the early refusal as much as 0008 does. Its operations are
undone in reverse, so a squash of 0008 and 0009 drops the metadata column
before it reaches the refusal it carries. On PostgreSQL and SQLite the squash
is one transaction and the refusal rolls the drop back. On MySQL, where DDL
commits as it runs, the column is gone while the record still says the
squash is applied.

The refusal is taken from the plan's migration itself: its RunPython
operation whose reverse is named refuse_while_waiting. That is 0008's own, a
copy of 0008 kept under MIGRATION_MODULES, or the copy a squash carries once
it is ported: squashmigrations writes the squash's RunPython with that name
and asks for the function to be copied in. A migration without one refuses
nothing on its way back, a copy of 0008 that makemigrations wrote, say, and
nothing is asked here either.

Only the command sends the signal. A MigrationExecutor driven directly still
meets 0008's refusal where it stands, after the later migrations are undone.
And the signal carries the plan, not how it will be run: `migrate --fake`,
which runs no operation and so never met 0008's refusal, is refused here as
well. A version from before 0008 reads a waiting task no better for the
record having been faked.

A database without the task table is not asked: it has no task that could be
WAITING. That is the database `migrate --fake django_ox zero` is typed for,
to clear the record once the tables are gone, and the faked way back runs
there as it did before this refusal existed. Without --fake, the plan's first
operation on the missing table fails as it would have anyway.
"""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from types import SimpleNamespace
from typing import Any

from django.db import connections, router
from django.db.migrations import Migration, RunPython

#: The migration whose reverse holds the refusal.
WAITING = ("django_ox", "0008_waiting")

#: The name of that refusal, the reverse of 0008's RunPython operation.
REFUSAL = "refuse_while_waiting"

#: Under which pre_migrate keeps one connection of the receiver.
DISPATCH_UID = "django_ox.refuse_the_way_back_while_waiting"


def _undoes_waiting(migration: Migration) -> bool:
    """Whether unapplying `migration` undoes 0008: it is 0008, or replaces it."""
    if (migration.app_label, migration.name) == WAITING:
        return True
    return WAITING in {tuple(replaced) for replaced in migration.replaces or ()}


def _refusals(migration: Migration) -> Iterator[RunPython]:
    """The operations of `migration` whose reverse is 0008's refusal."""
    for operation in migration.operations:
        if (
            isinstance(operation, RunPython)
            and getattr(operation.reverse_code, "__name__", None) == REFUSAL
        ):
            yield operation


def _has_task_table(apps: Any, using: str) -> bool:
    """
    Whether the database `using` has the table the refusal reads: the task
    table of the plan's own model state, where 0008 is still applied.
    """
    try:
        table = apps.get_model(WAITING[0], "OxTask")._meta.db_table
    except LookupError:
        return False
    connection = connections[using]
    with connection.cursor() as cursor:
        return table in connection.introspection.table_names(cursor)


def refuse_the_way_back_while_waiting(
    sender: object,
    *,
    using: str,
    plan: Sequence[tuple[Migration, bool]] = (),
    apps: Any = None,
    **kwargs: object,
) -> None:
    """
    pre_migrate's receiver. Raises 0008's IrreversibleError, with nothing
    unapplied, when the plan would undo 0008 and a task on the database being
    migrated is WAITING. Any other plan costs it a walk of the plan.
    """
    if apps is None:
        return
    for migration, backwards in plan:
        if not backwards or not _undoes_waiting(migration):
            continue
        for operation in _refusals(migration):
            # As the operation itself is run: not on a database the router
            # keeps this app's tables off.
            if not router.allow_migrate(using, migration.app_label, **operation.hints):
                return
            # No task table, no waiting task: the way back the module
            # docstring describes for `migrate --fake` once the tables are
            # gone. One read of the database's table names.
            if not _has_task_table(apps, using):
                return
            # The refusal itself, the one the plan would run: one query and
            # one message. It reads the schema editor it is handed for its
            # connection alone.
            refuse: Any = operation.reverse_code
            refuse(apps, SimpleNamespace(connection=connections[using]))
            return
