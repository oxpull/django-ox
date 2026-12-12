"""
Task metadata, the schema half: migration 0009 and a fleet that mixes 1.10.0
processes with this release.

A 1.10.0 process knows the table as migration 0008 left it. Its rows are
inserted, claimed, renewed, reaped and finished by statements built from that
model state, which names no metadata column, so each test here builds its
statements from the same state: MigrationLoader's project state at 0008.

They are this file's statements, not 1.10.0's own: the claim, renewal, reap
and outcome below are written here, in the shape 1.10.0 sends them. What a
1.10.0 process itself sends is run in tests/test_metadata_mixed_fleet.py.
"""

import json
from datetime import timedelta

import pytest
from django.conf import settings
from django.core.management import call_command
from django.db import connections, router, transaction
from django.db.migrations.executor import MigrationExecutor
from django.db.migrations.loader import MigrationLoader
from django.db.models import F
from django.db.models.functions import Now
from django.test.utils import CaptureQueriesContext
from django.utils import timezone

from django_ox.compat import default_task_backend
from django_ox.models import OxTask
from django_ox.worker import POSTGRES_CLAIM_SQL, WRITABLE_STATUSES, Worker

from . import metadata_tasks

ZERO_EIGHT = ("django_ox", "0008_waiting")
ZERO_NINE = ("django_ox", "0009_metadata")
STORED = {"stage": "parse", "done": 3, "nested": {"items": [1, 2]}}


def alias():
    return router.db_for_write(OxTask)


def model_at_0008():
    """OxTask as 1.10.0 knows it: every column but metadata."""
    loader = MigrationLoader(connections[alias()])
    return loader.project_state(ZERO_EIGHT).apps.get_model("django_ox", "OxTask")


def insert_like_1_10_0(task, **fields):
    """The INSERT a 1.10.0 producer sends, through the 0008 model state."""
    old = model_at_0008()
    values = {
        "task_path": task.module_path,
        "args": [],
        "kwargs": {},
        "queue_name": "default",
        "priority": 0,
        "takes_context": task.takes_context,
        "backend_name": "default",
        "max_attempts": 3,
        "enqueued_at": timezone.now(),
    }
    values.update(fields)
    with CaptureQueriesContext(connections[alias()]) as captured:
        row = old.objects.using(alias()).create(**values)
    (insert,) = [q["sql"] for q in captured.captured_queries if "INSERT" in q["sql"]]
    assert not metadata_tasks.names_metadata(insert), insert
    return row


def column(name):
    conn = connections[alias()]
    with conn.cursor() as cursor:
        description = conn.introspection.get_table_description(
            cursor, OxTask._meta.db_table
        )
    return next((col for col in description if col.name == name), None)


def stored_metadata(pk):
    return OxTask.objects.using(alias()).values_list("metadata", flat=True).get(pk=pk)


# -- 1 ------------------------------------------------------------------------


# Transactional because SQLite's schema editor refuses to open inside the
# atomic block an ordinary database test runs in, even to collect SQL.
@pytest.mark.django_db(transaction=True)
def test_migration_0009_adds_one_nullable_column_and_nothing_else():
    conn = connections[alias()]
    executor = MigrationExecutor(conn)
    migration = executor.loader.graph.nodes[ZERO_NINE]

    # One operation, adding one field, nullable and with no default of any
    # kind, Python-side or database-side.
    (operation,) = migration.operations
    assert type(operation).__name__ == "AddField"
    assert (operation.model_name, operation.name) == ("oxtask", "metadata")
    field = operation.field
    assert type(field).__name__ == "JSONField"
    assert field.null is True
    assert not field.has_default()
    assert not field.has_db_default()
    assert not field.db_index
    assert migration.dependencies == [ZERO_EIGHT]

    # The SQL the migration sends: one ALTER TABLE ... ADD COLUMN, with no
    # DEFAULT clause and no NOT NULL. On SQLite that is the whole difference
    # between a column add and a remake, which would copy every row into a
    # new table under the write lock.
    statements = [
        sql
        for sql in executor.loader.collect_sql([(migration, False)])
        if not sql.startswith("--")
    ]
    assert len(statements) == 1, statements
    (ddl,) = statements
    upper = ddl.upper()
    assert upper.startswith("ALTER TABLE"), ddl
    assert "ADD COLUMN" in upper, ddl
    assert "METADATA" in upper, ddl
    assert "DEFAULT" not in upper, ddl
    assert "NOT NULL" not in upper, ddl
    for remake in ("CREATE TABLE", "INSERT", "DROP TABLE", "RENAME"):
        assert remake not in upper, ddl

    # And the table as the test database's migrations left it.
    live = column("metadata")
    assert live is not None
    assert live.null_ok
    assert live.default is None
    with conn.cursor() as cursor:
        constraints = conn.introspection.get_constraints(cursor, OxTask._meta.db_table)
    covering = [
        name
        for name, info in constraints.items()
        if "metadata" in (info["columns"] or [])
        and (info["index"] or info["unique"] or info["primary_key"])
    ]
    assert covering == []
    assert not [index for index in OxTask._meta.indexes if "metadata" in index.fields]


# -- 2 ------------------------------------------------------------------------


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize(
    "task",
    [metadata_tasks.plain_ok, metadata_tasks.context_reads_ok],
    ids=["plain", "context_reads"],
)
def test_a_row_inserted_through_the_0008_model_state_reads_empty_and_runs(task):
    row = insert_like_1_10_0(task)

    assert stored_metadata(row.pk) is None
    result = default_task_backend.get_result(str(row.pk))
    assert result.metadata == {}

    worker = Worker(backoff_initial=0, poll_interval=0.05)
    conn = connections[worker._db_alias]
    with CaptureQueriesContext(conn) as captured:
        assert worker.run_once() is True
    updates = [
        q["sql"]
        for q in captured.captured_queries
        if q["sql"].lstrip().upper().startswith("UPDATE")
    ]
    assert updates, captured.captured_queries
    assert not [sql for sql in updates if metadata_tasks.names_metadata(sql)], updates

    done = default_task_backend.get_result(str(row.pk))
    assert done.status == "SUCCESSFUL"
    assert done.metadata == {}
    assert stored_metadata(row.pk) is None


# -- 3 ------------------------------------------------------------------------


def _claim_like_1_10_0(old, worker, pk):
    """
    A claim in 1.10.0's shape, through the 0008 model: the worker's raw
    RETURNING * statement on PostgreSQL, the locking read and UPDATE where
    SKIP LOCKED exists, and the compare-and-set UPDATE elsewhere.
    """
    conn = connections[worker._db_alias]
    if conn.vendor == "postgresql":
        sql = POSTGRES_CLAIM_SQL.format(
            table=OxTask._meta.db_table,
            queue_clause="",
            extra_clause="",
            lease_clock="STATEMENT_TIMESTAMP()" if settings.USE_TZ else "%(lease_now)s",
        )
        rows = list(
            old.objects.db_manager(worker._db_alias).raw(
                sql,
                {
                    "running": "RUNNING",
                    "ready": "READY",
                    "worker_id": worker.worker_id,
                    "worker_id_json": json.dumps([worker.worker_id]),
                    "now": timezone.now(),
                    "lease_now": None if settings.USE_TZ else timezone.now(),
                    "lease_ttl": timedelta(seconds=worker.lock_timeout),
                    "queues": [],
                },
            )
        )
        (claimed,) = rows
        # RETURNING * hands the 0008 model the new column as well. The raw
        # queryset keeps it as a plain attribute, unconverted, which 1.10.0
        # never reads.
        raw = claimed.__dict__["metadata"]
        assert (json.loads(raw) if isinstance(raw, str) else raw) == STORED
        return claimed
    if conn.features.has_select_for_update_skip_locked:
        with transaction.atomic(using=worker._db_alias):
            candidate = (
                old.objects.using(worker._db_alias)
                .select_for_update(skip_locked=True)
                .filter(status="READY")
                .first()
            )
            assert candidate is not None
            return _claim_update(old, worker, candidate)
    candidate = old.objects.using(worker._db_alias).get(pk=pk)
    return _claim_update(old, worker, candidate)


def _claim_update(old, worker, candidate):
    pk = candidate.pk
    fields = {
        "status": "RUNNING",
        "locked_by": worker.worker_id,
        "locked_at": Now(),
        "lease_expires_at": Now() + timedelta(seconds=worker.lock_timeout),
        "lease_epoch": candidate.lease_epoch + 1,
        "attempts": candidate.attempts + 1,
        "started_at": Now(),
        "last_attempted_at": Now(),
        "worker_ids": [*candidate.worker_ids, worker.worker_id],
    }
    assert (
        old.objects.using(worker._db_alias)
        .filter(
            pk=pk,
            status="READY",
            attempts=candidate.attempts,
            lease_epoch=candidate.lease_epoch,
        )
        .update(**fields)
        == 1
    )
    return old.objects.using(worker._db_alias).get(pk=pk)


@pytest.mark.django_db(transaction=True)
def test_statements_built_from_the_0008_model_state_leave_metadata_untouched():
    """
    A claim, a renewal, a reap and an outcome write, each built here from
    the 0008 model state, against a row that carries metadata. The state has
    no metadata field, so no UPDATE built from it can name the column; what
    this adds on PostgreSQL is the RETURNING * claim, whose rows hand that
    model a column it does not know.
    """
    old = model_at_0008()
    worker = Worker(backoff_initial=0, poll_interval=0.05)
    db = worker._db_alias
    result = metadata_tasks.plain_ok.using(metadata=STORED).enqueue()
    pk = result.id
    assert stored_metadata(pk) == STORED

    with CaptureQueriesContext(connections[db]) as captured:
        claimed = _claim_like_1_10_0(old, worker, pk)
        assert stored_metadata(pk) == STORED

        # Renewal, as renew_leases sends it.
        renewed = (
            old.objects.using(db)
            .filter(pk__in=[pk], status="RUNNING", locked_by=worker.worker_id)
            .update(
                locked_at=Now(),
                lease_expires_at=Now() + timedelta(seconds=worker.lock_timeout),
            )
        )
        assert renewed == 1
        assert stored_metadata(pk) == STORED

        # The reaper's requeue, once the lease has expired.
        stale = timezone.now() - timedelta(seconds=worker.lock_timeout + 10)
        old.objects.using(db).filter(pk=pk).update(
            locked_at=stale, lease_expires_at=stale
        )
        requeued = (
            old.objects.using(db)
            .filter(pk__in=[pk], status="RUNNING", attempts__lt=F("max_attempts"))
            .update(
                status="READY",
                locked_by=None,
                locked_at=None,
                lease_expires_at=None,
                lease_epoch=F("lease_epoch") + 1,
            )
        )
        assert requeued == 1
        assert stored_metadata(pk) == STORED

        # The next claim, and its outcome write fenced on the epoch.
        claimed = _claim_like_1_10_0(old, worker, pk)
        finished = (
            old.objects.using(db)
            .filter(
                pk=pk,
                lease_epoch=claimed.lease_epoch,
                status__in=[str(s) for s in WRITABLE_STATUSES],
            )
            .update(
                status="SUCCESSFUL",
                return_value=1,
                errors=[],
                finished_at=timezone.now(),
                locked_by=None,
                locked_at=None,
                lease_expires_at=None,
            )
        )
        assert finished == 1
    statements = [q["sql"] for q in captured.captured_queries]
    assert not [
        sql
        for sql in statements
        if sql.lstrip().upper().startswith("UPDATE")
        and metadata_tasks.names_metadata(sql)
    ]

    assert stored_metadata(pk) == STORED
    done = default_task_backend.get_result(str(pk))
    assert done.status == "SUCCESSFUL"
    assert done.metadata == STORED


# -- 6 ------------------------------------------------------------------------


@pytest.mark.django_db(transaction=True)
def test_unapplying_0009_leaves_a_table_1_10_0_and_the_new_code_at_0008_shape_can_use():
    kept = metadata_tasks.plain_ok.using(metadata=STORED).enqueue()
    try:
        call_command("migrate", "django_ox", "0008_waiting", verbosity=0)
        assert column("metadata") is None

        # The table is the 0008 shape exactly: every column the 0008 model
        # names, and no other.
        old = model_at_0008()
        conn = connections[alias()]
        with conn.cursor() as cursor:
            live = {
                col.name
                for col in conn.introspection.get_table_description(
                    cursor, OxTask._meta.db_table
                )
            }
        assert live == {f.column for f in old._meta.concrete_fields}

        # And 1.10.0's statements run on it: insert, claim, finish.
        row = insert_like_1_10_0(metadata_tasks.plain_ok)
        worker = Worker(backoff_initial=0, poll_interval=0.05)
        db = worker._db_alias
        candidate = old.objects.using(db).get(pk=row.pk)
        assert (
            old.objects.using(db)
            .filter(pk=row.pk, status="READY", lease_epoch=candidate.lease_epoch)
            .update(
                status="RUNNING",
                locked_by=worker.worker_id,
                lease_epoch=candidate.lease_epoch + 1,
                attempts=1,
            )
            == 1
        )
        assert (
            old.objects.using(db)
            .filter(pk=row.pk, lease_epoch=candidate.lease_epoch + 1)
            .update(status="SUCCESSFUL", return_value=1, locked_by=None)
            == 1
        )
        assert old.objects.using(db).get(pk=row.pk).status == "SUCCESSFUL"
    finally:
        call_command("migrate", "django_ox", verbosity=0)

    # Migrated forward again, the new code reads both rows. Unapplying
    # dropped what the first one held.
    assert column("metadata") is not None
    assert default_task_backend.get_result(str(kept.id)).metadata == {}
    assert default_task_backend.get_result(str(row.pk)).metadata == {}
