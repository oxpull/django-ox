"""
What a claim reads of the metadata column, on every claim path.

- Every candidate read names the column: the compare-and-set claim's names
  it in a test that does not read it, typeof() on SQLite and IS NULL
  elsewhere, and the locking read reads the whole row.
  A table that migration 0009 has not reached refuses the read, so a worker
  on this release fails there, before its claim writes anything.
  PostgreSQL's single-statement claim names no column and still claims and
  runs the task.
- The row the attempt runs with carries its metadata, read once: by the
  compare-and-set claim's read back, or by the locking read, whose read back
  takes only the columns the claim wrote.
- Why the locking read is never deferred: refresh_from_db() leaves a
  deferred field unloaded unless it is named.
"""

import re

import pytest
from django.core.management import call_command
from django.db import DatabaseError, connections
from django.test.utils import CaptureQueriesContext

from django_ox.models import OxTask
from django_ox.worker import CLAIM_BATCH_SIZE, Worker

from . import metadata_tasks as mt

STORED = {"trace_id": "t-1", "total": 5, "nested": {"items": [1, "two", None]}}

#: The three ways a row is claimed. ``natural`` is whichever the database
#: takes by itself: compare-and-set on SQLite, the locking read on MySQL, one
#: UPDATE ... RETURNING * on PostgreSQL.
CLAIM_PATHS = ("natural", "compare_and_set", "skip_locked")


def new_worker(**kwargs):
    return Worker(backoff_initial=0, poll_interval=0.05, **kwargs)


def take_claim_path(worker, monkeypatch, path):
    conn = connections[worker._db_alias]
    if path == "compare_and_set":
        monkeypatch.setattr(conn.features, "has_select_for_update_skip_locked", False)
    elif path == "skip_locked":
        if not conn.features.has_select_for_update_skip_locked:
            pytest.skip("this database has no SELECT ... FOR UPDATE SKIP LOCKED")
        monkeypatch.setattr(
            worker, "_postgresql_honours_the_claim_filter", lambda: False
        )


def is_select(sql):
    return sql.lstrip().upper().startswith("SELECT")


#: The column named only to be tested, never read: as typeof()'s argument
#: on SQLite, and tested for NULL elsewhere. A read that names it anywhere
#: else fetches its value.
_TESTED = re.compile(
    r"""typeof\([`"]\w+[`"]\.[`"]metadata[`"]\)|[`"]metadata[`"] IS NULL"""
)


#: The candidate reads' ordering, which no read of one row has.
_IN_CLAIM_ORDER = re.compile(r"""[`"]priority[`"] DESC""")


def fetches_metadata(sql):
    return mt.names_metadata(_TESTED.sub("", sql))


def selects(captured):
    return [q["sql"] for q in captured.captured_queries if is_select(q["sql"])]


def single_statement(worker, path):
    return path == "natural" and connections[worker._db_alias].vendor == "postgresql"


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("path", CLAIM_PATHS)
def test_before_migrate_a_claim_fails_before_it_writes(path, monkeypatch):
    result = mt.plain_ok.enqueue()
    worker = new_worker()
    take_claim_path(worker, monkeypatch, path)
    try:
        call_command("migrate", "django_ox", "0008_waiting", verbosity=0)
        if single_statement(worker, path):
            # UPDATE ... RETURNING * names no column, so the claim and the
            # task run, and only a save of metadata would be refused.
            assert worker.run_once() is True
            expected = ("SUCCESSFUL", 1, 1)
        else:
            with pytest.raises(DatabaseError, match="metadata"):
                worker.run_once()
            expected = ("READY", 0, 0)
        claimed = (
            OxTask.objects.filter(pk=result.id)
            .values_list("status", "attempts", "lease_epoch")
            .get()
        )
        assert claimed == expected
    finally:
        call_command("migrate", "django_ox", verbosity=0)


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("path", CLAIM_PATHS)
def test_a_claim_fetches_only_the_claimed_rows_metadata_and_once(path, monkeypatch):
    head = mt.context_reads_ok.using(metadata=STORED, priority=10).enqueue()
    for _ in range(CLAIM_BATCH_SIZE):
        mt.plain_ok.using(metadata=STORED).enqueue()
    worker = new_worker()
    take_claim_path(worker, monkeypatch, path)
    conn = connections[worker._db_alias]

    with CaptureQueriesContext(conn) as claim:
        claimed = worker.claim_one()
    assert str(claimed.pk) == head.id
    assert claimed.get_deferred_fields() == set()
    assert claimed.__dict__["metadata"] == STORED

    sent = selects(claim)
    if single_statement(worker, path):
        assert sent == []
        return
    # One read fetches the column, and it reads one row: the claimed one.
    (fetching,) = [sql for sql in sent if fetches_metadata(sql)]
    assert f"LIMIT {CLAIM_BATCH_SIZE}" not in fetching, fetching
    if (
        path == "compare_and_set"
        or not connections[worker._db_alias].features.has_select_for_update_skip_locked
    ):
        # The compare-and-set claim's candidates name it, unfetched.
        (candidates,) = [sql for sql in sent if _IN_CLAIM_ORDER.search(sql)]
        assert _TESTED.search(candidates), candidates
        assert not fetches_metadata(candidates), candidates


@pytest.mark.django_db(transaction=True)
def test_refresh_from_db_leaves_a_deferred_field_unloaded_unless_it_is_named():
    # Why the locking read is never deferred: it returns its candidate, and
    # a bare refresh_from_db() of that candidate would leave the deferred
    # metadata unloaded. Only a field the refresh names is loaded.
    result = mt.plain_ok.using(metadata=STORED).enqueue()
    bare = OxTask.objects.defer("metadata").get(pk=result.id)
    bare.refresh_from_db()
    assert bare.get_deferred_fields() == {"metadata"}

    named = OxTask.objects.defer("metadata").get(pk=result.id)
    named.refresh_from_db(fields=[f.attname for f in OxTask._meta.concrete_fields])
    assert named.get_deferred_fields() == set()
    assert named.__dict__["metadata"] == STORED
