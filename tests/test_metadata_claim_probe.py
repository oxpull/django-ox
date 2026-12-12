"""
The compare-and-set claim names the metadata column in its candidate read
without reading what the column holds.

- On SQLite it names the column through typeof(), which SQLite answers from
  the record's header. A claim then never loads the metadata of the rows
  queued behind the one it takes: shown under SQLITE_LIMIT_LENGTH, which
  makes any statement that loads a longer value fail, so a claim that read
  its neighbours' metadata could not run at all.
- A table without the column still refuses the read before the claim writes
  anything: tests/test_metadata_claim_reads.py holds that, on every claim
  path.

Worker-path tests are transactional, so the worker writes in autocommit as
it does in production.
"""

import re
import sqlite3
from contextlib import contextmanager

import pytest
from django.db import DataError, connection
from django.test.utils import CaptureQueriesContext

from django_ox.models import OxTask
from django_ox.worker import CLAIM_BATCH_SIZE, Worker

from . import metadata_tasks as mt

pytestmark = pytest.mark.skipif(
    connection.vendor != "sqlite", reason="typeof() is SQLite's probe"
)

#: Bytes. Every value a claim and a plain attempt load for the row they take
#: is far shorter; the metadata of every row queued behind it is longer.
LIMIT = 4096
#: Metadata longer than LIMIT, and within the default METADATA_MAX_BYTES.
NEIGHBOUR = {"blob": "y" * (4 * LIMIT)}


@contextmanager
def length_limit():
    """Hold this thread's SQLite connection to LIMIT for the block."""
    connection.ensure_connection()
    raw = connection.connection
    before = raw.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, LIMIT)
    try:
        yield
    finally:
        raw.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, before)


@pytest.mark.django_db(transaction=True)
def test_the_limit_refuses_a_read_that_loads_a_neighbours_metadata():
    # The premise the claim test rests on: under the limit, a statement that
    # loads a longer value fails, IS NULL on the column included, and one
    # that asks typeof() does not.
    mt.plain_ok.using(metadata=NEIGHBOUR).enqueue()
    table = OxTask._meta.db_table
    with length_limit(), connection.cursor() as cursor:
        cursor.execute(f'SELECT typeof("metadata") FROM "{table}"')  # noqa: S608
        assert cursor.fetchall() == [("text",)]
        for loads in ('"metadata"', '"metadata" IS NULL'):
            with pytest.raises(DataError, match="too big"):
                cursor.execute(f'SELECT {loads} FROM "{table}"')  # noqa: S608
                cursor.fetchall()


@pytest.mark.django_db(transaction=True)
def test_a_claim_never_loads_the_metadata_of_the_rows_behind_it():
    head = mt.plain_ok.using(priority=10).enqueue()
    for _ in range(CLAIM_BATCH_SIZE):
        mt.plain_ok.using(metadata=NEIGHBOUR).enqueue()
    worker = Worker(backoff_initial=0, poll_interval=0.05)

    with length_limit(), CaptureQueriesContext(connection) as claim:
        assert worker.run_once() is True

    assert OxTask.objects.get(pk=head.id).status == OxTask.Status.SUCCESSFUL
    (candidates,) = [
        q["sql"]
        for q in claim.captured_queries
        if f"LIMIT {CLAIM_BATCH_SIZE}" in q["sql"]
    ]
    # The column is named once, as typeof()'s argument, and read nowhere else.
    named = re.findall(r'"django_ox_oxtask"\."metadata"', candidates)
    assert len(named) == 1, candidates
    assert 'typeof("django_ox_oxtask"."metadata")' in candidates, candidates
    assert (
        OxTask.objects.exclude(pk=head.id).filter(status=OxTask.Status.READY).count()
        == CLAIM_BATCH_SIZE
    )
