"""
enqueue_many() with task metadata: how many rows one INSERT carries, and the
copy of the metadata each result is given.

Every row of one call carries the same metadata, so an INSERT of a thousand
rows carries a thousand copies of it, escaped. MySQL refuses a statement
larger than max_allowed_packet, 64 MiB by default, and drops the
connection; the rows of a call with large metadata therefore go in fewer at
a time. A task without metadata is written as before.
"""

import math

import pytest
from django.db import connection
from django.test import override_settings

from django_ox import metadata as metadata_module
from django_ox.backend import INSERT_CHUNK_SIZE
from django_ox.bulk import enqueue_many
from django_ox.compat import default_task_backend
from django_ox.metadata import MAX_BYTES_LIMIT, clean_metadata
from django_ox.models import OxTask

from .tasks import record

pytestmark = pytest.mark.django_db

#: MySQL's default max_allowed_packet, the configuration the test is about.
MYSQL_DEFAULT_PACKET = 64 * 1024 * 1024


class CountedInserts:
    """How many INSERTs the connection ran. Keeps no statement or value."""

    def __init__(self):
        self.count = 0

    def __call__(self, execute, sql, params, many, context):
        if sql.lstrip().upper().startswith("INSERT"):
            self.count += 1
        return execute(sql, params, many, context)


def accented(size):
    """Metadata whose compact JSON takes exactly ``size`` bytes, mostly 'é'."""
    room = size - len('{"text":""}')
    value = {"text": "a" * (room % 2) + "é" * (room // 2)}
    assert len(clean_metadata(value, max_bytes=MAX_BYTES_LIMIT).text.encode()) == size
    return value


def django_cap(rows):
    """The rows per INSERT Django itself allows on this connection."""
    return connection.ops.bulk_batch_size(list(OxTask._meta.concrete_fields), rows)


# -- rows per INSERT ----------------------------------------------------------------


@pytest.mark.parametrize(
    "size", [0, 100, 4 * 1024, 16 * 1024, 65536, 1024 * 1024, MAX_BYTES_LIMIT]
)
def test_an_insert_never_carries_more_metadata_than_the_budget(size):
    from django_ox.backend import _rows_per_insert

    value = {} if size == 0 else accented(size)
    rows = _rows_per_insert(clean_metadata(value, max_bytes=MAX_BYTES_LIMIT))
    assert 1 <= rows <= INSERT_CHUNK_SIZE
    if size <= 1024:
        # A small value, the trace id kind, changes nothing.
        assert rows == INSERT_CHUNK_SIZE
    if rows > 1:
        # Four bytes of SQL for every byte counted covers the worst escaping
        # any supported driver applies: "é" is two bytes and goes to MySQL
        # as seven.
        assert rows * (4 * size + 1024) <= MAX_BYTES_LIMIT


def test_a_task_without_metadata_is_written_a_thousand_rows_at_a_time():
    counted = CountedInserts()
    with connection.execute_wrapper(counted):
        results = enqueue_many(record, [((i,), {}) for i in range(2500)])
    per_insert = min(INSERT_CHUNK_SIZE, django_cap(results))
    assert counted.count == math.ceil(2500 / per_insert)
    assert OxTask.objects.count() == 2500


def test_large_metadata_is_written_fewer_rows_at_a_time():
    value = accented(65536)
    traced = record.using(metadata=value)
    counted = CountedInserts()
    with connection.execute_wrapper(counted):
        results = enqueue_many(traced, [((i,), {}) for i in range(150)])
    # 16 MiB over four bytes for each of the 65,536, and a kibibyte a row.
    budget = MAX_BYTES_LIMIT // (4 * 65536 + 1024)
    assert budget == 63
    assert counted.count == math.ceil(150 / min(budget, django_cap(results)))
    assert OxTask.objects.count() == 150
    assert OxTask.objects.values_list("metadata", flat=True).first() == value


@pytest.fixture
def mysql_at_its_default_packet():
    if connection.vendor != "mysql":
        pytest.skip("max_allowed_packet is MySQL's")
    with connection.cursor() as cursor:
        cursor.execute("SELECT @@max_allowed_packet")
        (packet,) = cursor.fetchone()
    if packet != MYSQL_DEFAULT_PACKET:
        pytest.skip(f"this server's max_allowed_packet is {packet}, not the default")


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize(
    ("limit", "size", "calls"),
    [
        # The default limit, and a value at it: a thousand rows came to some
        # 230 MB as one statement.
        (65536, 65536, 1000),
        # A raised limit: twenty rows of a mebibyte came to some 70 MB.
        (1024 * 1024, 1024 * 1024, 20),
    ],
    ids=["default-limit-1000-rows", "raised-limit-20-rows"],
)
def test_accented_metadata_at_the_limit_enqueues_on_mysql(
    mysql_at_its_default_packet, limit, size, calls
):
    options = {**default_task_backend.options, "METADATA_MAX_BYTES": limit}
    configured = {
        "default": {
            "BACKEND": "django_ox.backend.OxBackend",
            "QUEUES": ["default"],
            "OPTIONS": options,
        }
    }
    value = accented(size)
    with override_settings(TASKS=configured):
        traced = record.using(metadata=value)
        results = enqueue_many(traced, [((i,), {}) for i in range(calls)])
    assert len(results) == calls
    assert OxTask.objects.count() == calls
    for result in (results[0], results[-1]):
        stored = OxTask.objects.values_list("metadata", flat=True).get(pk=result.id)
        assert stored == value


# -- each result's copy -------------------------------------------------------------


@pytest.fixture
def walks(monkeypatch):
    """Each non-empty value django_ox.metadata hands normalize_json."""
    seen = []
    real = metadata_module.normalize_json

    def counted(value):
        if isinstance(value, dict) and value:
            seen.append(value)
        return real(value)

    monkeypatch.setattr(metadata_module, "normalize_json", counted)
    return seen


STRUCTURED = {"rows": [{"id": i, "tags": ["a", "b"], "ok": True} for i in range(50)]}


def test_results_take_their_copies_without_the_normalizing_walk(walks):
    traced = record.using(metadata=STRUCTURED)
    walks.clear()
    results = enqueue_many(traced, [((i,), {}) for i in range(200)])
    # clean_metadata() walks the value once for the whole call; no result
    # walks it again to take its copy.
    assert len(walks) == 1

    containers = set()
    for result in results:
        assert result.metadata == STRUCTURED
        rows = result.metadata["rows"]
        for node in [result.metadata, rows, *rows, *(row["tags"] for row in rows)]:
            assert id(node) not in containers
            containers.add(id(node))
    # Each copy is its own: changing one changes no other and nothing stored.
    results[0].metadata["rows"][0]["tags"].append("changed")
    assert results[1].metadata == STRUCTURED
    assert OxTask.objects.get(pk=results[0].id).metadata == STRUCTURED


def test_get_result_and_refresh_take_their_copies_without_the_walk(walks):
    result = record.using(metadata=STRUCTURED).enqueue(1)
    walks.clear()
    fetched = default_task_backend.get_result(result.id)
    fetched.refresh()
    assert walks == []
    assert fetched.metadata == STRUCTURED
    assert fetched.metadata is not result.metadata
