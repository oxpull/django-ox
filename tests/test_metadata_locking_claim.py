"""
The locking claim, as a worker whose claim filter has no SQL fragment takes
it, against what a real 1.10.0 sends for the same claim.

- On PostgreSQL such a worker claims with SELECT ... FOR UPDATE SKIP LOCKED
  rather than one UPDATE ... RETURNING *, and its claim reads differ from
  1.10.0's as MySQL's do: the locking read names the metadata column, and
  the read back takes only the columns the claim wrote. That is
  EXPECTED_DIFFERENCES' ``locking/claim`` entry, and nothing else differs.
- Elsewhere the same worker takes the database's own claim with the filter
  added, and differs only where that claim does.
- A mode's own entries point at reads of the task row, as the plain ones do.

Worker-path tests are transactional, so the worker writes in autocommit as
it does in production.
"""

import pytest
from django.db import connection

from django_ox.models import OxTask

from . import metadata_statements as ms
from . import metadata_tasks as mt
from .test_metadata_mixed_fleet import released_statements_fixture  # noqa: F401


def is_select(sql):
    return sql.lstrip().upper().startswith("SELECT")


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("outcome", ms.outcomes_for("locking"))
@pytest.mark.parametrize("kind", ("plain", "context", "reads"))
@pytest.mark.parametrize("with_metadata", [False, True], ids=["bare", "enqueued"])
def test_the_locking_claim_differs_from_1_10_0_only_where_recorded(
    kind, outcome, with_metadata, released_statements
):
    metadata = {"trace_id": "t-1", "total": 5} if with_metadata else None
    sent = ms.masked(ms.capture("locking", kind, outcome, "direct", metadata))
    key = ms.scenario_key("locking", ms.BASELINE_KIND[kind], outcome)
    expected = ms.expected_now(released_statements[key], mode="locking")

    assert OxTask.objects.get().status == ms.expected_status(outcome)
    if connection.vendor == "postgresql":
        # The claim this mode exists for: the locking read, not RETURNING *.
        (locking,) = [sql for sql in sent["claim"] if "FOR UPDATE" in sql]
        assert "SKIP LOCKED" in locking, locking
        assert not [sql for sql in sent["claim"] if "RETURNING" in sql]
    assert sent == expected
    assert not [sql for sql in ms.updates(sent) if mt.names_metadata(sql)]


def test_a_modes_own_differences_are_reads_of_the_task_row(released_statements):
    # Each entry EXPECTED_DIFFERENCES keeps for one mode alone points at a
    # SELECT of the task table in what 1.10.0 sent, and changes it as its
    # kind says: COLUMN names the metadata column, CLAIMED reads fewer
    # columns and still not that one.
    own = {
        name: positions
        for name, positions in ms.EXPECTED_DIFFERENCES[ms.vendor()].items()
        if "/" in name
    }
    checked = 0
    for key, released in released_statements.items():
        mode = key.split("/")[0]
        expected = ms.expected_now(released, mode=mode)
        for phase, statements in released.items():
            positions = own.get(f"{mode}/{phase}", {})
            for index, sql in enumerate(statements):
                if index not in positions:
                    continue
                now = expected[phase][index]
                assert is_select(sql), (key, sql)
                assert not mt.names_metadata(sql), (key, sql)
                assert is_select(now), (key, now)
                if positions[index] == ms.CLAIMED:
                    assert not mt.names_metadata(now), (key, now)
                    assert len(now) < len(sql), (key, now)
                else:
                    assert mt.names_metadata(now), (key, now)
                    assert len(now) > len(sql), (key, now)
                checked += 1
    if own:
        assert checked, "no scenario reached a mode's own entry"
