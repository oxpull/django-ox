"""
run_once(), run_tasks() and execute() refuse a thread whose connection to
the worker's database is out of autocommit with no atomic block open, or
inside an atomic block opened while autocommit was off, before anything is
claimed or run. And the advice they give, transaction.atomic() around the
call with autocommit on, holds up against every way that mode lost data.

In that mode the claim was an uncommitted write no atomic block guarded, and
nothing stopped the caller's transaction from ending under the attempt: a
timeout closed the connection, a statement PostgreSQL refused made the
worker close it, a task's rollback() or close_old_connections() ended it.
Each time the claim and the caller's earlier writes rolled back without an
error, and the claim's lease epoch was given back, so the attempt's own
writes could land on the next claim of the row. Inside an atomic block
Django refuses rollback() and every statement after a close until the block
exits, and the worker leaves a caller's block alone, so none of those ends
lets a write through. Every attempt therefore runs in autocommit or inside
an atomic block.

- The refusal: TransactionManagementError naming the database, before any
  statement, with the caller's transaction left as it was; with AUTOCOMMIT
  off in the settings, before it connects; for run_tasks() before every
  claim, not the first alone; and from execute() itself, for a claim made
  by hand.
- Another database is not checked, as in 1.10.0. The call runs and leaves
  the caller's transaction there as it was. A timeout still rolls an
  unguarded one back, as 1.10.0's does, and an atomic block on that
  database around the call keeps it.
- The same refusal inside an atomic block opened while autocommit was off,
  which Django opens as a savepoint, not as a transaction of its own. On
  SQLite the claim and outcome would commit at its exit, past the caller's
  rollback, if nothing was written before the block. On PostgreSQL and
  MySQL nothing commits there. A task that closes the connection inside
  such a block leaves it refusing every statement, on every database. An
  atomic block opened in autocommit is not refused.
- The advice, under transaction.atomic() opened in autocommit, against a
  timeout, a statement PostgreSQL refused and a task that closes its
  caller's connection. Also against the end-of-attempt metadata save
  failing after a refused statement or a lost session.

Worker-path tests are transactional, so the worker writes in autocommit as
it does in production. Orders are set with Events; nothing waits on a clock.
"""

import logging
import threading

import pytest
from django.contrib.auth.models import User
from django.db import Error, connection, connections, transaction
from django.db.transaction import TransactionManagementError
from django.test.utils import CaptureQueriesContext

from django_ox.exceptions import TaskTimeout
from django_ox.models import OxTask
from django_ox.testing import run_tasks
from django_ox.worker import Worker

from . import manual_transaction_tasks as mt
from .tasks import STATE
from .test_inline_path import ToAlt
from .test_timeouts import interruptible_attempts  # noqa: F401

needs_an_aborted_transaction = pytest.mark.skipif(
    connection.vendor != "postgresql",
    reason="only PostgreSQL aborts a transaction on a refused statement",
)
needs_a_server = pytest.mark.skipif(
    connection.vendor == "sqlite", reason="needs a session the server can end"
)

#: What the refusal says to do, for the default database.
ADVICE = (
    "Commit or roll back, then turn autocommit back on with "
    "transaction.set_autocommit(True). To share a transaction with the call, "
    "wrap it in transaction.atomic() with autocommit on."
)


def events(caplog, name):
    return [r for r in caplog.records if getattr(r, "event", None) == name]


def row(pk):
    return OxTask.objects.values(
        "status", "attempts", "lease_epoch", "locked_by", "metadata", "errors"
    ).get(pk=pk)


def state(pk):
    found = row(pk)
    return (found["status"], found["attempts"], found["lease_epoch"])


def new_worker(**kwargs):
    return Worker(backoff_initial=0, poll_interval=0.05, **kwargs)


def end_the_manual_transaction():
    """Roll the caller's transaction back and turn autocommit on again."""
    transaction.rollback()
    transaction.set_autocommit(True)


def ran():
    return STATE.get("ran", [])


# -- the refusal -------------------------------------------------------------------


def assert_refused_before_anything_is_claimed(entry, call):
    """
    `call` with the caller's connection out of autocommit and a write of the
    caller's own in its transaction: refused before any statement, with that
    transaction left as it was, and nothing claimed or run.
    """
    result = mt.records_that_it_ran.enqueue()
    transaction.set_autocommit(False)
    try:
        User.objects.create(username="callers-own-write")
        driver = connection.connection
        with (
            CaptureQueriesContext(connection) as sent,
            pytest.raises(TransactionManagementError) as refused,
        ):
            call()
        assert sent.captured_queries == []
        # Still the caller's transaction, with the caller's write in it.
        assert connection.connection is driver
        assert connection.get_autocommit() is False
        assert User.objects.filter(username="callers-own-write").exists()
    finally:
        end_the_manual_transaction()
    assert str(refused.value) == (
        f"{entry} cannot run a task while the connection to database 'default' "
        f"is out of autocommit with no atomic block open. {ADVICE}"
    )
    assert state(result.id) == ("READY", 0, 0)
    assert not User.objects.filter(username="callers-own-write").exists()
    assert ran() == []


@pytest.mark.django_db(transaction=True)
def test_run_once_refuses_a_manual_transaction_before_it_claims():
    assert_refused_before_anything_is_claimed("run_once()", new_worker().run_once)


@pytest.mark.django_db(transaction=True)
def test_run_tasks_refuses_a_manual_transaction_before_it_claims():
    assert_refused_before_anything_is_claimed("run_tasks()", run_tasks)


@pytest.mark.django_db(transaction=True)
def test_run_tasks_refuses_the_next_claim_after_a_task_turns_autocommit_off():
    first = mt.turns_autocommit_off.using(priority=10).enqueue()
    second = mt.records_that_it_ran.enqueue()
    try:
        with pytest.raises(TransactionManagementError, match=r"^run_tasks\(\)"):
            run_tasks()
        assert connection.get_autocommit() is False
    finally:
        end_the_manual_transaction()
    # The first ran; the drain refused the claim after it.
    assert ran() == ["turns_autocommit_off"]
    assert state(second.id) == ("READY", 0, 0)
    assert state(first.id)[1] == 1


@pytest.mark.django_db(transaction=True)
def test_autocommit_false_in_settings_is_refused_without_connecting():
    mt.records_that_it_ran.enqueue()
    connection.close()
    connection.settings_dict["AUTOCOMMIT"] = False
    try:
        with pytest.raises(TransactionManagementError, match="'default'"):
            new_worker().run_once()
        assert connection.connection is None
    finally:
        connection.settings_dict["AUTOCOMMIT"] = True
        connection.close()
    assert ran() == []


@pytest.mark.django_db(transaction=True, databases=["default", "alt"])
def test_the_refusal_names_the_workers_database_when_a_router_moves_it(settings):
    settings.DATABASE_ROUTERS = [ToAlt()]
    worker = new_worker()
    assert worker._db_alias == "alt"
    alt = connections["alt"]
    alt.set_autocommit(False)
    try:
        with pytest.raises(TransactionManagementError) as refused:
            worker.run_once()
    finally:
        alt.rollback()
        alt.set_autocommit(True)
    assert str(refused.value) == (
        "run_once() cannot run a task while the connection to database 'alt' is "
        "out of autocommit with no atomic block open. Commit or roll back, then "
        "turn autocommit back on with transaction.set_autocommit(True, "
        "using='alt'). To share a transaction with the call, wrap it in "
        "transaction.atomic(using='alt') with autocommit on."
    )
    assert ran() == []


@pytest.mark.django_db(transaction=True, databases=["default", "alt"])
def test_a_manual_transaction_on_another_database_is_not_refused():
    result = mt.records_that_it_ran.enqueue()
    alt = connections["alt"]
    alt.set_autocommit(False)
    try:
        User.objects.using("alt").create(username="callers-write-on-alt")
        assert new_worker().run_once() is True
        # The caller's transaction on alt, left as it was.
        assert alt.get_autocommit() is False
        assert (
            User.objects.using("alt").filter(username="callers-write-on-alt").exists()
        )
    finally:
        alt.rollback()
        alt.set_autocommit(True)
    assert ran() == ["records_that_it_ran"]
    assert state(result.id) == ("SUCCESSFUL", 1, 1)
    assert not User.objects.using("alt").exists()


@pytest.mark.django_db(transaction=True, databases=["default", "alt"])
@pytest.mark.usefixtures("interruptible_attempts")
@pytest.mark.parametrize("guarded", [False, True], ids=["unguarded", "in_atomic"])
def test_a_timeout_rolls_another_databases_manual_transaction_back_unless_a_block_holds_it(  # noqa: E501
    guarded,
):
    # As in 1.10.0: the attempt closes this thread's connections that no
    # atomic block holds, and a caller's uncommitted writes on them go too.
    result = mt.changes_metadata_then_runs_past_its_timeout.enqueue()
    worker = new_worker(task_timeout=0.2, task_timeout_grace=30)
    alt = connections["alt"]
    alt.set_autocommit(False)
    try:
        User.objects.using("alt").create(username="callers-write-on-alt")
        if guarded:
            with transaction.atomic(using="alt"):
                assert worker.run_once() is True
        else:
            assert worker.run_once() is True
        kept = (
            User.objects.using("alt").filter(username="callers-write-on-alt").exists()
        )
    finally:
        alt.rollback()
        alt.set_autocommit(True)
    assert kept is guarded
    done = row(result.id)
    assert (done["status"], done["attempts"]) == ("READY", 1)
    assert [e["exception_class_path"] for e in done["errors"]] == [
        "django_ox.exceptions.TaskTimeout"
    ]


@pytest.mark.django_db(transaction=True)
def test_execute_refuses_an_attempt_on_a_manual_connection():
    # A claim made by hand inside the manual transaction.
    result = mt.records_that_it_ran.enqueue()
    worker = new_worker()
    transaction.set_autocommit(False)
    try:
        claimed = worker.claim_one()
        assert claimed is not None
        with pytest.raises(TransactionManagementError, match=r"^execute\(\)"):
            worker.execute(claimed, inline=True)
    finally:
        end_the_manual_transaction()
    assert ran() == []
    assert state(result.id) == ("READY", 0, 0)


@pytest.mark.django_db(transaction=True)
def test_execute_refuses_a_claim_made_in_autocommit_once_autocommit_is_off():
    # The claim commits, then the connection leaves autocommit: the attempt
    # is refused, and the row keeps the lease it was granted, unsettled.
    result = mt.records_that_it_ran.enqueue()
    worker = new_worker()
    claimed = worker.claim_one()
    assert claimed is not None
    transaction.set_autocommit(False)
    try:
        with pytest.raises(TransactionManagementError, match=r"^execute\(\)"):
            worker.execute(claimed, inline=True)
    finally:
        end_the_manual_transaction()
    assert ran() == []
    held = row(result.id)
    assert (held["status"], held["attempts"], held["lease_epoch"]) == ("RUNNING", 1, 1)
    assert held["locked_by"] == worker.worker_id
    assert (claimed.pk, claimed.lease_epoch) in worker._unsettled


# -- an atomic block opened while autocommit was off ----------------------------

#: What the refusal says to do inside such a block, for the default database.
LEAVE_ADVICE = (
    "Leave the block, commit or roll back, then turn autocommit back on with "
    "transaction.set_autocommit(True). In a TestCase, set AUTOCOMMIT to True "
    "for that database. To share a transaction with the call, wrap it in "
    "transaction.atomic() with autocommit on."
)


def refused_in_such_a_block(caller):
    return (
        f"{caller} cannot run a task while the connection to database 'default' "
        f"is in an atomic block opened with autocommit off. {LEAVE_ADVICE}"
    )


def as_another_connection_reads(pk):
    """The row's state as a connection other than this thread's reads it."""
    seen = []
    mt.from_another_connection(
        lambda other: seen.append(
            OxTask.objects.using(other.alias)
            .values_list("status", "attempts", "lease_epoch")
            .get(pk=pk)
        )
    )
    return seen[0]


def put_a_wedged_connection_right():
    """
    A no-op unless a refusal regressed and a task closed the connection
    inside the block: Django then leaves it marked as inside an atomic block
    with no connection under it, refusing every statement. Its flags are put
    back so that the session can end and later tests get a connection.
    """
    if connection.in_atomic_block and not connection.atomic_blocks:
        connection.in_atomic_block = False
        connection.closed_in_transaction = False
        connection.needs_rollback = False
        connection.savepoint_ids = []
        connection.close()


@pytest.mark.django_db(transaction=True)
def test_an_atomic_block_opened_with_autocommit_off_is_refused_before_anything_is_claimed():  # noqa: E501
    # Run there, SQLite commits the claim and the outcome when the block's
    # savepoint is released, if nothing was written before the block, and
    # the caller's rollback cannot undo them. Refused, nothing is claimed.
    result = mt.records_that_it_ran.enqueue()
    refused = []
    transaction.set_autocommit(False)
    try:
        with transaction.atomic():
            assert connection.in_atomic_block and not connection.commit_on_exit
            with CaptureQueriesContext(connection) as sent:
                try:
                    new_worker().run_once()
                except TransactionManagementError as exc:
                    refused.append(str(exc))
    finally:
        put_a_wedged_connection_right()
        end_the_manual_transaction()
    # The caller rolled back, so another connection reads what committed.
    assert as_another_connection_reads(result.id) == ("READY", 0, 0)
    assert ran() == []
    assert refused == [refused_in_such_a_block("run_once()")]
    assert sent.captured_queries == []


@pytest.mark.django_db(transaction=True)
def test_a_task_that_would_close_its_connection_in_such_a_block_never_runs():
    # Run there, close_old_connections() closes the connection inside the
    # block, and the block's exit leaves it refusing every statement, the
    # caller's rollback() and set_autocommit(True) included. Refused, the
    # task never runs and the caller's connection still works.
    result = mt.closes_old_connections.enqueue()
    refused = []
    transaction.set_autocommit(False)
    try:
        driver = connection.connection
        with transaction.atomic():
            try:
                new_worker().run_once()
            except Error as exc:
                refused.append(str(exc))
        # What the caller does next: a statement on its connection.
        assert User.objects.count() == 0
        assert connection.connection is driver
    finally:
        put_a_wedged_connection_right()
        end_the_manual_transaction()
    assert ran() == []
    assert refused == [refused_in_such_a_block("run_once()")]
    assert connection.get_autocommit() is True
    assert state(result.id) == ("READY", 0, 0)


@pytest.mark.django_db(transaction=True)
def test_run_tasks_refuses_an_atomic_block_opened_with_autocommit_off():
    result = mt.records_that_it_ran.enqueue()
    transaction.set_autocommit(False)
    try:
        with (
            pytest.raises(TransactionManagementError) as refused,
            transaction.atomic(),
            CaptureQueriesContext(connection) as sent,
        ):
            run_tasks()
    finally:
        put_a_wedged_connection_right()
        end_the_manual_transaction()
    assert str(refused.value) == refused_in_such_a_block("run_tasks()")
    assert sent.captured_queries == []
    assert state(result.id) == ("READY", 0, 0)
    assert ran() == []


@pytest.mark.django_db(transaction=True)
def test_execute_refuses_an_atomic_block_opened_with_autocommit_off():
    result = mt.records_that_it_ran.enqueue()
    worker = new_worker()
    claimed = worker.claim_one()
    assert claimed is not None
    transaction.set_autocommit(False)
    try:
        with (
            pytest.raises(TransactionManagementError) as refused,
            transaction.atomic(),
            CaptureQueriesContext(connection) as sent,
        ):
            worker.execute(claimed, inline=True)
    finally:
        put_a_wedged_connection_right()
        end_the_manual_transaction()
    assert str(refused.value) == refused_in_such_a_block("execute()")
    assert sent.captured_queries == []
    assert ran() == []
    assert state(result.id) == ("RUNNING", 1, 1)
    assert (claimed.pk, claimed.lease_epoch) in worker._unsettled


@pytest.mark.django_db(transaction=True, databases=["default", "alt"])
def test_an_atomic_block_opened_with_autocommit_off_on_another_database_is_not_refused():  # noqa: E501
    # The block a TestCase holds on a database whose AUTOCOMMIT setting is
    # off, as in 1.10.0.
    result = mt.records_that_it_ran.enqueue()
    alt = connections["alt"]
    alt.set_autocommit(False)
    try:
        with transaction.atomic(using="alt"):
            assert alt.in_atomic_block and not alt.commit_on_exit
            assert new_worker().run_once() is True
    finally:
        alt.rollback()
        alt.set_autocommit(True)
    assert ran() == ["records_that_it_ran"]
    assert state(result.id) == ("SUCCESSFUL", 1, 1)


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("depth", [1, 2])
def test_an_atomic_block_opened_in_autocommit_is_not_refused(depth):
    # Django opens it as a real block, with commit_on_exit True at every
    # depth, and the claim and the outcome commit with the caller's block.
    result = mt.records_that_it_ran.enqueue()
    with transaction.atomic():
        if depth == 2:
            with transaction.atomic():
                assert connection.commit_on_exit
                assert new_worker().run_once() is True
        else:
            assert connection.commit_on_exit
            assert new_worker().run_once() is True
    assert ran() == ["records_that_it_ran"]
    assert state(result.id) == ("SUCCESSFUL", 1, 1)


@pytest.mark.django_db
def test_a_testcase_block_is_not_refused():
    # pytest-django opens a TestCase's blocks in autocommit.
    first = mt.records_that_it_ran.enqueue()
    second = mt.records_that_it_ran.enqueue()
    assert connection.in_atomic_block and connection.commit_on_exit
    assert new_worker().run_once() is True
    assert len(run_tasks()) == 1
    assert ran() == ["records_that_it_ran", "records_that_it_ran"]
    assert state(first.id) == ("SUCCESSFUL", 1, 1)
    assert state(second.id) == ("SUCCESSFUL", 1, 1)


# -- what the advice rests on: transaction.atomic(), opened in autocommit ---------


class _ClaimedAgainAfterATimeout(Worker):
    """
    Another claim of the row, made as the attempt records its timeout: on
    this thread's connection, and on PostgreSQL and MySQL from a connection
    of its own as well. Either is granted the row only if the attempt's claim
    is gone.
    """

    def _handle_failure(self, db_task, exc, duration_ms, *, release=False):
        if not release and isinstance(exc, TaskTimeout):
            rival = new_worker()
            self.rival_here = rival.claim_one()
            self.rival_elsewhere = None
            if connection.vendor != "sqlite":
                self.rival_elsewhere = mt.rival_claims_from_another_thread(rival)
        return super()._handle_failure(db_task, exc, duration_ms, release=release)


@pytest.mark.django_db(transaction=True)
@pytest.mark.usefixtures("interruptible_attempts")
def test_a_timeout_in_an_atomic_caller_ends_nothing_and_lets_no_rival_claim(caplog):
    caplog.set_level(logging.WARNING, logger="django_ox")
    result = mt.changes_metadata_then_runs_past_its_timeout.using(
        metadata={"total": 1}
    ).enqueue()
    worker = _ClaimedAgainAfterATimeout(
        backoff_initial=0, poll_interval=0.05, task_timeout=0.2, task_timeout_grace=30
    )
    with transaction.atomic():
        User.objects.create(username="callers-own-write")
        driver = connection.connection
        assert worker.run_once() is True
        # Still the caller's block, on the caller's connection.
        assert connection.connection is driver
        assert connection.in_atomic_block

    assert worker.rival_here is None
    assert worker.rival_elsewhere is None
    done = row(result.id)
    assert (done["status"], done["attempts"], done["lease_epoch"]) == ("READY", 1, 1)
    assert done["locked_by"] is None
    assert done["metadata"] == {"total": 1, "progress": "half"}
    assert [e["exception_class_path"] for e in done["errors"]] == [
        "django_ox.exceptions.TaskTimeout"
    ]
    assert User.objects.filter(username="callers-own-write").exists()
    assert events(caplog, "task_lease_lost") == []
    assert len(events(caplog, "task_retrying")) == 1


def assert_the_thread_has_a_working_connection():
    assert not connection.in_atomic_block
    assert connection.get_autocommit() is True
    assert User.objects.count() == 0


@needs_an_aborted_transaction
@pytest.mark.django_db(transaction=True)
def test_an_aborted_statement_in_an_atomic_caller_reaches_the_caller(caplog):
    caplog.set_level(logging.WARNING, logger="django_ox")
    result = mt.catches_a_statement_the_database_refuses.enqueue()
    with pytest.raises(Error, match="aborted"), transaction.atomic():
        User.objects.create(username="callers-own-write")
        new_worker().run_once()
    # The caller's block rolled back, the claim with it.
    assert state(result.id) == ("READY", 0, 0)
    assert_the_thread_has_a_working_connection()
    assert events(caplog, "task_lease_lost") == []


METADATA_FAILURES = [
    pytest.param(
        "changes_metadata_then_catches_a_refused_statement",
        marks=needs_an_aborted_transaction,
    ),
    pytest.param(
        "changes_metadata_then_raises_after_a_refused_statement",
        marks=needs_an_aborted_transaction,
    ),
    pytest.param("changes_metadata_then_loses_its_connection", marks=needs_a_server),
]


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("path", METADATA_FAILURES)
def test_after_a_failed_metadata_save_an_atomic_callers_connection_still_works(
    path, caplog
):
    # The save at the end of the attempt fails on the aborted transaction or
    # the ended session, the outcome write after it fails, and run_once()
    # raises. Once the caller's block exits, the thread's connection works.
    caplog.set_level(logging.WARNING, logger="django_ox")
    result = getattr(mt, path).using(metadata={"total": 1}).enqueue()
    with pytest.raises(Error), transaction.atomic():
        User.objects.create(username="callers-own-write")
        new_worker().run_once()
    assert ran() == [path]
    assert_the_thread_has_a_working_connection()
    assert state(result.id) == ("READY", 0, 0)
    assert row(result.id)["metadata"] == {"total": 1}
    assert len(events(caplog, "task_metadata_unsaved")) == 1


@pytest.mark.django_db(transaction=True)
def test_a_task_that_closes_its_atomic_callers_connection_writes_nothing_on_the_next_claim(  # noqa: E501
    caplog,
):
    caplog.set_level(logging.WARNING, logger="django_ox")
    STATE["closed"] = threading.Event()
    STATE["claimed_elsewhere"] = threading.Event()
    result = mt.closes_its_callers_connection_then_saves.using(
        metadata={"total": 1}
    ).enqueue()
    first, second = new_worker(), new_worker()
    claimed = []

    def claim_once_it_is_closed():
        try:
            assert STATE["closed"].wait(30)
            claimed.append(mt.rival_claims_from_another_thread(second))
        finally:
            STATE["claimed_elsewhere"].set()

    thread = threading.Thread(target=claim_once_it_is_closed)
    thread.start()
    try:
        with pytest.raises(Error), transaction.atomic():
            first.run_once()
    finally:
        thread.join(60)
    assert not thread.is_alive()

    # The close rolled the claim back, and the next claim of the row was
    # granted the same epoch; the first attempt wrote nothing over it.
    (other,) = claimed
    assert other is not None
    assert other.lease_epoch == 1
    held = row(result.id)
    assert (held["status"], held["lease_epoch"], held["locked_by"]) == (
        "RUNNING",
        1,
        second.worker_id,
    )
    assert held["metadata"] == {"total": 1}
    assert_the_thread_has_a_working_connection()

    # The second worker runs the attempt it was granted, and its outcome lands.
    STATE["closed"] = threading.Event()
    second.execute(other)
    done = row(result.id)
    assert done["status"] == "SUCCESSFUL"
    assert done["metadata"] == {"total": 1, "by": "first"}
    assert events(caplog, "task_lease_lost") == []
