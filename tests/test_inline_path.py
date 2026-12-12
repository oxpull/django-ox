"""
`run_once()` runs a task on the caller's own thread.

It has no underscore and a plain docstring, so callers read it as public. Two
things follow that the pool path gets for free: the lease has to be renewed
while the task runs, and an exception aimed at the caller's process has to
reach the caller rather than being filed against the task.
"""

import threading
import time

import pytest
from django.db import connection, connections, transaction
from django.db.transaction import TransactionManagementError

from django_ox.models import OxTask
from django_ox.worker import Worker

from . import tasks
from .conftest import wait_for

pytestmark = pytest.mark.django_db


@pytest.fixture
def worker(settings):
    settings.TASKS = {
        "default": {
            "BACKEND": "django_ox.backend.OxBackend",
            "QUEUES": ["default"],
            "OPTIONS": {},
        }
    }
    return Worker(backoff_initial=0, lock_timeout=1)


class TestTheLeaseIsRenewedInline:
    @pytest.mark.django_db(transaction=True)
    def test_a_task_outliving_the_lock_timeout_is_not_reaped(self, worker, settings):
        # Transactional: the reaper runs on its own thread with its own
        # connection, so it cannot see a claim this test has not committed,
        # and the whole scenario would pass for the wrong reason.
        # Sleeps past the one-second lock timeout. Only run() ever started the
        # renewal thread, so nothing refreshed this lease and a reaper handed
        # the task to somebody else while this call was still inside it.
        result = tasks.slow.enqueue(2.0)

        reclaimed = []

        def reap_while_it_runs():
            reaper = Worker(backoff_initial=0, lock_timeout=1)
            deadline = time.monotonic() + 3
            try:
                while time.monotonic() < deadline:
                    reclaimed.append(reaper.reap())
                    time.sleep(0.2)
            finally:
                # Given back: on a pooled database, a thread that ends holding
                # its connection keeps it out of this process's pool for good.
                connections.close_all()

        reaper_thread = threading.Thread(target=reap_while_it_runs, daemon=True)
        reaper_thread.start()
        assert worker.run_once() is True
        reaper_thread.join(timeout=5)

        assert sum(reclaimed) == 0, (
            "a task running inline was reclaimed mid-flight and would run a "
            "second time on another worker"
        )
        assert OxTask.objects.get(id=result.id).status == OxTask.Status.SUCCESSFUL

    def test_the_renewal_thread_does_not_outlive_the_call(self, worker):
        tasks.add.enqueue(1, 2)
        before = {t.name for t in threading.enumerate()}
        assert worker.run_once() is True
        after = {t.name for t in threading.enumerate()}
        assert not (after - before), f"threads left behind: {after - before}"


def renewal_loops(monkeypatch):
    """Count the renewal loops run_once() starts, running each as it would."""
    started = []
    loop = Worker._renewal_loop

    def counted(self, stop):
        started.append(threading.current_thread().name)
        return loop(self, stop)

    monkeypatch.setattr(Worker, "_renewal_loop", counted)
    return started


class TestRenewalInsideTheCallersTransaction:
    """
    Inside an atomic block on the worker's database the claim is the
    caller's uncommitted write: no other connection can see or take the row
    before the caller commits, and the outcome is written in the same
    transaction. A renewal from another connection protects nothing there,
    and on SQLite and MySQL it waits on the caller's lock.
    """

    @pytest.mark.django_db(transaction=True)
    def test_no_renewal_thread_is_started_inside_an_atomic_block(
        self, worker, monkeypatch
    ):
        started = renewal_loops(monkeypatch)
        result = tasks.add.enqueue(1, 2)
        with transaction.atomic():
            assert worker.run_once() is True
            assert OxTask.objects.get(id=result.id).status == OxTask.Status.SUCCESSFUL
        assert started == []
        assert OxTask.objects.get(id=result.id).status == OxTask.Status.SUCCESSFUL

    @pytest.mark.django_db(transaction=True)
    def test_a_task_outliving_the_renew_interval_returns_when_it_ends(
        self, monkeypatch
    ):
        # renew_interval is 0.5 s, so the task outlives it twice. A renewal
        # thread waiting on the caller's lock held the return up until the
        # join gave up, renew_interval + 5 s after the task ended.
        started = renewal_loops(monkeypatch)
        worker = Worker(backoff_initial=0, lock_timeout=1.5)
        result = tasks.slow.enqueue(1.2)
        with transaction.atomic():
            began = time.monotonic()
            assert worker.run_once() is True
            took = time.monotonic() - began
        assert started == []
        assert took < 1.2 + 3.0, f"run_once() took {took:.2f}s for a 1.2 s task"
        assert OxTask.objects.get(id=result.id).status == OxTask.Status.SUCCESSFUL

    @pytest.mark.django_db(transaction=True)
    def test_a_rolled_back_block_takes_the_claim_and_the_outcome_with_it(self, worker):
        result = tasks.add.enqueue(1, 2)
        with pytest.raises(RuntimeError, match="undo"), transaction.atomic():
            assert worker.run_once() is True
            raise RuntimeError("undo")
        row = OxTask.objects.get(id=result.id)
        assert row.status == OxTask.Status.READY
        assert row.locked_by in ("", None)

    @pytest.mark.django_db(transaction=True)
    def test_renewal_still_runs_in_autocommit(self, worker, monkeypatch):
        started = renewal_loops(monkeypatch)
        tasks.add.enqueue(1, 2)
        assert worker.run_once() is True
        assert started == ["ox-renew-inline"]

    @pytest.mark.django_db(transaction=True)
    def test_run_once_with_autocommit_off_starts_no_renewal(self, worker, monkeypatch):
        # Out of autocommit with no atomic block, run_once() is refused before
        # it claims, so there is no lease to renew and no renewal is started.
        started = renewal_loops(monkeypatch)
        result = tasks.add.enqueue(1, 2)
        transaction.set_autocommit(False)
        try:
            with pytest.raises(TransactionManagementError, match="out of autocommit"):
                worker.run_once()
        finally:
            transaction.rollback()
            transaction.set_autocommit(True)
        assert started == []
        row = OxTask.objects.get(id=result.id)
        assert (row.status, row.attempts, row.lease_epoch) == (
            OxTask.Status.READY,
            0,
            0,
        )

    @pytest.mark.django_db(transaction=True, databases=["default", "alt"])
    def test_an_atomic_block_on_another_database_keeps_renewal(
        self, worker, monkeypatch
    ):
        # The claim autocommits on the worker's database whatever the caller
        # holds elsewhere, so its lease is visible and is renewed.
        started = renewal_loops(monkeypatch)
        tasks.add.enqueue(1, 2)
        with transaction.atomic(using="alt"):
            assert worker.run_once() is True
        assert started == ["ox-renew-inline"]

    @pytest.mark.django_db(transaction=True, databases=["default", "alt"])
    def test_the_workers_own_database_decides_when_the_router_moves_it(
        self, settings, monkeypatch
    ):
        # The worker's database is alt: a block there holds the claim, and a
        # block on default does not, so only the second one keeps renewal.
        settings.TASKS = {
            "default": {
                "BACKEND": "django_ox.backend.OxBackend",
                "QUEUES": ["default"],
                "OPTIONS": {},
            }
        }
        settings.DATABASE_ROUTERS = [ToAlt()]
        started = renewal_loops(monkeypatch)
        worker = Worker(backoff_initial=0, lock_timeout=1)
        assert worker._db_alias == "alt"
        tasks.add.enqueue(1, 2)
        with transaction.atomic(using="alt"):
            assert worker.run_once() is True
        assert started == []
        tasks.add.enqueue(3, 4)
        with transaction.atomic(using="default"):
            assert worker.run_once() is True
        assert started == ["ox-renew-inline"]


#: How long a thread here is waited for. Far past what a loaded machine needs.
LIMIT = 60.0


class TestTwoCallsAtOnceOnOneWorker:
    """
    Two threads share one Worker and call run_once() at the same time, as
    request threads sharing a module-level Worker do, and one of the calls
    is inside its caller's transaction. That call starts no renewal thread,
    but its row is in flight on the Worker like any other, uncommitted and
    locked by the caller's transaction. The other call renews its own lease
    on a thread and a connection of its own, and nothing the first holds may
    keep that renewal from landing.
    """

    @pytest.mark.skipif(
        connection.vendor == "sqlite",
        reason="SQLite has one writer: while one call's transaction is open, "
        "every other connection's write waits for it, whoever shares a Worker",
    )
    @pytest.mark.django_db(transaction=True)
    @pytest.mark.parametrize("inside", ["first", "second"])
    def test_a_call_inside_an_atomic_block_does_not_stop_the_others_renewal(
        self, settings, inside
    ):
        settings.TASKS = {
            "default": {
                "BACKEND": "django_ox.backend.OxBackend",
                "QUEUES": ["default"],
                "OPTIONS": {},
            }
        }
        # A lease far longer than the test, so none expires and only renewal
        # moves locked_at; an interval short enough to see several land.
        worker = Worker(backoff_initial=0, lock_timeout=60, renew_interval=0.05)
        labels = ["inside", "outside"] if inside == "first" else ["outside", "inside"]
        began = tasks.STATE["hold_began"] = {
            label: threading.Event() for label in labels
        }
        release = tasks.STATE["hold_release"] = {
            label: threading.Event() for label in labels
        }
        # The higher priority is claimed first, so each call claims the task
        # that carries its own label.
        rows = {
            label: tasks.hold.using(priority=priority).enqueue(label).id
            for label, priority in zip(labels, (2, 1), strict=True)
        }
        returned = {}

        def call(label):
            try:
                if label == "inside":
                    with transaction.atomic():
                        returned[label] = worker.run_once()
                else:
                    returned[label] = worker.run_once()
            except BaseException as exc:
                returned[label] = exc
            finally:
                connections.close_all()

        def locked_at():
            return OxTask.objects.get(id=rows["outside"]).locked_at

        threads = {
            label: threading.Thread(target=call, args=(label,), daemon=True)
            for label in labels
        }
        landed = 0
        try:
            for label in labels:
                threads[label].start()
                assert began[label].wait(LIMIT), f"the {label} call never began"
            # Both rows are in flight now. A renewal already under way when
            # the second one joined can land once more without naming it, so
            # only the second landing after this proves a renewal that had
            # both rows to renew.
            for _ in range(2):
                seen = locked_at()
                if not wait_for(lambda seen=seen: locked_at() > seen):
                    break
                landed += 1
        finally:
            # Release the call inside the transaction first so cleanup can finish
            # even if a renewal regression makes other writes wait on its lock.
            for label in ("inside", "outside"):
                release[label].set()
                threads[label].join(LIMIT)

        assert landed == 2, (
            "the call outside a transaction stopped having its lease renewed "
            "while the other call's transaction was open"
        )
        assert returned == {"inside": True, "outside": True}
        assert sorted(tasks.STATE["order"]) == ["inside", "outside"]
        for label in labels:
            row = OxTask.objects.get(id=rows[label])
            assert (row.status, row.attempts, row.lease_epoch) == (
                OxTask.Status.SUCCESSFUL,
                1,
                1,
            ), label


class TestAnExceptionAimedAtTheProcess:
    @pytest.mark.parametrize("aimed", [KeyboardInterrupt, SystemExit])
    def test_it_reaches_the_caller_inline(self, worker, monkeypatch, aimed):
        tasks.add.enqueue(1, 2)
        claimed = worker.claim_one()
        assert claimed is not None

        def boom(*args, **kwargs):
            raise aimed("aimed at the process")

        monkeypatch.setattr(tasks.add.func, "__call__", boom, raising=False)
        monkeypatch.setattr(type(tasks.add), "call", boom)
        with pytest.raises(aimed):
            worker.execute(claimed, inline=True)

    @pytest.mark.parametrize("aimed", [KeyboardInterrupt, SystemExit])
    def test_it_stays_a_failed_attempt_on_the_pool(self, worker, monkeypatch, aimed):
        # One task calling sys.exit() must not be able to stop a fleet, and
        # raising out of a pool thread would end only that thread anyway.
        result = tasks.add.enqueue(1, 2)
        claimed = worker.claim_one()
        assert claimed is not None

        def boom(*args, **kwargs):
            raise aimed("aimed at the process")

        monkeypatch.setattr(type(tasks.add), "call", boom)
        worker.execute(claimed)
        row = OxTask.objects.get(id=result.id)
        assert row.status in (OxTask.Status.READY, OxTask.Status.FAILED)


class ToAlt:
    """Sends django_ox's models, and so the worker, to the alt database."""

    def db_for_read(self, model, **hints):
        return "alt" if model._meta.app_label == "django_ox" else None

    def db_for_write(self, model, **hints):
        return "alt" if model._meta.app_label == "django_ox" else None
