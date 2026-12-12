import asyncio
import copy
import ctypes
import dataclasses
import functools
import inspect
import json
import logging
import math
import os
import selectors
import socket
import sys
import threading
import time
import uuid
import weakref
from collections.abc import Callable, Coroutine, Generator, Iterator, Mapping
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from contextlib import (
    AbstractContextManager,
    ExitStack,
    closing,
    contextmanager,
    nullcontext,
    suppress,
)
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from inspect import iscoroutinefunction
from threading import Barrier, BrokenBarrierError, Condition, Event, Lock, Thread
from traceback import format_exception
from typing import Any, cast

from asgiref.sync import async_to_sync
from django.conf import settings
from django.core.exceptions import ImproperlyConfigured
from django.db import (
    DEFAULT_DB_ALIAS,
    DatabaseError,
    Error,
    IntegrityError,
    InterfaceError,
    OperationalError,
    close_old_connections,
    connections,
    router,
    transaction,
)
from django.db.backends.signals import connection_created
from django.db.models import (
    BooleanField,
    CharField,
    DateTimeField,
    ExpressionWrapper,
    F,
    Func,
    JSONField,
    Q,
    QuerySet,
)
from django.db.models.expressions import Combinable, CombinedExpression
from django.db.models.functions import Now
from django.db.models.lookups import IsNull
from django.utils import timezone
from django.utils.crypto import get_random_string
from django.utils.module_loading import import_string

from django_ox.compat import (
    DEFAULT_TASK_BACKEND_ALIAS,
    Task,
    TaskResult,
    normalize_json,
    task_backends,
    task_finished,
    task_started,
)

from ._stored_read import TickRead, earliest_tick, latest_ticks, newest_tick_pk
from .backend import OxBackend
from .exceptions import TaskAbandoned, TaskLeaseLost, TaskTimeout
from .heartbeat import HeartbeatFile
from .metadata import (
    CleanMetadata,
    OxTaskContext,
    OxTaskResult,
    bind_context,
    clean_metadata,
    is_too_large,
    stored_metadata,
)
from .models import OxScheduleTick, OxTask
from .schedules import (
    STORED_KEY_PREFIX,
    Schedule,
    lock_contention,
    schedule_name_collisions,
    schedule_source_from_options,
)
from .tasks import BackoffCallback, task_policy
from .timeouts import (
    MAX_SECONDS,
    RECYCLE_EXIT_CODE,
    _deadline,
    _deadline_monotonic,
    _seconds,
    task_timeouts_from_options,
)

logger = logging.getLogger("django_ox")

# Candidates fetched per claim pass on the optimistic (non SKIP LOCKED) path;
# bounds retries when racing other workers for the head of the queue.
CLAIM_BATCH_SIZE = 5

# The annotation that names the metadata column in the compare-and-set
# claim's candidate read without reading what it holds; _metadata_probe and
# Worker._ready_queryset say why.
METADATA_PROBE = "ox_metadata_probe"

# The watchdog thread exits after this long with nothing to watch, and is
# started again by the next attempt that has a timeout.
WATCHDOG_IDLE = 1.0

# How often the drain re-checks, while recycling, whether the tasks still in
# flight are all stuck threads it must not wait for.
RECYCLE_DRAIN_POLL = 0.25

# The longest the watchdog sleeps in one go. A condition wait takes at most
# the platform's limit (about 49 days on Windows, and the end of time_t
# elsewhere); a deadline years out is waited for in steps of this.
WATCHDOG_MAX_WAIT = 3600.0

# On a pooled PostgreSQL database, the longest lease renewal and the watchdog
# wait to open a connection of their own. Renewal also waits no longer than
# its interval, and a shorter connect_timeout in OPTIONS shortens both. On
# PostgreSQL, pooled or not, it is also the whole of the look a stopping
# worker makes for a claim that raised, connecting and every reply included.
OWN_CONNECTION_DEADLINE = 5.0

# On MySQL, the connect, read and write timeouts of the connection that look
# opens, in whole seconds, as mysqlclient takes them. Each bounds one operation
# rather than the look, and mysqlclient may retry a read that timed out.
MYSQL_RECOVERY_TIMEOUT = 5

# How long they wait for a connection from Django's pool instead, when their
# own cannot be had in time. A connection the pool has spare is handed over
# at once; waiting any longer would queue them behind the task threads, which
# is the starvation their own connection is there to avoid.
POOL_FALLBACK_WAIT = 0.1

# psycopg_pool refuses a checkout whose timeout is zero or less before it
# looks for an idle connection, so no checkout asks for less than this.
POOL_SHORTEST_WAIT = 0.001

# libpq reads a connect_timeout below this as this, and psycopg does too
# from 3.2.
LIBPQ_MIN_CONNECT_TIMEOUT = 2

# Waits between the tries of an outcome write whose connect was refused, a
# host out of ephemeral ports or a database at its connection limit. Such a
# write finds no connection open and none lost, and a refusal like that clears
# in milliseconds to seconds as other sockets close, so it earns these short,
# doubling waits. The total is also held to a tenth of the lease, so the lease
# the write is fenced by is never the thing it waits out.
OUTCOME_CONNECT_RETRY_DELAYS = (0.05, 0.1, 0.2, 0.4, 0.8, 1.6)

# While lease renewal can get no connection at all, it says so at most this
# often, with the number of renewals missed since it last did.
MISSED_RENEWAL_REPORT_INTERVAL = 30.0

# While one schedule keeps failing to dispatch, or dispatch passes keep being
# abandoned, the worker says so with a traceback the first time and after
# that at most this often, with the number of failures since it last did.
DISPATCH_FAILURE_REPORT_INTERVAL = 60.0

# The most rows a look for a claim that raised names in one read. SQLite
# before 3.32 refuses a statement with more than 999 parameters.
RECOVERY_READ_CHUNK = 500

# The task path of the attempt Worker.execute() is running in this context, or
# None outside one. django_ox.testing.run_tasks() reads it to refuse a drain
# started from inside a task. A context variable rather than a thread-local or
# an attribute of the worker: an async task's coroutine runs where asgiref
# puts it, with the caller's context copied across, and a task can reach code
# that builds a worker of its own.
_executing: ContextVar[str | None] = ContextVar("django_ox_executing", default=None)

# Every Worker alive in this process, for _reinitialize_forked_workers. Weak,
# so the registry never keeps a Worker alive: run_tasks() builds one per call.
_live_workers: "weakref.WeakSet[Worker]" = weakref.WeakSet()

# The lock Worker._in_own_process takes, one per process, keyed by pid. A
# lock a child inherits may be held by a thread of the parent's that the
# child does not have, so a process only ever takes the one under its own.
_reidentifying: dict[int, Lock] = {}


def _reinitialize_forked_workers() -> None:
    """
    In the child of an os.fork(), give every Worker the fork copied a new
    identity and state of its own: Worker._after_fork_in_child.

    A Worker built before a fork is in both processes afterwards, as with a
    module-level Worker in a web server that forks after importing the
    application, or a launcher that forks a Worker it has built. Both copies
    would claim under one worker id with bookkeeping of their own, and a
    look for a claim that raised in one would take the other's executing
    row for its own and release it. Registered once, at import, for every
    Worker in the process, rather than per instance.

    A fork that runs no at-fork hook, as uWSGI's does by default, is caught
    later, by Worker._in_own_process, before the child's copy claims, looks
    or runs its loop.
    """
    for worker in list(_live_workers):
        worker._after_fork_in_child()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_reinitialize_forked_workers)


def _load_async_exc_injector() -> Callable[[int], None] | None:
    """
    The C API call that raises an exception inside another thread, or None
    where the interpreter has no such call (PyPy).

    PyThreadState_SetAsyncExc takes an exception class, not an instance,
    and the target thread raises it at its next bytecode boundary. It
    cannot reach a thread that is inside a C call, which is what the grace
    backstop is for. ctypes.pythonapi holds the GIL across the call, which
    the call requires.
    """
    try:
        set_async_exc = ctypes.pythonapi.PyThreadState_SetAsyncExc
    except (AttributeError, OSError):
        return None

    def inject(thread_id: int) -> None:
        modified = set_async_exc(
            ctypes.c_ulong(thread_id), ctypes.py_object(TaskTimeout)
        )
        if modified > 1:
            # More than one thread state matched, which the C API says must
            # be undone; it cannot happen for a live thread's own ident.
            set_async_exc(ctypes.c_ulong(thread_id), ctypes.c_void_p(None))

    return inject


_inject_async_exc = _load_async_exc_injector()

# sys.monitoring has six tool slots (PEP 669); get_tool() rejects any other id.
_MONITORING_TOOL_IDS = range(6)


def _active_tracer() -> str | None:
    """
    How the calling thread is being watched, or None if it is not.

    Coverage measurement and debuggers install a callback that the
    interpreter runs between one bytecode and the next, and those callbacks
    hold locks of their own. An exception raised inside the thread can land
    in one of them, so a thread being watched is not one this worker raises
    an exception inside.

    Two mechanisms, both of which count, and the answer names the mechanism
    rather than the tool. The trace hook is per thread, and ``sys.gettrace``
    is what that thread was started with (``threading`` installs its default
    hook as the new thread's own) or has set since; it does not say who
    installed it. ``sys.monitoring`` is a separate, process-wide registry
    that carries the tool's own name, and coverage measurement uses it in
    preference to the trace hook where the interpreter supports it, so a
    thread with no trace hook can still be watched through a registered tool
    id.

    A registered tool id with no events enabled is watching nothing:
    reserving an id runs no callback and takes no lock, so this asks about
    the events rather than the reservation. A tool that enables events on
    individual code objects and none globally is the shape this does not
    see; nothing in the standard library enumerates those without the code
    object to ask about.

    ``sys.setprofile`` is deliberately not consulted. A profile hook runs on
    call and return rather than between one bytecode and the next, sampling
    profilers used in production install one, and degrading every production
    worker's timeouts for it would cost more than it protects.
    """
    if sys.gettrace() is not None:
        return "sys.settrace"
    for tool_id in _MONITORING_TOOL_IDS:
        name = sys.monitoring.get_tool(tool_id)
        if name is not None and sys.monitoring.get_events(tool_id):
            return f"sys.monitoring ({name})"
    return None


def _flush_pending_async_exc() -> None:
    """
    Give a pending injected exception a place to land.

    An injection is delivered at the target thread's next eval-breaker
    check, which every call into a C function is. Calling this right after
    an attempt is deregistered makes the exception surface here, inside the
    caller's handler, rather than in whatever bookkeeping came next.
    """
    time.monotonic()


def _timeout_in(exc: BaseException) -> TaskTimeout | None:
    """
    The TaskTimeout this exception is, or the one it was raised while
    handling, following the chain Python's traceback would print. A cleanup
    that fails while the task unwinds from its timeout (Django's own
    atomic() exit, for one, when the delivery landed inside the driver)
    replaces the TaskTimeout with its own exception; the attempt still
    timed out. ``raise ... from None`` breaks the chain, and with it this
    classification, on purpose.
    """
    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen:
        if isinstance(current, TaskTimeout):
            return current
        seen.add(id(current))
        if current.__cause__ is not None:
            current = current.__cause__
        elif current.__suppress_context__:
            current = None
        else:
            current = current.__context__
    return None


class _NotAdmitted(Exception):
    """
    Raised inside the dispatch transaction to roll it back.

    Not an error anyone sees: it is how a schedule that changed between
    being read and being acted on, or a tick from before the schedule's
    anchor, undoes a tick row that has already been written. Django rolls
    an atomic block back on any exception, which is the shortest way out
    of a write already made.
    """


class _TickUnreadable(Exception):
    """
    Raised inside the dispatch transaction when the earliest tick a first
    sighting is decided by holds a value that does not read.

    Like _NotAdmitted, a way out of a tick row already written: the
    schedule's transaction rolls back, candidate tick and latch with it,
    and the pass goes on to the next schedule. Carries the read, for the
    report.
    """

    def __init__(self, read: TickRead) -> None:
        super().__init__(read.reason)
        self.read = read


def _stored_pk(key: str) -> int | None:
    """The row id in a stored schedule's dispatch key; None for a settings schedule."""
    if not key.startswith(STORED_KEY_PREFIX):
        return None
    digits = key[len(STORED_KEY_PREFIX) :]
    return int(digits) if digits.isdecimal() else None


def _latch_instant() -> datetime:
    """
    The fixed instant a first-sighting latch row is written at.

    Before any tick a schedule can be due at, so the latch never collides
    with this pass's own tick row and never falls inside the bounded tick
    read, and inside every supported database's datetime range. Not the
    epoch: an interval trigger counts from the epoch, so an interval
    longer than the time since it puts a schedule's first tick exactly
    there, and a latch at the same instant lost the unique index to the
    tick row on every pass. A cron trigger looks back nine years at most,
    and an interval tick is at or after the epoch in the project's zone.
    Naive or aware to match USE_TZ, as every other tick is.
    """
    instant = datetime(1900, 1, 1)
    return instant.replace(tzinfo=UTC) if settings.USE_TZ else instant


def _lost_the_race(exc: IntegrityError) -> bool:
    """
    Is this the tick INSERT refused by the unique constraint, and nothing else?

    Asked only of an IntegrityError raised before this pass's tick row is
    in, where the tick INSERT is the only statement that can meet a unique
    constraint. Losing the race for a tick is a duplicate key and nothing
    else: PostgreSQL's unique_violation (23505), MySQL's duplicate entry
    (1062, or 1586 where the message names the key), SQLite's UNIQUE
    constraint message, Oracle's ORA-00001. Any other integrity failure on
    the INSERT is a fault, and read as a lost race it would be retried
    silently forever.
    """
    cause = exc.__cause__
    # Not "any SQLSTATE but 23505 is something else": PyMySQL sets one too,
    # the class-wide 23000 that every MySQL integrity error shares.
    sqlstate = getattr(cause, "sqlstate", None) or getattr(cause, "pgcode", None)
    if sqlstate == "23505":
        return True
    if exc.args and exc.args[0] in (1062, 1586):
        return True
    message = str(exc)
    return "UNIQUE constraint failed" in message or "ORA-00001" in message


@dataclass(slots=True)
class _Failing:
    """One run of consecutive dispatch failures, as _DispatchReport counts it."""

    #: Failures in this run, the first included.
    failures: int
    #: Failures since the last line about them.
    unreported: int
    #: When the last line was written, on the report's clock.
    reported_at: float


class _DispatchReport:
    """
    What a worker logs about schedule dispatch failing: once in full, then
    in summary, then once when it recovers.

    Execution is not throttled, only the reporting. A schedule the database
    rejects is tried again on every dispatch pass, about once a second, and
    fails the same way each time; a traceback per attempt is some 6 KB per
    worker per second of byte-identical text, enough to crowd out every
    other report in the log.

    Per schedule, keyed on this worker, its database alias and the
    schedule's dispatch key, which for a stored row is its primary key and
    survives a rename. The first failure is `schedule_dispatch_error` at
    ERROR with the traceback. Later ones are counted, and at most every
    DISPATCH_FAILURE_REPORT_INTERVAL seconds the same event is logged again
    without a traceback, carrying how many were suppressed and the class of
    the latest. The next successful dispatch of that schedule on this worker
    is one `schedule_dispatch_recovered` line with the total. No event
    carries the schedule's arguments, which are what the database refused
    and can be anything a person typed; only the first traceback carries
    the database's own message, which on PostgreSQL can quote part of the
    refused value.

    Per schedule as well, and apart from those, `schedule_tick_unreadable`
    for a schedule skipped because its tick history holds a value that
    does not read: in full once, then in summary, then
    `schedule_tick_readable` on the first pass that reads it again. It is
    not a dispatch that failed, and reported as one it would end in a
    recovery only when the schedule next commits a tick.

    Per pass, the same shape for `schedule_dispatch_failed`, kept apart by
    what abandoned the pass: the database, or an exception nothing
    expected. The first abandoned pass of each is reported with its
    traceback, and the passes after it are counted into a summary at most
    every interval. A completed pass ends the run with one
    `schedule_dispatch_resumed`, so the next outage is reported in full.

    The state is bounded by the schedules that exist: `retain` forgets a
    schedule that is no longer among them. A stored row that is paused
    still exists, so a run of failures outlives the pause: resumed and
    still refused, it goes on counting without a second first report;
    repaired while paused, its next dispatch is the recovery. A deleted
    row is forgotten without an event, and so is a schedule that any
    other source stops answering, since only the stored source can say
    what exists beyond its answer. `clock` is time.monotonic outside
    tests.
    """

    def __init__(
        self,
        worker_id: str,
        db_alias: str,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.worker_id = worker_id
        self.db_alias = db_alias
        self.clock = clock
        self._schedules: dict[str, _Failing] = {}
        self._unreadable: dict[str, _Failing] = {}
        self._passes: dict[str, _Failing] = {}

    def retain(self, keys: set[str]) -> None:
        """Forget every failing or skipped schedule whose key is not in `keys`."""
        for state in (self._schedules, self._unreadable):
            for key in [k for k in state if k not in keys]:
                del state[key]

    def schedule_failed(self, schedule: Schedule, exc: BaseException) -> None:
        """One schedule's dispatch failed and the pass goes on without it."""
        now = self.clock()
        state = self._schedules.get(schedule.key)
        # Each record's extra is a literal dict, so the docs test's scan of
        # emitted keys can read every key it carries.
        if state is None:
            self._schedules[schedule.key] = _Failing(1, 0, now)
            logger.error(
                "Schedule %s could not be dispatched this pass",
                schedule.name,
                exc_info=exc,
                extra={
                    "event": "schedule_dispatch_error",
                    "schedule": schedule.name,
                    "worker_id": self.worker_id,
                    "database": self.db_alias,
                    "error": type(exc).__name__,
                    "failures": 1,
                    "suppressed": 0,
                },
            )
            return
        state.failures += 1
        state.unreported += 1
        if now - state.reported_at < DISPATCH_FAILURE_REPORT_INTERVAL:
            return
        logger.error(
            "Schedule %s still cannot be dispatched: %d more failure(s) since "
            "it was last reported, latest error %s",
            schedule.name,
            state.unreported,
            type(exc).__name__,
            extra={
                "event": "schedule_dispatch_error",
                "schedule": schedule.name,
                "worker_id": self.worker_id,
                "database": self.db_alias,
                "error": type(exc).__name__,
                "failures": state.failures,
                "suppressed": state.unreported,
            },
        )
        state.reported_at = now
        state.unreported = 0

    def schedule_dispatched(self, schedule: Schedule) -> None:
        """A schedule's tick committed; if it had been failing, say it is back."""
        state = self._schedules.pop(schedule.key, None)
        if state is None:
            return
        logger.info(
            "Schedule %s dispatched again after %d failed attempt(s)",
            schedule.name,
            state.failures,
            extra={
                "event": "schedule_dispatch_recovered",
                "schedule": schedule.name,
                "worker_id": self.worker_id,
                "database": self.db_alias,
                "failures": state.failures,
            },
        )

    def tick_unreadable(
        self,
        schedule: Schedule,
        read: TickRead,
        phase: str,
        tick_pk: Callable[[], int | None] | None = None,
    ) -> None:
        """
        One schedule was skipped because a tick of its history did not read.

        `phase` is the read that met it: `latest`, the bounded read of the
        newest tick every pass makes, or `anchor`, the read of the earliest
        tick that decides a first sighting. `read` says why and, where the
        read that found it also found its row, which tick row it is.
        Otherwise `tick_pk` is called to find the row, and only when a line
        is written: a skipped schedule is met again by every pass, and the
        line is written at most once in `DISPATCH_FAILURE_REPORT_INTERVAL`.
        Not finding the row never changes the skip, so a lookup that fails
        leaves the line without it.
        """
        now = self.clock()
        state = self._unreadable.get(schedule.key)
        which = "newest" if phase == "latest" else "earliest"
        if state is None:
            self._unreadable[schedule.key] = _Failing(1, 0, now)
            logger.warning(
                "Schedule %s skipped; its tick history was not treated as "
                "absent. Its %s tick could not be read: %s",
                schedule.name,
                which,
                read.reason,
                extra={
                    "event": "schedule_tick_unreadable",
                    "schedule": schedule.name,
                    "schedule_key": schedule.key,
                    "schedule_pk": _stored_pk(schedule.key),
                    "phase": phase,
                    "reason": read.reason,
                    "tick_pk": self._tick_row(read, tick_pk),
                    "worker_id": self.worker_id,
                    "database": self.db_alias,
                    "failures": 1,
                    "suppressed": 0,
                },
            )
            return
        state.failures += 1
        state.unreported += 1
        if now - state.reported_at < DISPATCH_FAILURE_REPORT_INTERVAL:
            return
        logger.warning(
            "Schedule %s still skipped: %d more pass(es) since it was last "
            "reported. Its %s tick could not be read: %s",
            schedule.name,
            state.unreported,
            which,
            read.reason,
            extra={
                "event": "schedule_tick_unreadable",
                "schedule": schedule.name,
                "schedule_key": schedule.key,
                "schedule_pk": _stored_pk(schedule.key),
                "phase": phase,
                "reason": read.reason,
                "tick_pk": self._tick_row(read, tick_pk),
                "worker_id": self.worker_id,
                "database": self.db_alias,
                "failures": state.failures,
                "suppressed": state.unreported,
            },
        )
        state.reported_at = now
        state.unreported = 0

    @staticmethod
    def _tick_row(
        read: TickRead, lookup: Callable[[], int | None] | None
    ) -> int | None:
        """The unreadable tick's row, from the read or else from `lookup`."""
        if read.pk is not None or lookup is None:
            return read.pk
        try:
            return lookup()
        except Exception:
            return None

    def tick_readable(self, schedule: Schedule) -> None:
        """A schedule's tick history read: if it had been skipped, say so."""
        state = self._unreadable.pop(schedule.key, None)
        if state is None:
            return
        logger.info(
            "Schedule %s tick history can be read again after %d skipped pass(es)",
            schedule.name,
            state.failures,
            extra={
                "event": "schedule_tick_readable",
                "schedule": schedule.name,
                "schedule_key": schedule.key,
                "schedule_pk": _stored_pk(schedule.key),
                "worker_id": self.worker_id,
                "database": self.db_alias,
                "failures": state.failures,
            },
        )

    def pass_failed(self, exc: BaseException, *, unexpected: bool = False) -> None:
        """
        A dispatch pass was abandoned: by the database, or, `unexpected`, by
        an exception that is not a database error and that nothing in the
        pass handled. That is a fault in code, not an outage, and it is
        reported as neither an outage nor a bad row: it says what it is.
        """
        now = self.clock()
        category = "unexpected_exception" if unexpected else "database"
        state = self._passes.get(category)
        if state is None:
            self._passes[category] = _Failing(1, 0, now)
            if unexpected:
                logger.warning(
                    "Schedule dispatch failed with an unexpected exception (%s); "
                    "retrying next pass",
                    type(exc).__name__,
                    exc_info=exc,
                    extra={
                        "event": "schedule_dispatch_failed",
                        "category": category,
                        "worker_id": self.worker_id,
                        "database": self.db_alias,
                        "error": type(exc).__name__,
                        "failures": 1,
                        "suppressed": 0,
                    },
                )
                return
            logger.warning(
                "Schedule dispatch failed; retrying next pass",
                exc_info=exc,
                extra={
                    "event": "schedule_dispatch_failed",
                    "category": category,
                    "worker_id": self.worker_id,
                    "database": self.db_alias,
                    "error": type(exc).__name__,
                    "failures": 1,
                    "suppressed": 0,
                },
            )
            return
        state.failures += 1
        state.unreported += 1
        if now - state.reported_at < DISPATCH_FAILURE_REPORT_INTERVAL:
            return
        if unexpected:
            logger.warning(
                "Schedule dispatch still failing with unexpected exceptions: %d more "
                "pass(es) abandoned since the last report. Latest error: %s",
                state.unreported,
                type(exc).__name__,
                extra={
                    "event": "schedule_dispatch_failed",
                    "category": category,
                    "worker_id": self.worker_id,
                    "database": self.db_alias,
                    "error": type(exc).__name__,
                    "failures": state.failures,
                    "suppressed": state.unreported,
                },
            )
        else:
            logger.warning(
                "Schedule dispatch still failing: %d more pass(es) abandoned since "
                "the last report, latest error %s",
                state.unreported,
                type(exc).__name__,
                extra={
                    "event": "schedule_dispatch_failed",
                    "category": category,
                    "worker_id": self.worker_id,
                    "database": self.db_alias,
                    "error": type(exc).__name__,
                    "failures": state.failures,
                    "suppressed": state.unreported,
                },
            )
        state.reported_at = now
        state.unreported = 0

    def pass_completed(self) -> None:
        """
        A dispatch pass went through every schedule it had. If passes before
        it had been abandoned, say dispatch is back.
        """
        if not self._passes:
            return
        failures = sum(state.failures for state in self._passes.values())
        self._passes = {}
        logger.info(
            "Schedule dispatch resumed after %d abandoned pass(es)",
            failures,
            extra={
                "event": "schedule_dispatch_resumed",
                "worker_id": self.worker_id,
                "database": self.db_alias,
                "failures": failures,
            },
        )


@dataclass(slots=True)
class _Watch:
    """One attempt under a timeout, as the watchdog sees it."""

    ident: int
    db_task: OxTask
    #: The attempt this watch was armed for, as the executing thread
    #: registered it. Taken at arm time because the watchdog moves the epoch
    #: on its own copy of db_task when it gives up, and the drain has to
    #: recognise the attempt the pool thread is still inside.
    attempt: tuple[Any, int]
    timeout: float
    started: float
    deadline: float
    deadline_at: datetime
    injectable: bool
    # How this thread was being watched when the attempt was armed, if it
    # was. The watchdog leaves a watched thread alone, so the grace backstop
    # is the whole enforcement for it.
    tracer: str | None = None
    fired: bool = False
    grace_at: float = 0.0
    #: The attempt's own instance of the row, which its thread still holds.
    #: The watchdog reads one thing from it, the metadata that thread has
    #: stored since the watch was armed, and never writes to it.
    live: OxTask | None = None
    #: The attempt's metadata handle, for a takes_context task: whether it
    #: has sent a save says whether the stuck-thread record reads the row's
    #: metadata, Worker._read_stored_metadata. Read only.
    metadata: "_AttemptMetadata | None" = None


@dataclass(slots=True, frozen=True)
class _CallerTransaction:
    """
    A connection that was already inside an atomic block when an attempt
    started, and the depth it was at then: Django's stack of open blocks
    and of their savepoints, as the caller left them.

    Inline, that block is the caller's: run_once() inside their atomic(),
    or inside a TestCase. The attempt did not open it and a timeout must
    not end it. See _discard_connections.
    """

    connection: Any
    atomic_blocks: tuple[Any, ...]
    savepoint_ids: tuple[str | None, ...]


def _caller_transactions() -> tuple[_CallerTransaction, ...]:
    """
    This thread's connections that are inside an atomic block now, each at
    its current depth. Taken as an attempt starts: on a worker's own thread
    there are none, and inline they are the caller's.
    """
    return tuple(
        _CallerTransaction(
            connection=conn,
            atomic_blocks=tuple(conn.atomic_blocks),
            savepoint_ids=tuple(conn.savepoint_ids),
        )
        for conn in connections.all(initialized_only=True)
        if conn.in_atomic_block
    )


def _restore_caller_transaction(conn: Any, caller: _CallerTransaction) -> None:
    """
    Put `conn` back at the depth its caller's atomic block had when the
    attempt started, after a TaskTimeout, and leave the caller's
    transaction itself alone.

    A delivery inside the task's own atomic() entry or exit can leave the
    block the task opened on Django's stacks, with its savepoint still
    open. That block belongs to the attempt: its savepoint is rolled back
    and released, and its entries come off the stacks, so the caller's own
    exit finds the entries it pushed and commits or rolls back what it
    would have. Nothing else is touched. The connection is not closed, and
    no flag is cleared: rollback state that an error left is the caller's
    to act on.

    The caller's transaction is marked for rollback only when the
    attempt's levels cannot be undone apart from the caller's: the first
    of them has no savepoint, the rollback to it fails, the connection is
    already marked or closed, or the stacks no longer begin with the
    caller's own entries. Django's own exit marks a failed block without a
    savepoint the same way. The outcome write that follows is then
    refused, and run_once() raises that to its caller rather than record
    the attempt outside the caller's transaction.
    """
    if not conn.in_atomic_block:
        # The caller's block is gone, which only the task can have done;
        # there is nothing of the caller's left to put back.
        return
    depth = len(caller.atomic_blocks)
    marks = len(caller.savepoint_ids)
    if (
        len(conn.atomic_blocks) < depth
        or len(conn.savepoint_ids) < marks
        or any(
            ours is not theirs
            for ours, theirs in zip(
                conn.atomic_blocks[:depth], caller.atomic_blocks, strict=True
            )
        )
        or tuple(conn.savepoint_ids[:marks]) != caller.savepoint_ids
    ):
        conn.needs_rollback = True
        return
    opened = conn.savepoint_ids[marks:]
    if len(conn.atomic_blocks) == depth and not opened:
        # Django's exit ran for every block the task opened, which is the
        # usual case: the delivery landed in the task's own code.
        return
    del conn.atomic_blocks[depth:]
    del conn.savepoint_ids[marks:]
    sid = opened[0] if opened else None
    if sid is None or conn.needs_rollback or conn.closed_in_transaction:
        conn.needs_rollback = True
        return
    try:
        conn.savepoint_rollback(sid)
        conn.savepoint_commit(sid)
    except Error:
        conn.needs_rollback = True


@dataclass(slots=True, frozen=True)
class _AttemptPolicy:
    """
    The policy one attempt runs under, as _run_attempt resolved it.

    Held on the attempt's own thread for _handle_failure, which takes no
    task and whose signature is a contract subclasses and callers rely on.
    Keyed by the attempt, so a failure recorded for any other row or epoch
    on this thread, or for this one from another thread, finds nothing and
    takes the worker's backoff.

    Registered before the rebuild as well as after it. ``task`` None is an
    attempt that failed before it had a task: the path no longer imports,
    the module raised while importing, or the declaration was refused. That
    is what tells _handle_failure not to import the task a second time,
    which finding no policy at all, the case of a caller outside any
    attempt, cannot.
    """

    attempt: tuple[Any, int]
    task: "Task[..., Any] | None"
    backoff: BackoffCallback | None
    #: run_once() on the caller's own thread, where an interrupt from a
    #: backoff callback belongs to the caller, as one from the task does.
    inline: bool
    #: The connections that were inside an atomic block when the attempt
    #: started, which _discard_connections leaves to their caller.
    caller_transactions: tuple[_CallerTransaction, ...] = ()
    #: The attempt's metadata, for a takes_context task; None otherwise, and
    #: then nothing about metadata costs the attempt anything.
    metadata: "_AttemptMetadata | None" = None


def _out_of_autocommit(conn: Any) -> bool:
    """A connection taken out of autocommit outside any atomic block."""
    return (
        conn.connection is not None and not conn.in_atomic_block and not conn.autocommit
    )


def _unguarded(conn: Any) -> str | None:
    """
    How `conn` holds a transaction that no atomic block opened in autocommit
    guards: "manual", out of autocommit with no atomic block open; "atomic",
    inside an atomic block Django opened while autocommit was off; None when
    it holds no such transaction. Read from the wrapper's flags, so it never
    connects.

    Django opens an outermost atomic block over a connection already out of
    autocommit as a block in name only. It marks it with commit_on_exit
    False, which only the outermost block sets, and its exit commits
    nothing. On SQLite the claim and the outcome then commit when the
    block's first savepoint is released, if the transaction had written
    nothing before it, and a rollback of the caller's cannot undo them. On
    every database a close inside such a block, as close_old_connections()
    makes, leaves the connection marked as inside an atomic block with no
    connection under it: every later statement is refused, and so are
    rollback() and set_autocommit(True). An atomic block opened in
    autocommit, a TestCase's included, has commit_on_exit True.
    """
    if _out_of_autocommit(conn):
        return "manual"
    if conn.in_atomic_block and not conn.commit_on_exit:
        return "atomic"
    return None


def _refuse_a_manual_transaction(db_alias: str, caller: str, *, claiming: bool) -> None:
    """
    Raise TransactionManagementError when the calling thread's connection to
    the worker's database, `db_alias`, is out of autocommit with no atomic
    block open, or inside an atomic block opened while autocommit was off,
    _unguarded, before `caller` starts an attempt: run_once(), run_tasks()
    or execute(). Read from Django's connection wrapper alone, so it never
    connects and sends no statement.

    In that mode the claim would be an uncommitted write that no atomic
    block guards, and nothing stops the caller's transaction from ending
    under the attempt: the task's own rollback() or close_old_connections(),
    or the worker closing the thread's connections after a timeout or after
    a statement PostgreSQL refused. Ended, it rolls the claim back and gives
    its lease epoch back, so the next claim of the row is granted the same
    pair, and the attempt's own writes land on that claim's row. Inside an
    atomic block none of those ends lets a statement through: Django
    refuses rollback() there and every statement after a close until the
    block exits, and the worker leaves a caller's block alone. Outside a
    transaction the claim commits at once. Those are the two modes an
    attempt runs in. When `claiming`, a connection not open yet is refused
    too while its AUTOCOMMIT setting is off, since the claim would open it
    in that mode.

    No other database is checked, as in 1.10.0. A connection to one is out
    of autocommit for reasons that hold nothing of a caller's: a database
    configured with AUTOCOMMIT off, which Django's test setup leaves open
    and out of autocommit and a TestCase holds in an atomic block opened
    that way, and what an earlier task left there. What 1.10.0 loses there
    is lost still: a timeout closes this thread's connections that no
    atomic block holds, so a caller's uncommitted writes on another database
    out of autocommit roll back with them. An atomic block on that database
    around the call keeps them.

    It guards a caller's transaction, so the attempt the worker's own pool
    dispatched, _execute_in_thread, is never checked. A pool thread has no
    caller, and its connections hold what its tasks left there, which is
    how 1.10.0 runs it.
    """
    conn = connections[db_alias]
    how = _unguarded(conn)
    if (
        how is None
        and claiming
        and conn.connection is None
        and not conn.in_atomic_block
        and not conn.settings_dict["AUTOCOMMIT"]
    ):
        how = "manual"
    if how is None:
        return
    using = "" if db_alias == DEFAULT_DB_ALIAS else f"using={db_alias!r}"
    held, leave, in_a_test_case = (
        ("is out of autocommit with no atomic block open", "Commit or roll back", "")
        if how == "manual"
        else (
            "is in an atomic block opened with autocommit off",
            "Leave the block, commit or roll back",
            # A TestCase holds its blocks open, so the only way out there
            # is the setting.
            " In a TestCase, set AUTOCOMMIT to True for that database.",
        )
    )
    raise transaction.TransactionManagementError(
        f"{caller} cannot run a task while the connection to database "
        f"{db_alias!r} {held}. {leave}, then turn autocommit back on with "
        f"transaction.set_autocommit(True{', ' + using if using else ''})."
        f"{in_a_test_case} To share a transaction with the call, wrap it in "
        f"transaction.atomic({using}) with autocommit on."
    )


def _comparison_text(metadata: object) -> str | None:
    """
    The text metadata is compared by: compact JSON with sorted keys, which
    is how clean_metadata() writes the text of a value it accepted, so the
    two agree for every value that passed it. None for a value that has no
    such text, which one read from the database never is; nothing then
    compares equal to it, and every save is sent.

    It compares and checks nothing. NaN and infinity are written, not
    refused, so a stored value the rules would refuse still equals itself,
    and this text is never sent anywhere.
    """
    try:
        return json.dumps(
            metadata, sort_keys=True, separators=(",", ":"), ensure_ascii=False
        )
    except (TypeError, ValueError, RecursionError):
        return None


class _AttemptMetadata:
    """
    One attempt's metadata: what joins the OxTaskContext its task was given
    to the row, under the attempt's lease. Built by _run_attempt for a
    takes_context task, kept on the attempt's _AttemptPolicy, and closed by
    execute() when the attempt ends.

    One writer. Only the attempt holding the lease writes the column after
    enqueue, and every write is one UPDATE of that column alone, fenced
    exactly as the outcome write is: the row's id, this attempt's lease
    epoch, and a status in WRITABLE_STATUSES. The value is replaced whole,
    so a second writer would lose updates without a word.

    ``baseline`` is the text, _comparison_text, of what the row is known to
    hold: the value the attempt started from, then each value this attempt
    stored, which is also the row's value on ``db_task``. A value that is
    still that one is never cleaned, sent, refused or reported; _unchanged
    says why the comparison comes before the rules.
    """

    __slots__ = (
        "alias",
        "baseline",
        "body_depth",
        "claimed_in_callers_block",
        "closed",
        "context",
        "db_task",
        "fenced",
        "reconnected",
        "reported",
        "saved_in_callers_transaction",
        "sent",
        "shared",
        "thread",
        "worker",
    )

    def __init__(
        self, worker: "Worker", db_task: OxTask, task_result: "TaskResult[..., Any]"
    ) -> None:
        self.worker = worker
        self.db_task = db_task
        self.alias = worker._db_alias
        self.thread = threading.get_ident()
        conn = connections[self.alias]
        # Inline, a claim made inside the caller's atomic block is the
        # caller's uncommitted write until that block ends, which is after
        # this attempt: no other connection can see this lease. If the caller
        # then rolls back, the claim gives its epoch back and the next claim
        # of the row is granted the same pair, so a save from another thread
        # must never be sent: one that arrived late would pass the fence onto
        # that attempt's row.
        self.claimed_in_callers_block = bool(conn.in_atomic_block)
        # The depth of atomic blocks the task body starts at, until
        # body_started() records it as the body is entered.
        self.body_depth = len(conn.atomic_blocks)
        self.baseline = _comparison_text(
            cast("OxTaskResult[..., Any]", task_result).metadata
        )
        self.closed = False
        self.fenced = False
        self.reported = False
        # Set by the first save from a thread other than the attempt's;
        # _store_elsewhere says what it ends.
        self.shared = False
        # The error the save at the end of the attempt lost its connection
        # with, once it has landed on another; the outcome write reports it.
        self.reconnected: str | None = None
        # Set by a save that landed inside the caller's transaction, which a
        # savepoint of the task's own can undo unseen; _undone says why.
        self.saved_in_callers_transaction = False
        # Set before this attempt sends its first save, from any thread. Until
        # then the row holds what the attempt was claimed with, and the
        # stuck-thread record has nothing to read; _read_stored_metadata.
        self.sent = False
        # Bound last. Binding registers this handle where another attempt's
        # bind can find it, and that bind drops every handle that reads as
        # ended, which a handle without its flags yet does: this attempt's
        # refresh() would then replace the dict the task is changing.
        self.context: OxTaskContext[Any, Any] = bind_context(task_result, self)

    def body_started(self) -> None:
        """
        Record the depth of atomic blocks the body starts at. Anything deeper
        on the worker's database, later, is a transaction the task opened.
        """
        self.body_depth = len(connections[self.alias].atomic_blocks)

    def close(self) -> None:
        self.closed = True

    def mark(self) -> tuple[Any, str | None]:
        """
        What the row is known to hold now, for rolled_back() to put back:
        taken where a savepoint is opened that this attempt's saves will run
        inside.
        """
        return self.db_task.__dict__.get("metadata"), self.baseline

    def rolled_back(self, mark: tuple[Any, str | None]) -> None:
        """
        A savepoint this attempt's saves ran inside was rolled back, and the
        saves with it: the row is back at what `mark` recorded when that
        savepoint was opened.

        run_tasks() gives the body a savepoint in its caller's transaction
        and rolls it back when a database error leaves that transaction
        unable to go on. A save made inside it moves this record on, and the
        rollback undoes the save but not the record. Left so, the save at the
        end of the attempt, which runs after the rollback, would take the row
        to hold a value it no longer holds and send nothing, and the result
        run_tasks() returns would carry that value too. Put back, the record
        is the row again, and that save stores what the task left, as a
        worker in autocommit keeps it.
        """
        self.db_task.metadata, self.baseline = mark

    # -- an explicit save: OxTaskContext.save_metadata() ---------------------

    def prepare(self, metadata: object) -> CleanMetadata | None:
        if self.closed:
            raise self._ended()
        if self.fenced:
            raise self._lease_lost()
        if self._unchanged(metadata):
            return None
        cleaned = clean_metadata(metadata, max_bytes=self.worker._metadata_max_bytes)
        if cleaned.text == self.baseline and not self.shared:
            # Changed only in how it is spelled: a tuple for a list, say.
            return None
        return cleaned

    def _unchanged(self, metadata: object) -> bool:
        """
        Whether `metadata` is what the row is known to hold, value for value
        and type for type, decided before any rule is applied to it.

        A value the attempt left as it found it is not the attempt's to
        answer for. It may be over this worker's limit, having been stored
        under a higher one, or break a rule, having been written around
        django-ox. Cleaned first, it would be refused on every explicit save
        and reported as unsaved at the end of every attempt, for a task that
        never touched it; and every attempt of a task that takes context
        would pay for two walks of a value it has not changed.

        Compared as Python values first, which allocates nothing: a dict the
        task grew past the limit is found changed here, and clean_metadata()
        refuses it before anything copies it. Equal values can still differ
        in what would be stored, True for 1, so the text decides.
        """
        if self.shared or self.baseline is None or not isinstance(metadata, dict):
            return False
        held = self.db_task.__dict__.get("metadata")
        known = held if isinstance(held, dict) else {}
        try:
            if metadata != known:
                return False
        except Exception:
            # A value's own __eq__ is the task's code.
            return False
        return not known or _comparison_text(metadata) == self.baseline

    def write(self, cleaned: CleanMetadata) -> None:
        conn = connections[self.alias]
        here = threading.get_ident() == self.thread
        if not here and self.claimed_in_callers_block:
            # Refused before the UPDATE rather than after it matched nothing.
            # The caller's transaction holds the row: on MySQL the statement
            # would wait for that transaction to end, and on SQLite for its
            # write lock; on PostgreSQL it would match nothing at once, which
            # reads as a lost lease. And one that arrived after the caller
            # rolled back could match the next claim of the row.
            raise RuntimeError(
                f"save_metadata() was called from a thread other than the one "
                f"running task {self.db_task.task_path} (id {self.db_task.pk}). "
                "It is a thread the task started, or asgiref's shared thread, "
                "which asave_metadata() writes on from an event loop of the "
                "task's own. The attempt was claimed inside its caller's "
                f"transaction on database {self.alias!r}, which no other "
                "thread's connection can see until it commits. Save from the "
                "task's own thread, outside any event loop it started."
            )
        # A thread the task started has no caller's transaction: any block
        # open on it is the task's own. So is a connection out of autocommit
        # with no block: no inline attempt starts on one, and before each
        # attempt the pool closes one, unless the database's AUTOCOMMIT
        # setting is off.
        depth = self.body_depth if here else 0
        if len(conn.atomic_blocks) > depth or _out_of_autocommit(conn):
            raise RuntimeError(
                "save_metadata() was called inside a transaction the task "
                f"opened on database {self.alias!r}. The save would stay "
                "invisible until that transaction commits. It would also hold "
                "a lock on the task's row, and lease renewal for every task "
                "this worker runs would wait on it. Save outside the "
                "transaction.atomic() block."
            )
        if self.closed:
            # The attempt's last save has begun, flush(): a save that gets
            # here after that is refused and never sent.
            raise self._ended()
        self.sent = True
        landed = self._store(cleaned) if here else self._store_elsewhere(conn, cleaned)
        if not landed:
            if self.closed:
                # Past the check above before the attempt's last save began,
                # and matched nothing after it: the outcome was written in
                # between and moved the row out of the statuses the fence
                # allows. Had the lease been lost instead, the last save and
                # the outcome write meet the same fence, and the outcome
                # write says so.
                raise self._ended()
            self.fenced = True
            if not self.reported:
                self.reported = True
                db_task = self.db_task
                logger.warning(
                    "Task id=%s path=%s lost its lease on attempt %d/%d; "
                    "save_metadata() stored nothing and raised TaskLeaseLost, "
                    "and this attempt's outcome will not be recorded",
                    db_task.id,
                    db_task.task_path,
                    db_task.attempts,
                    db_task.max_attempts,
                    extra=self.worker._log_extra("task_metadata_lease_lost", db_task),
                )
            raise self._lease_lost()

    def _ended(self) -> RuntimeError:
        return RuntimeError(
            "save_metadata() was called after the attempt its context "
            f"belongs to ended (task {self.db_task.task_path}, id "
            f"{self.db_task.pk}). A context can save only while its own "
            "attempt runs, and the attempt's last save is the one the worker "
            "makes before it writes the outcome."
        )

    def _lease_lost(self) -> TaskLeaseLost:
        return TaskLeaseLost(
            f"Attempt {self.db_task.attempts} of task {self.db_task.task_path} "
            f"(id {self.db_task.pk}) no longer holds its lease, so its metadata "
            "was not saved, and its outcome will not be recorded either."
        )

    def _store_elsewhere(self, conn: Any, cleaned: CleanMetadata) -> bool:
        """
        _store() from a thread the task started, on `conn`, that thread's
        own connection to the worker's database.

        The record of what the row holds is not trusted again in this
        attempt. Each thread saves on a connection of its own, so the order
        the UPDATEs land in and the order the threads record them can
        differ: a newer value can land first and be recorded last, and the
        record then names a value the row no longer holds. A save that
        matches it sends nothing, the one at the end of the attempt
        included, and a finished task would keep an older value than its
        dict. From the first such save on, every save is sent. The one at
        the end of the attempt, made after the body has returned, comes
        after every save that had returned by then, so a task that joins its
        threads before it returns leaves its own dict as the last word;
        flush() says what is enforced for one it does not join.

        A connection the save opens here is closed before it returns. The
        worker closes its pool threads' connections between tasks and has
        no hold on this thread, and the thread did not open the connection
        and has no reason to know of it. Left open, it would stay open after
        the thread exits, and Django's PostgreSQL pool would never get it
        back: a few such threads can empty the pool, and the worker can then
        record no outcome at all. A connection the thread had open already
        is its own, and is left as it was.
        """
        self.shared = True
        opened = conn.connection is None
        try:
            return self._store(cleaned)
        finally:
            if opened and not conn.in_atomic_block:
                with suppress(Error):
                    conn.close()

    def _store(self, cleaned: CleanMetadata) -> bool:
        """
        The fenced UPDATE, and on success the in-memory record of it. Inside
        an atomic block, which here is always the caller's, it runs in a
        savepoint, so a statement the database refuses leaves the caller's
        transaction usable. Without one, PostgreSQL aborts that transaction,
        and the outcome write after it is refused.
        """
        inside = bool(connections[self.alias].in_atomic_block)
        if inside:
            with transaction.atomic(using=self.alias):
                landed = self.worker._save_metadata(self.db_task, cleaned)
        else:
            landed = self.worker._save_metadata(self.db_task, cleaned)
        if landed:
            # Replaced, never changed in place: the watchdog's copy of this
            # instance shares the old dict.
            self.db_task.metadata = None if cleaned.empty else cleaned.value
            self.baseline = cleaned.text
            if inside:
                self.saved_in_callers_transaction = True
        return landed

    # -- the save at the end of the attempt ----------------------------------

    def flush(self) -> None:
        """
        Store what the task left in ``context.metadata``, just before the
        outcome is written, and never in a way that can change the outcome.

        A value that does not pass clean_metadata(), or a write that fails,
        is logged as task_metadata_unsaved and the outcome is written as the
        body earned it. A fenced write logs nothing here: the outcome write
        that follows is fenced too, and logs task_lease_lost.

        The write goes once more, on another connection, when the first try
        finds this thread's connection to the worker's database lost. The
        session ended while the task was not using it, the case the outcome
        write has its own second try for, and this statement comes before
        that one, so it is the first to find out. Without a second try here,
        the metadata the task left would be lost while the outcome, one
        statement later, reconnects and lands. The second try is the same
        UPDATE under the same fence, so one whose first try had committed
        before its reply was lost stores the same value again, and one whose
        row was taken in the meantime matches nothing. There is no third
        try, and none at all for a connection that still answers, for one
        inside the caller's transaction, or for one that could not be had.

        A second try that lands is reported once the outcome has landed
        too, as task_outcome_reconnected: Worker._report_metadata_reconnected.

        This is the attempt's last save, and the handle is ended as it
        begins. A save the context is asked for from then on, from a thread
        the task left running or by a task_finished receiver, raises the
        RuntimeError of a save after the attempt ended and sends nothing,
        and so does one that was asked for earlier but reaches write()'s
        check only now. What is not held back is a save already past that
        check, its UPDATE on its way from a thread the task did not join: it
        can still land after this one, until the outcome write moves the
        row out of the statuses the fence allows. A task that joins its
        threads before it returns has no such save.
        """
        if self.closed:
            return
        self.closed = True
        if not self.fenced:
            self._flush()

    def _flush(self) -> None:
        metadata = self.context.metadata
        undone: bool | None = None
        if self._unchanged(metadata):
            undone = self._undone()
            if not undone:
                return
        try:
            cleaned = clean_metadata(
                metadata, max_bytes=self.worker._metadata_max_bytes
            )
        except Exception as exc:
            reason = "too_large" if is_too_large(exc) else "invalid"
            self._unsaved(reason, str(exc), None)
            return
        if cleaned.text == self.baseline and not self.shared:
            if undone is None:
                undone = self._undone()
            if not undone:
                return
        lost: BaseException | None = None
        self.sent = True
        try:
            landed = self._store(cleaned)
        except Exception as exc:
            if not self._lost_its_connection(exc):
                self._unsaved("write_failed", _named(exc), exc)
                return
            lost = exc
        if lost is not None:
            _close_lost_connection(connections[self.alias])
            try:
                landed = self._store(cleaned)
            except Exception as exc:
                self._unsaved(
                    "write_failed",
                    f"{_named(lost)}, and on a new connection {_named(exc)}",
                    exc,
                )
                return
            if landed:
                self.reconnected = _named(lost)
        if not landed:
            self.fenced = True

    def _undone(self) -> bool:
        """
        Whether the row no longer holds what this attempt last stored, for an
        attempt that stored metadata inside its caller's transaction. The
        record of what the row holds is otherwise trusted, and this costs
        nothing.

        There, the task's own savepoint, transaction.savepoint() (Django
        6.1's savepoint_create()) and savepoint_rollback(), can take a save
        with it, and nothing tells the attempt: Django keeps no record of a
        savepoint those calls open. The record then names a value the row
        does not hold, and this save would send nothing. In autocommit
        savepoint() does nothing, so a worker keeps the save. One read of the
        column says which it is. A read that fails answers yes, and the save
        that follows meets whatever failed it.
        """
        if not self.saved_in_callers_transaction:
            return False
        try:
            held = (
                OxTask.objects.using(self.alias)
                .filter(pk=self.db_task.pk)
                .values_list("metadata", flat=True)
                .first()
            )
        except Exception:
            return True
        return _comparison_text(stored_metadata(held)) != self.baseline

    def _lost_its_connection(self, exc: BaseException) -> bool:
        """
        Whether the save at the end of the attempt raised because this
        thread's connection to the worker's database was lost, and is the
        worker's to replace: _outcome_connection_lost, the test the outcome
        write's own second try rests on, for a connection that was open.
        One that could not be had at all, a connect the server refused or a
        pool with none to give, is not retried here: the outcome write
        waits for those, and this save must not hold it up.
        """
        if not isinstance(exc, InterfaceError | OperationalError):
            return False
        if connections[self.alias].connection is None:
            return False
        return self.worker._outcome_connection_lost()

    def _unsaved(self, reason: str, why: str, exc: BaseException | None) -> None:
        db_task = self.db_task
        # A write that raised may still have landed, when the connection went
        # between the commit and its reply; and the outcome write that comes
        # next can itself be refused. The line says neither more than it
        # knows.
        message = (
            "Task id=%s path=%s attempt %d/%d left metadata whose save failed "
            "(%s), so the row may or may not hold it; the outcome is written "
            "next, as the task earned it"
            if reason == "write_failed"
            else "Task id=%s path=%s attempt %d/%d left metadata that was not "
            "saved (%s); the outcome is written next, as the task earned it"
        )
        logger.error(
            message,
            db_task.id,
            db_task.task_path,
            db_task.attempts,
            db_task.max_attempts,
            why,
            exc_info=exc,
            extra=self.worker._log_extra(
                "task_metadata_unsaved", db_task, reason=reason
            ),
        )
        # A failed write can leave the connection unusable, and what runs
        # next on it is the task's backoff, when it has one, and the outcome
        # write.
        self.worker._discard_unusable_connections()


def _named(exc: BaseException) -> str:
    """An exception as its class and one line of a log message."""
    return f"{type(exc).__qualname__}: {_reason(exc)}"


def _metadata_probe(conn: Any) -> Func | IsNull:
    """
    The expression the compare-and-set claim names the metadata column with,
    in its candidate read, without reading what the column holds:
    Worker._ready_queryset says why the column is named at all.

    On SQLite it is typeof(). SQLite answers "metadata" IS NULL in a select
    list by loading the whole value, overflow pages and all, as a read of it
    would; typeof() is answered from the record's header. Every claim reads
    up to CLAIM_BATCH_SIZE candidates, so IS NULL there would make each
    claim read the metadata of the rows at the head of the queue, however
    large, whether or not any task uses metadata. typeof() is SQLite's
    alone; on any other database without SKIP LOCKED, the only others that
    take this claim, the probe is IS NULL.
    """
    if conn.vendor == "sqlite":
        return Func(F("metadata"), function="typeof", output_field=CharField())
    return IsNull(F("metadata"), rhs=True)


def _backoff_seconds(
    override: Any, options: Mapping[str, Any], name: str, default: float
) -> float:
    """
    The worker's effective BACKOFF_INITIAL or BACKOFF_MAX, validated.

    From OPTIONS it is held to what django_ox.E010 holds it to, so a worker
    started with --skip-checks refuses what `manage.py check` would have.
    A constructor override may also be zero: backoff_initial=0 is how tests
    and embedding code have always asked for retries with no wait, and it is
    a valid instruction rather than a slip. Negative, not finite, above a
    thousand years, a bool or not a number is refused either way; the delay
    is added to a datetime on the failure path, where raising would leave
    the row RUNNING for the reaper.
    """
    if override is None:
        # A float: unlimited=False refuses None.
        return cast(
            "float",
            _seconds(options.get(name, default), f"OPTIONS[{name!r}]", unlimited=False),
        )
    if (
        isinstance(override, bool)
        or not isinstance(override, (int, float))
        or math.isnan(override)
        or not 0 <= override <= MAX_SECONDS
    ):
        raise ImproperlyConfigured(
            f"{name.lower()} must be a number of seconds from 0 to "
            f"{MAX_SECONDS:.0f}, got {override!r}."
        )
    return float(override)


# The states an execution may write its outcome onto. RUNNING is the ordinary
# one. LOST is a row the reaper gave up on without seeing how it ended, and
# the execution that lost it is the only party who could ever say, so it keeps
# the right to write there. Every other state either belongs to somebody else
# or has already been answered.
WRITABLE_STATUSES = (OxTask.Status.RUNNING, OxTask.Status.LOST)

# Exhausted rows retired per reap pass. See Worker.reap.
REAP_BATCH_DEFAULT = 100

# The most of one traceback kept on the row, in BYTES of UTF-8. A traceback's
# length is set by the failure, not by us: a deep recursion, a chained
# exception, or a library that prints locals can produce megabytes, and
# `errors` holds one per failed attempt. Both ends are worth keeping, where the
# call came from and what actually raised, so an oversized traceback keeps its
# head and its tail with a marker between them saying what was dropped.
#
# Bytes rather than characters because the column is sized in bytes and an
# operator reads this number to size it. A character limit lets one emoji in an
# exception message store four times the stated cap.
MAX_STORED_TRACEBACK = 16384
_TRACEBACK_HEAD = 4096


def _utf8_prefix(text: str, limit: int) -> str:
    """The longest prefix of `text` that encodes within `limit` bytes."""
    encoded = text.encode()[:limit]
    # A cut can land inside a multi-byte sequence; drop the partial character.
    return encoded.decode(errors="ignore")


def _utf8_suffix(text: str, limit: int) -> str:
    """The longest suffix of `text` that encodes within `limit` bytes."""
    if limit <= 0:
        return ""
    encoded = text.encode()[-limit:]
    return encoded.decode(errors="ignore")


def _stored_traceback(exc: BaseException) -> str:
    """
    The exception's traceback, bounded in bytes, with any elision made visible.

    The marker counts towards the bound, so the whole returned string encodes
    within MAX_STORED_TRACEBACK. That is what the documentation promises and
    what an operator sizing the column needs it to mean.
    """
    text = "".join(format_exception(exc))
    size = len(text.encode())
    if size <= MAX_STORED_TRACEBACK:
        return text
    dropped = size - MAX_STORED_TRACEBACK
    marker = (
        f"\n... {dropped} bytes of this traceback were not stored "
        f"(limit {MAX_STORED_TRACEBACK}) ...\n"
    )
    budget = MAX_STORED_TRACEBACK - len(marker.encode())
    if budget <= 0:  # pragma: no cover - only if the limit is set absurdly low
        return _utf8_prefix(text, MAX_STORED_TRACEBACK)
    head = min(_TRACEBACK_HEAD, budget)
    return _utf8_prefix(text, head) + marker + _utf8_suffix(text, budget - head)


# Single-statement claim for PostgreSQL: the SKIP LOCKED subselect, the claim
# UPDATE, and the per-attempt bookkeeping are one round trip, atomic in
# autocommit. The equivalent multi-statement path costs 5 round trips.
#
# The claim's own timestamps come from {lease_clock}, which is
# STATEMENT_TIMESTAMP() when USE_TZ is on and a parameter carrying the worker's
# clock when it is off. That is not a style choice: _lease_now() makes the same
# switch, and renew_leases and the reaper's cutoff both go through it. One
# column, one clock. Stamping this from the server while the renewal stamps
# from the worker would put two on it, and a worker whose clock ran behind the
# server's would renew to a timestamp the reaper reads as already expired.
# run_after is the exception and is still compared against the worker's clock,
# because that is the clock the retry that wrote it used; see _ready_queryset.
# lease_epoch advances here too: the increment and the claim are one statement,
# so no execution can share an epoch with another.
POSTGRES_CLAIM_SQL = """
UPDATE "{table}" SET
    "status" = %(running)s,
    "locked_by" = %(worker_id)s,
    "locked_at" = {lease_clock},
    "lease_expires_at" = {lease_clock} + %(lease_ttl)s,
    "lease_epoch" = "lease_epoch" + 1,
    "attempts" = "attempts" + 1,
    "started_at" = COALESCE("started_at", {lease_clock}),
    "last_attempted_at" = {lease_clock},
    "worker_ids" = "worker_ids" || %(worker_id_json)s::jsonb
WHERE "id" = (
    SELECT "id" FROM "{table}"
    WHERE "status" = %(ready)s
        AND ("run_after" IS NULL OR "run_after" <= %(now)s)
        {queue_clause}{extra_clause}
    ORDER BY "priority" DESC, "enqueued_at"
    FOR UPDATE SKIP LOCKED
    LIMIT 1
)
RETURNING *
"""


def _elapsed_ms(started: float) -> int:
    return int((time.monotonic() - started) * 1000)


def _lease_now() -> Combinable | datetime:
    """The clock that stamps lease timestamps.

    Database-side time is the right clock for a lease, because on PostgreSQL
    and MySQL it is one clock for every worker and for the reaper even when
    they run on different hosts. It only agrees with what the columns already
    hold when USE_TZ is on, and that is the whole of this function.

    Not on SQLite. Now() compiles there to STRFTIME(..., 'NOW'), which SQLite
    evaluates in the process that ran the statement, so there is no server
    clock to share and every worker stamps on its own whatever USE_TZ says.
    That is a reason to run SQLite on one host rather than a reason to stamp
    it differently: a shared file over a network filesystem has worse problems
    than clock drift.

    Django's Now() compiles to STRFTIME('%Y-%m-%d %H:%M:%f', 'NOW') on SQLite,
    and SQLite's 'now' is always UTC, so under USE_TZ=False it writes UTC into
    columns every other writer fills with naive local time. ox_prune and
    ox_health compare those columns against timezone.now(), which does follow
    USE_TZ, so the two clocks end up a whole UTC offset apart: a row that
    finished a second ago reads hours old, and --older-than deletes it. MySQL
    takes its session time_zone, which Django only pins when USE_TZ is on.
    PostgreSQL agrees either way, because Django sets the session timezone from
    TIME_ZONE.

    So: the database's clock where the two agree, the worker's clock where they
    do not.

    Only the lease is stamped this way: locked_at, the started_at and
    last_attempted_at written beside it in the claim, and the cutoff the reaper
    judges locked_at against. Two columns sit outside it on purpose. run_after
    is one, and _ready_queryset says why. finished_at is the other: nothing
    fences on it, the reaper never reads it, and it is written by the statement
    that gives the lease up rather than by one that holds it. Every comparison
    against it here (ox_prune's cutoff, the throughput window in stats) is
    against timezone.now(), and django_ox.actions already stamps it from there,
    so process time is the clock it is read on. A database-computed value would
    need a read-back, and _write_outcome is on the path every task takes.
    """
    return Now() if settings.USE_TZ else timezone.now()


def _lease_expiry(seconds: float) -> Any:
    """
    When a lease taken now stops being valid, on the lease clock.

    The same clock as _lease_now(), because the reaper compares the two and a
    row whose expiry came from one clock and whose cutoff came from another is
    exactly the disagreement storing it is meant to remove.
    """
    # Built on _lease_now() rather than repeating its choice, so anything that
    # moves the lease clock moves the expiry with it. Stamping this from the
    # process while locked_at came from the database, or the reverse, would put
    # two clocks on one lease, which is the disagreement the stored expiry
    # exists to remove rather than relocate.
    now = _lease_now()
    if settings.USE_TZ:
        return ExpressionWrapper(
            now + timedelta(seconds=seconds), output_field=DateTimeField()
        )
    return now + timedelta(seconds=seconds)


def _pool_options(alias: str) -> Mapping[str, Any] | None:
    """
    The psycopg_pool arguments Django opens `alias`'s connection pool with,
    or None when it opens none.

    Django pools on any true OPTIONS["pool"]: True for psycopg_pool's
    defaults, a non-empty mapping for the arguments themselves, and any
    other true value it refuses when it connects. _outside_the_pool and the
    startup warning both read the pool through this, so they cannot
    disagree about whether there is one. Each checks for PostgreSQL itself.
    """
    pool = connections.settings.get(alias, {}).get("OPTIONS", {}).get("pool")
    if pool is True:
        return {}
    if isinstance(pool, Mapping) and pool:
        return pool
    return None


def _connection_pool(conn: Any) -> Any:
    """
    The open psycopg_pool pool Django checks `conn`'s alias out of, or None
    when the alias is not pooled or its pool is not open. A pool that
    nothing has connected through yet, or that was closed, holds no
    connection to discard.
    """
    if conn.vendor != "postgresql" or _pool_options(conn.alias) is None:
        return None
    pool = getattr(conn, "pool", None)
    if pool is None or pool.closed:
        return None
    return pool


def _lost(raw: Any) -> bool:
    """
    Whether the driver itself reports its connection `raw` lost: psycopg 3's
    `broken`, a connection that went bad without being closed. None, and a
    connection of any driver that does not say, is not lost.

    Read from the driver's own state, with no round trip, so the answer
    never waits on a server that has stopped answering, as Django's
    is_usable() can. libpq marks a connection bad when a read or a write on
    it fails: the server ended the session, or the socket was reset or
    closed under it. A statement the server refused, a missing table, a
    lock timeout, a deadlock, leaves it good. A connection that could not
    be opened is no connection, so it is not a lost one either.

    Django's errors_occurred cannot answer this. A refused statement sets
    it as a lost connection does; and when the connection goes inside an
    atomic block, the block's exit closes it and opens another, on which
    the flag is clear again by the time anyone can ask.
    """
    return raw is not None and bool(getattr(raw, "broken", False))


# The _Seen the calling thread is keeping connections in, as `seen`, or
# nothing while it watches none. Read by _note_opened on every connect.
_seeing = threading.local()


class _Seen:
    """
    The driver connections one thread holds or opens for `alias` while it
    watches, each kept from the moment it is opened, so that lost() can ask
    the driver about a connection Django no longer holds.

    The connection in hand when the question is asked is often not the one
    that was lost. One that goes inside an atomic block is closed by the
    block's exit, which opens another before the error reaches anyone; an
    override of a write may close that one as well,
    to say none is left. A reference taken before the block is no help when
    the block's own entry opened the connection. Django says when it opens
    one, connection_created, a pooled checkout included, and that is where
    each is kept: nothing is opened, checked out or asked for the sake of
    keeping it.

    No connection seen is no connection lost. A checkout that timed out
    and a connect the server refused had none to lose, whatever
    errors_occurred says of them.

    watch() starts on the calling thread, from the connection it holds, and
    unwatch() puts back whatever watch that interrupted; begin() starts
    again from the connection held now. Another thread's connections are
    never seen.
    """

    def __init__(self, alias: str) -> None:
        self.alias = alias
        self.raws: list[Any] = []
        self._before: _Seen | None = None

    def watch(self) -> None:
        self._before = getattr(_seeing, "seen", None)
        _seeing.seen = self
        self.begin()

    def unwatch(self) -> None:
        _seeing.seen = self._before
        self._before = None

    def begin(self) -> None:
        raw = connections[self.alias].connection
        self.raws = [] if raw is None else [raw]

    def lost(self) -> bool:
        """
        Whether the driver reports lost, _lost, a connection kept here or
        the one the thread holds now. Reads the driver's state alone: no
        statement, no is_usable().
        """
        held = connections[self.alias].connection
        return any(_lost(raw) for raw in (*self.raws, held))


def _note_opened(sender: Any, connection: Any, **kwargs: Any) -> None:
    """
    Django's connection_created, sent on the thread that opened the
    connection: keep its driver connection when that thread is watching the
    alias, _Seen. Every connection the process opens comes through here, so
    it does nothing else, and nothing in it can raise.
    """
    seen = getattr(_seeing, "seen", None)
    if seen is not None and connection.alias == seen.alias:
        seen.raws.append(connection.connection)


connection_created.connect(_note_opened, dispatch_uid="django_ox.worker.seen")


# What is said of a pool with no drain(), _sweep_pool: by the worker when it
# starts, and by the first sweep that finds such a pool.
POOL_CANNOT_DRAIN = (
    "Django's PostgreSQL connection pool for database '%s' is still swept by testing "
    "its idle connections, as in django-ox 1.7.0: psycopg_pool %s has no "
    "ConnectionPool.drain(), which psycopg_pool 3.3.0 added. Recovery after a restart "
    "is kept. The test of a connection that stays open without "
    "answering does not return, and a stop is not read until it does. Upgrade "
    "psycopg_pool to 3.3.3 or newer."
)

# The aliases whose pool a sweep has found without drain(), so that it is
# said once per process and not once per sweep. No lock: two threads that
# both find it first say it twice, and nothing else is lost.
_cannot_drain: set[str] = set()


def _psycopg_pool_version() -> str:
    """The psycopg_pool installed, for a log message; "unknown" without one."""
    try:
        import psycopg_pool
    except ImportError:
        return "unknown"
    return str(getattr(psycopg_pool, "__version__", "unknown"))


def _sweep_pool(conn: Any, *, lost: bool = True) -> None:
    """
    Have Django's PostgreSQL pool for `conn`'s alias discard every
    connection it holds idle, now, and open another in place of each, when
    a connection of the alias was `lost`; nothing when the alias is not
    pooled.

    A connection lost to a restart or a failover is rarely the only one:
    the server ended every session, and the pool's idle connections are as
    dead as the one that just failed. Closing that one hands it back for
    the pool to discard, but the next statement on this thread checks out
    one of the others. Without CONN_HEALTH_CHECKS the pool hands it out
    unchecked, and it fails at its first statement too; with them, the
    checkout tests it, discards it and tries the next, waiting longer each
    time, and enough dead ones use up the checkout's timeout. psycopg_pool's
    drain() takes every idle connection out, closes each without asking
    whether it answers, and asks for a replacement of each; a connection
    that is checked out at that moment is closed and replaced when it is
    given back.

    Nothing is tested, because a test is a statement, and a statement on a
    connection that is still open and is never answered, as after a
    failover that reset nothing, waits for as long as the connection stays
    silent. The price is that an idle connection that would have answered
    is discarded with the rest and opened again. So the pool is drained
    only when `lost`: the caller has it from the driver, _lost, that a
    connection of this alias went. An error that left its connection
    answering is not that, and neither is a connection that could not be
    had. It does not make the next checkout fresh: a replacement may still
    be connecting, and the checkout waits for it; and the database may
    still be down.

    drain() came with psycopg_pool 3.3. A pool without it is swept as 1.7.0
    swept every pool, on every call and whatever `lost` says: check() takes
    every idle connection out, tests each once, puts the live ones back and
    asks for a replacement of each dead one. That keeps the recovery after
    a restart on such a pool, and with it the wait on a connection that
    never answers. It is said once per process, at WARNING, and by the
    worker when it starts.

    Best-effort: it runs while the caller handles an error, and whatever it
    raises is dropped, so it can neither replace that error nor stop the
    recovery that follows.
    """
    with suppress(Exception):
        pool = _connection_pool(conn)
        if pool is None:
            return
        drain = getattr(pool, "drain", None)
        if drain is None:
            if conn.alias not in _cannot_drain:
                _cannot_drain.add(conn.alias)
                logger.warning(
                    POOL_CANNOT_DRAIN,
                    conn.alias,
                    _psycopg_pool_version(),
                    extra={
                        "event": "connection_pool_cannot_drain",
                        "database": conn.alias,
                    },
                )
            pool.check()
        elif lost:
            drain()


def _pause(seconds: float, stop: Event) -> None:
    """
    The wait between tries of an outcome write. It ends at once when the
    worker is told to stop, so a shutdown never sits out the schedule. A seam
    for tests.
    """
    stop.wait(seconds)


def _outcome_connect_delays(lock_timeout: float) -> list[float]:
    """
    OUTCOME_CONNECT_RETRY_DELAYS, cut off where their sum would pass a tenth
    of the lease.
    """
    budget = lock_timeout / 10
    delays: list[float] = []
    for delay in OUTCOME_CONNECT_RETRY_DELAYS:
        delay = min(delay, budget)
        if delay <= 0:
            break
        delays.append(delay)
        budget -= delay
    return delays


def _close_lost_connection(conn: Any, *, lost: bool | None = None) -> None:
    """
    Close `conn`, which its caller found unusable, then sweep its pool,
    _sweep_pool, when the alias is pooled, saying whether a connection was
    lost: `lost` where the caller knows, and otherwise what the driver says
    of the connection `conn` holds, asked before the close forgets it.

    Unusable is not lost. A connection that fails its probe may only be in
    a state that refuses the next statement, and a write that could not get
    a connection lost none. Only a connection the driver reports lost says
    that the pool's idle ones may have gone with it.

    Only for a connection outside any atomic block, which each caller
    checks first: inside one, the transaction belongs to whoever opened the
    block, not to the worker. close() drops its reference to the driver
    connection even when closing it raises, and on a dead one it may.
    """
    if lost is None:
        lost = _lost(conn.connection)
    with suppress(Error):
        conn.close()
    _sweep_pool(conn, lost=lost)


def _looks_for_claims(conn: Any) -> bool:
    """
    Whether run() looks for a claim of its own that raised on `conn`'s
    database: everywhere but PostgreSQL with psycopg2, whose look could not
    be bounded, _answering_by, and whose claim that raised is left to the
    reaper, as before there was a look. Read from the wrapper alone, so it
    never connects.
    """
    if conn.vendor != "postgresql":
        return True
    from django.db.backends.postgresql.psycopg_any import is_psycopg3

    return bool(is_psycopg3)


def _worker_may_use(conn: Any) -> bool:
    """
    Whether a look for a claim that raised may run on `conn`, and close it
    if it has stopped answering: no atomic block open, and autocommit on, or
    no connection open and the next to open in autocommit. Anything else may
    hold a caller's transaction. Read from the wrapper alone, so it never
    connects.
    """
    if conn.in_atomic_block:
        return False
    if conn.connection is None:
        return bool(conn.settings_dict["AUTOCOMMIT"])
    return bool(conn.autocommit)


def _reason(exc: BaseException) -> str:
    """An exception as one line of a log message."""
    return " ".join(str(exc).split()) or type(exc).__name__


def _positive_seconds(value: Any) -> float | None:
    """A connect_timeout from OPTIONS as positive seconds, or None for none."""
    try:
        seconds = float(value)
    except (TypeError, ValueError):
        return None
    return seconds if seconds > 0 else None


# The deadline _connection_by_deadline's connections open by, for the thread
# that is opening one. Set by _Driver.connect() before every connect.
_connect_deadline = threading.local()


def _connect_by(deadline: float, gen: Generator[Any, Any, Any]) -> Any:
    """
    Run psycopg's connection generator `gen` to the end, waiting on its
    socket here, and give up at `deadline`, on time.monotonic().

    psycopg bounds a connection with connect_timeout, and neither way it
    applies it is a deadline. Before 3.2 it is how long each step of the
    handshake may wait, so a server that answers every step slowly takes a
    multiple of it. From 3.2 it bounds each attempt, and there is one
    attempt per host and per address a host name resolves to, so two
    stalled hosts take twice as long. Waiting here, against one deadline
    for every step of every attempt, is what makes it one. The generator is
    closed however this ends, which finishes any connection it had started,
    so nothing it opened outlives the deadline. Resolving a host name
    blocks in the resolver and is not covered.
    """
    from psycopg.errors import ConnectionTimeout

    try:
        with closing(gen), selectors.DefaultSelector() as selector:
            if time.monotonic() >= deadline:
                raise ConnectionTimeout("connection timeout expired")
            fileno, events = next(gen)
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise ConnectionTimeout("connection timeout expired")
                selector.register(fileno, events)
                ready = selector.select(remaining)
                selector.unregister(fileno)
                if ready:
                    fileno, events = gen.send(ready[0][1])
    except StopIteration as done:
        return done.value


# The deadline by which every reply on one of _connection_by_deadline's
# connections must arrive, for the thread whose `at` is set; unset, they wait
# as psycopg waits. Only _answering_by sets it.
_reply_deadline = threading.local()


def _reply_by(deadline: float, gen: Generator[Any, Any, Any], pgconn: Any) -> Any:
    """
    Run one of psycopg's generators for a statement on `pgconn` to the end,
    waiting on its socket here, and give up at `deadline`, on
    time.monotonic().

    psycopg waits for a reply for as long as it takes: a server that
    accepted the statement and never answers holds the caller forever,
    whatever connect_timeout says. Giving up leaves the connection part way
    through the protocol, with a reply that may still arrive, so it is
    finished here and cannot be used again.
    """
    import psycopg

    fileno = pgconn.socket
    try:
        with selectors.DefaultSelector() as selector:
            waiting_for = next(gen)
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    with suppress(Exception):
                        gen.close()
                    pgconn.finish()
                    raise psycopg.OperationalError(
                        "no reply from the server by the deadline"
                    )
                selector.register(fileno, waiting_for)
                ready = selector.select(remaining)
                selector.unregister(fileno)
                if ready:
                    waiting_for = gen.send(ready[0][1])
    except StopIteration as done:
        return done.value


@functools.cache
def _connection_by_deadline() -> type[Any]:
    """
    psycopg's Connection, opening by the calling thread's _connect_deadline,
    and waiting for each reply by its _reply_deadline when that is set.

    psycopg's connect() makes one attempt per host and address, and the
    hook for an attempt moved in psycopg 3.3.10. Up to 3.3.9 connect()
    waits on the generator _connect_gen returns; this class does the
    waiting itself, through _connect_by, and hands psycopg's own wait a
    generator that has already finished. From 3.3.10 connect() calls
    _connect_attempt with a timeout for the attempt; this class leaves the
    waiting to psycopg, with that timeout cut to what is left of the
    deadline, and refuses an attempt once the deadline has passed. Each
    version calls only its own hook. Every statement waits through the
    connection's wait(), which _reply_by takes over while a reply deadline
    is set.
    """
    import psycopg

    class ConnectionByDeadline(psycopg.Connection[Any]):
        @classmethod
        def _connect_gen(cls, conninfo: str = "", **kwargs: Any) -> Any:
            # psycopg 3.1 to 3.3.9. Reached through Any, because psycopg
            # 3.3.10 no longer defines it and a type checker reading that
            # release would refuse the call.
            base: Any = super()
            conn = _connect_by(
                _connect_deadline.at, base._connect_gen(conninfo, **kwargs)
            )
            yield from ()
            return conn

        @classmethod
        def _connect_attempt(cls, conninfo: str, *, timeout: float) -> Any:
            # psycopg 3.3.10 and later. psycopg's own wait runs the attempt
            # and ends it at `timeout`, its bound from connect_timeout. Cut
            # to what is left of the deadline, the attempt ends by whichever
            # comes first.
            from psycopg.errors import ConnectionTimeout

            remaining = _connect_deadline.at - time.monotonic()
            if remaining <= 0:
                raise ConnectionTimeout("connection timeout expired")
            base: Any = super()
            bound = min(timeout, remaining) if timeout and timeout > 0 else remaining
            return base._connect_attempt(conninfo, timeout=bound)

        def wait(self, gen: Any, *args: Any, **kwargs: Any) -> Any:
            deadline = getattr(_reply_deadline, "at", None)
            if deadline is None:
                return super().wait(gen, *args, **kwargs)
            return _reply_by(deadline, gen, self.pgconn)

    return ConnectionByDeadline


class _Driver:
    """
    psycopg as one wrapper sees it: connect() opens by its owner's deadline,
    or `budget` seconds from the call when the owner has none nearer.
    Django reads the exception classes and the rest of the driver through
    the same attribute, so everything else is psycopg's own.
    """

    def __init__(self, owner: "_OwnConnection") -> None:
        import psycopg

        self._psycopg = psycopg
        self._owner = owner

    def __getattr__(self, name: str) -> Any:
        return getattr(self._psycopg, name)

    def connect(self, *args: Any, **kwargs: Any) -> Any:
        owner = self._owner
        deadline = min(owner.deadline, time.monotonic() + owner.budget)
        if time.monotonic() >= deadline:
            # Refused here, because the class's connect hooks are reached only
            # after psycopg has resolved the host names, and resolving one can
            # block.
            raise self._psycopg.errors.ConnectionTimeout("connection timeout expired")
        _connect_deadline.at = deadline
        return _connection_by_deadline().connect(*args, **kwargs)


class _Checkout:
    """
    Django's pool for `alias` as one wrapper sees it: a checkout waits at
    most `wait` seconds, where Django's own waits the pool's timeout. With
    `once`, only the first checkout reaches the pool, and a reconnect after
    that connection was given back fails at once.
    """

    def __init__(self, pool: Any, wait: float, *, once: bool = False) -> None:
        self._pool = pool
        self._wait = wait
        self._once = once
        self._taken = False

    def open(self) -> None:
        self._pool.open()

    def getconn(self) -> Any:
        if self._once and self._taken:
            import psycopg

            raise psycopg.OperationalError(
                "no reconnect: the one connection this block could take from "
                "the pool was given back"
            )
        self._taken = True
        return self._pool.getconn(timeout=self._wait)


class _OwnConnection:
    """
    A connection of the calling thread's own to a pooled PostgreSQL alias,
    outside Django's pool, opened by a deadline; and, for when it cannot
    be, a connection from the pool for the length of one block.

    `wrapper` is a new wrapper for the alias, built from its settings with
    "pool" taken out of OPTIONS, so the rest of the project's connection
    settings still apply. The settings are copied rather than edited,
    because every other wrapper for the alias reads the same dictionary.

    The one setting changed is connect_timeout, and only in the copy. The
    deadline is `budget` seconds, or a shorter positive connect_timeout
    from OPTIONS; a longer one does not lengthen it. _Driver holds the
    connection to that deadline. connect_timeout becomes the deadline
    rounded up to whole seconds, and no less than libpq's minimum, so that
    psycopg bounds each attempt by itself as well.
    """

    def __init__(self, wrapper: Any, budget: float) -> None:
        options = {
            name: value
            for name, value in wrapper.settings_dict["OPTIONS"].items()
            if name != "pool"
        }
        configured = _positive_seconds(options.get("connect_timeout"))
        self.budget = budget if configured is None else min(budget, configured)
        self.deadline = math.inf
        options["connect_timeout"] = max(
            LIBPQ_MIN_CONNECT_TIMEOUT, math.ceil(self.budget)
        )
        wrapper.settings_dict = {**wrapper.settings_dict, "OPTIONS": options}
        wrapper.Database = _Driver(self)
        self.alias: str = wrapper.alias
        self.wrapper = wrapper

    @property
    def is_open(self) -> bool:
        return self.wrapper.connection is not None

    def connect_by(self, deadline: float) -> None:
        """
        From now until the next call, any connection this opens gives up at
        `deadline`, whether open() asks for it or Django reconnects by
        itself. Once `deadline` has passed, every one fails at once.
        """
        self.deadline = deadline

    def open(self, deadline: float) -> None:
        """
        Open the connection unless it is open, giving up at `deadline`,
        which then holds for any reconnect until the next call.
        """
        self.connect_by(deadline)
        if self.is_open:
            return
        try:
            self.wrapper.ensure_connection()
        except BaseException:
            # One that failed while Django was setting it up is not one to
            # reuse on the next attempt.
            self.close()
            raise

    def close(self) -> None:
        """Close the connection if it is open, quietly."""
        with suppress(Error):
            self.wrapper.close()

    @contextmanager
    def borrowed(self, wait: float, *, reconnect: bool = True) -> Iterator[None]:
        """
        Run the block on a connection from the alias's pool, waiting at
        most `wait` for it, and give it back as the block ends, whether it
        returns or raises. Raises from the checkout when there is none.
        Without `reconnect`, the block gets that one connection and no
        other: once Django has given it back, as it can after the
        connection stops working, a query that would check out another
        fails at once.

        Django's own wrapper checks out with the pool's timeout, 30 s
        unless configured, which is the wait to be avoided. The block's
        wrapper is a new one whose `pool` bounds the checkout: Django looks
        its pool up in _connection_pools, and an instance attribute of that
        name is found first. Everything else is Django's, from the checkout
        and the setup of a pooled connection to giving it back on close.
        The connection is never kept past the block, and is never a task
        thread's.
        """
        before = connections[self.alias]
        wrapper: Any = connections.create_connection(self.alias)
        checkout = _Checkout(wrapper.pool, wait, once=not reconnect)
        wrapper._connection_pools = {self.alias: checkout}
        connections[self.alias] = wrapper
        try:
            wrapper.ensure_connection()
            yield
        finally:
            connections[self.alias] = before
            wrapper.close()


@contextmanager
def _outside_the_pool(
    alias: str, budget: float = OWN_CONNECTION_DEADLINE
) -> Iterator[_OwnConnection | None]:
    """
    Give the calling thread a connection to `alias` of its own for the
    block, outside Django's PostgreSQL connection pool when that is on, and
    yield it, or yield None when there is no such pool.

    The pool is one per process and every thread draws from it. A task
    holds its thread's connection from its first query to the end of the
    attempt, so once the task threads and the poll loop have taken the
    whole pool, the renewal thread waits out the pool timeout on every
    tick: the leases it keeps expire under running work, the reaper
    requeues the rows, and bodies that already ran run again. The
    watchdog's stuck-attempt write waits the same way and holds the
    recycle back. Neither may queue behind the work it protects.

    _OwnConnection says how the connection is built and opened; `budget`
    is its deadline. The pool itself is never touched. Whatever the thread
    had for the alias before is put back afterwards, however the block
    ends.

    Anything other than PostgreSQL with a pool _pool_options recognises
    runs the block on the thread's ordinary connection.
    """
    pooled = _pool_options(alias) is not None
    wrapper = connections.create_connection(alias) if pooled else None
    if wrapper is None or wrapper.vendor != "postgresql":
        yield None
        return
    own = _OwnConnection(wrapper, budget)
    before = [c for c in connections.all(initialized_only=True) if c.alias == alias]
    connections[alias] = own.wrapper
    try:
        yield own
    finally:
        if before:
            connections[alias] = before[0]
        else:
            del connections[alias]
        own.wrapper.close()


@contextmanager
def _answering_by(alias: str, deadline: float) -> Iterator[bool]:
    """
    Give the calling thread a connection to `alias` of its own for the
    block, one that cannot wait on the server without limit; yield True.
    Yield False on any other database, and the block runs on the thread's
    ordinary connection.

    On PostgreSQL with psycopg 3, pooled or not, the connection is
    renewal's, _OwnConnection: outside Django's pool, and connecting by
    `deadline` or by a shorter positive connect_timeout from OPTIONS, never
    by none. A connection that opens is then held to the same deadline for
    every reply, _reply_by, so a server that stops answering after the
    connection is made cannot hold the block either.

    On MySQL, it is a new connection whose settings are a copy with
    connect_timeout, read_timeout and write_timeout at
    MYSQL_RECOVERY_TIMEOUT. The drivers enforce those per operation, so
    each wait is bounded but the block as a whole is not held to
    `deadline`. Without them PyMySQL waits for a server's greeting, and for
    every reply, as long as the socket stays open. The copy is the block's
    alone: every other wrapper for the alias reads the same settings.

    Resolving a host name is not covered. The thread's own connection is
    never used, closed or changed, and is put back afterwards, however the
    block ends; the block's is closed.
    """
    vendor = connections[alias].vendor
    if vendor == "mysql":
        wrapper = connections.create_connection(alias)
        options = {
            **wrapper.settings_dict["OPTIONS"],
            "connect_timeout": MYSQL_RECOVERY_TIMEOUT,
            "read_timeout": MYSQL_RECOVERY_TIMEOUT,
            "write_timeout": MYSQL_RECOVERY_TIMEOUT,
        }
        wrapper.settings_dict = {**wrapper.settings_dict, "OPTIONS": options}
    elif vendor == "postgresql":
        from django.db.backends.postgresql.psycopg_any import is_psycopg3

        if not is_psycopg3:
            yield False
            return
        own = _OwnConnection(
            connections.create_connection(alias),
            max(deadline - time.monotonic(), 0.0),
        )
        own.connect_by(deadline)
        wrapper = own.wrapper
        _reply_deadline.at = deadline
    else:
        yield False
        return
    before = [c for c in connections.all(initialized_only=True) if c.alias == alias]
    connections[alias] = wrapper
    try:
        yield True
    finally:
        _reply_deadline.at = None
        if before:
            connections[alias] = before[0]
        else:
            del connections[alias]
        with suppress(Error):
            wrapper.close()


def _every(interval: float, stop: Event, tick: Callable[[], object]) -> None:
    """
    Call `tick` every `interval` seconds until `stop` is set, timed from the
    start of one call to the start of the next. The first is due `interval`
    after this is called.

    Timed from the end instead, every tick would push the next one out by
    its own length. A lease renewal that spends its whole connection
    deadline, which below a 15 s lease is the interval itself, would put
    the next attempt an interval after that, past a lease three intervals
    long. A tick that runs past its interval is followed by the next one at
    once, timed from its own start, so ticks never overlap and none is made
    up for later. The wait between them is stop.wait, so setting `stop`
    ends it at once.
    """
    started = time.monotonic()
    while not stop.wait(max(0.0, started + interval - time.monotonic())):
        started = time.monotonic()
        tick()


class _RenewalReport:
    """
    What lease renewal on a pooled PostgreSQL database logs about where its
    connection came from: each change, once, rather than every renewal.

    Renewal starts out on a connection of its own. The first renewal that
    is not on it, whether the pool served it or nothing did, is a warning
    naming why its own could not be had and what became of the pool.
    Further renewals through the pool are debug lines. Renewals that got no
    connection at all are a warning when they start and then a summary at
    most every MISSED_RENEWAL_REPORT_INTERVAL seconds, with the number
    missed since the last line. The first renewal back on its own
    connection is an info line with the totals. `clock` is time.monotonic
    outside tests.
    """

    def __init__(
        self, worker_id: str, clock: Callable[[], float] = time.monotonic
    ) -> None:
        self.worker_id = worker_id
        self.clock = clock
        self.path = "own"
        self.through_pool = 0
        self.missed_total = 0
        self.unreported = 0
        self.reported_at = -math.inf

    def own(self) -> None:
        """A renewal on the thread's own connection."""
        if self.path != "own":
            logger.info(
                "Worker %s renews its leases on its own connection again, "
                "after %d renewals through the connection pool and %d missed",
                self.worker_id,
                self.through_pool,
                self.missed_total,
                extra={
                    "event": "lease_renew_recovered",
                    "worker_id": self.worker_id,
                    "fallback_renewals": self.through_pool,
                    "missed_renewals": self.missed_total,
                },
            )
        self.path = "own"
        self.through_pool = self.missed_total = self.unreported = 0

    def pool(self, why: str) -> None:
        """A renewal through the pool, because of `why`."""
        self.through_pool += 1
        if self.path == "own":
            logger.warning(
                "Worker %s could not get a connection of its own for lease "
                "renewal (%s), and renewed through the connection pool "
                "instead. It tries its own again at every renewal",
                self.worker_id,
                why,
                extra={
                    "event": "lease_renew_degraded",
                    "worker_id": self.worker_id,
                    "error": why,
                    "fallback": "succeeded",
                },
            )
        else:
            logger.debug(
                "Worker %s renewed its leases through the connection pool (%s)",
                self.worker_id,
                why,
                extra={
                    "event": "lease_renew_fallback",
                    "worker_id": self.worker_id,
                    "error": why,
                },
            )
        self.path = "pool"

    def missed(self, why: str, pool_why: str) -> None:
        """No renewal: not on its own connection (`why`) nor the pool's."""
        self.missed_total += 1
        self.unreported += 1
        now = self.clock()
        was, self.path = self.path, "none"
        if was == "own":
            logger.warning(
                "Worker %s could not get a connection of its own for lease "
                "renewal (%s), nor one from the connection pool (%s), so this "
                "renewal is missed. It tries both again at every renewal",
                self.worker_id,
                why,
                pool_why,
                extra={
                    "event": "lease_renew_degraded",
                    "worker_id": self.worker_id,
                    "error": why,
                    "fallback": "failed",
                    "fallback_error": pool_why,
                },
            )
        elif now - self.reported_at >= MISSED_RENEWAL_REPORT_INTERVAL:
            logger.warning(
                "Worker %s missed %d lease renewal(s) since it last said so: "
                "no connection of its own (%s), and none from the connection "
                "pool (%s)",
                self.worker_id,
                self.unreported,
                why,
                pool_why,
                extra={
                    "event": "lease_renew_missed",
                    "worker_id": self.worker_id,
                    "missed": self.unreported,
                    "error": why,
                    "fallback_error": pool_why,
                },
            )
        else:
            return
        self.reported_at = now
        self.unreported = 0


def _new_worker_id(suffix: str) -> str:
    """A worker id for this process: host, pid, a random part, then `suffix`."""
    return f"{socket.gethostname()[:40]}-{os.getpid()}-{get_random_string(8)}{suffix}"


class Worker:
    """
    Claims READY tasks and executes them, at least once.

    One worker holds the lease on a task at a time, and the lease number
    fences the row rather than the execution: two workers cannot write the
    same row, and two threads can still be inside the same task body, which
    the production page sets out in full. Task bodies are idempotent, the same
    as under any at-least-once queue.

    Claiming uses a single UPDATE ... SKIP LOCKED ... RETURNING statement on
    PostgreSQL, SELECT ... FOR UPDATE SKIP LOCKED where another database
    supports it, and otherwise an optimistic compare-and-set UPDATE keyed on
    (status=READY, attempts, lease_epoch), which is atomic on every backend
    including SQLite. Every path folds the per-attempt bookkeeping (attempts,
    started_at, last_attempted_at, worker_ids) into the claim UPDATE itself,
    so a worker that dies mid-task has already consumed the attempt and
    attempts always equals len(worker_ids).

    The lease has three parts, and they only work together:

    - Every claim increments lease_epoch in the claim UPDATE, so the number
      names one execution rather than one task.
    - Every finish write carries that number in its WHERE clause, so a
      worker that was reaped off a row writes nothing instead of writing
      over whoever holds it now. It is fenced by arithmetic, not by timing,
      so no pause is long enough to defeat it.
    - While a worker is executing, it attempts to refresh locked_at every
      LOCK_TIMEOUT / 3 seconds, one statement covering every in-flight row
      but those claimed inside a caller's atomic block, _renewable.
      The lease holds only while that statement reaches the database on
      time; a running worker can still lose its lease.

    The lease's own timestamps come from the database (Now(), or
    STATEMENT_TIMESTAMP() in the raw claim) rather than from each process,
    so a lease written on one host and judged on another is judged against
    one clock. Under USE_TZ=False they come from the worker instead, because
    the database's clock and the columns disagree there; _lease_now says why.
    run_after is the documented exception under any setting; _ready_queryset
    says why.

    When the backend's OPTIONS define SCHEDULES, every worker also
    dispatches recurring ticks alongside its polling; the unique constraint
    on OxScheduleTick makes that safe with any number of workers.
    """

    def __init__(
        self,
        *,
        backend_alias: str = DEFAULT_TASK_BACKEND_ALIAS,
        queues: list[str] | None = None,
        concurrency: int = 1,
        poll_interval: float = 1.0,
        lock_timeout: float | None = None,
        reap_interval: float | None = None,
        reap_batch: int | None = None,
        recycle_drain_budget: float | None = None,
        renew_interval: float | None = None,
        schedule_interval: float | None = None,
        backoff_initial: float | None = None,
        backoff_max: float | None = None,
        worker_index: int | None = None,
        parent_pid: int | None = None,
        task_timeout: float | None = None,
        task_timeout_grace: float | None = None,
        db_alias: str | None = None,
        batch: bool = False,
        max_tasks: int | None = None,
        heartbeat_file: str | None = None,
    ) -> None:
        backend = task_backends[backend_alias]
        if not isinstance(backend, OxBackend):
            raise ImproperlyConfigured(
                f"Backend {backend_alias!r} is {type(backend).__qualname__}, "
                "not an OxBackend."
            )
        self.backend = backend
        options = backend.options
        # The budget a row gets when its task declares none. Read for its
        # validation: a worker started with --skip-checks, or built by code
        # that never runs checks, refuses an invalid MAX_ATTEMPTS here, the
        # way it refuses an invalid timeout, instead of enqueueing with it.
        _ = backend.max_attempts
        # The same for METADATA_MAX_BYTES, which every save is held to.
        self._metadata_max_bytes = backend.metadata_max_bytes
        # Empty means the backend accepts any queue name; the worker then
        # processes all queues rather than filtering.
        self.queues: list[str] = list(queues) if queues else sorted(backend.queues)
        self.concurrency = concurrency
        self.poll_interval = poll_interval
        # Both end run() through request_stop() and the normal drain, so a
        # job runner gets the same shutdown as a signal. The count is of
        # claims, not outcomes: a failed attempt and a retry's repeat claim
        # each used a slot of work.
        self.batch = batch
        self.max_tasks = max_tasks
        self._claimed = 0
        # Set when the compare-and-set claim read candidates but returned none,
        # because every candidate lost its CAS or failed ownership read-back.
        # That None does not establish an empty queue, so --batch polls again.
        # run() clears it before each claim_one(), so an override that returns
        # None without calling the base claim never inherits a stale one.
        self._claim_contended = False
        # Under a supervisor, the pid to watch: a worker whose supervisor has
        # gone (it was SIGKILLed, or died on a signal it could not forward)
        # is reparented, and drains rather than run on as an orphan.
        self.parent_pid = parent_pid
        self.lock_timeout: float = (
            lock_timeout
            if lock_timeout is not None
            else float(options.get("LOCK_TIMEOUT", 300.0))
        )
        self.reap_interval: float = (
            reap_interval
            if reap_interval is not None
            else min(30.0, max(self.lock_timeout / 2, 1.0))
        )
        # Rows one reap pass may touch, on either branch. The requeue
        # branch names what it requeues in its record and the exhausted
        # branch writes a record specific to each row, so both take rows
        # in bounded batches and leave the remainder to the next pass.
        self.reap_batch: int = (
            reap_batch if reap_batch is not None else REAP_BATCH_DEFAULT
        )
        if self.reap_batch < 1:
            # A zero slices to nothing, so the reaper would retire no
            # exhausted row ever and leave them RUNNING for good, silently.
            raise ImproperlyConfigured(
                f"reap_batch must be at least 1, got {self.reap_batch!r}."
            )
        # How long a recycling worker waits on its healthy in-flight tasks
        # before leaving them to the reaper. See _drain for why this is the
        # lease and not a number of its own.
        self.recycle_drain_budget: float = (
            recycle_drain_budget
            if recycle_drain_budget is not None
            else self.lock_timeout
        )
        # Renewal ticks are scheduled start-to-start. Unless the 0.1 s
        # floor applies, three default intervals equal the lease.
        # One missed tick leaves another before expiry. After two misses,
        # the next tick is at the lease boundary, with no renewal margin.
        # An overrun starts the next tick immediately, without catch-up.
        self.renew_interval: float = (
            renew_interval
            if renew_interval is not None
            else max(self.lock_timeout / 3, 0.1)
        )
        # Cron granularity is a minute; checking around once a second keeps
        # dispatch latency low for one cheap aggregate query per pass.
        self.schedule_interval: float = (
            schedule_interval
            if schedule_interval is not None
            else max(1.0, min(self.poll_interval, 30.0))
        )
        self._schedule_source = schedule_source_from_options(options, backend_alias)
        # Kept as an attribute because it is public and has been since 0.1.0.
        # It is the source's answer at construction, which for the default
        # settings source is its answer forever. Dispatch asks the source
        # rather than reading this, so a source that changes is not stale
        # here in any way that matters.
        self.schedules = self._schedule_source.schedules()
        #: The last dropped tick reported for each schedule. A dropped tick
        #: writes no row, so nothing else stops it being recomputed and
        #: re-reported on every pass until its next tick comes due, which
        #: for a daily schedule is a warning a second for a day on the one
        #: event the documentation says to alert on. Dispatch only ever
        #: considers a schedule's latest tick, so one entry per schedule is
        #: the whole of what has to be remembered.
        self._dropped_reported: dict[str, datetime] = {}
        collisions = schedule_name_collisions(backend_alias)
        if collisions:
            name, other_alias = collisions[0]
            raise ImproperlyConfigured(
                f"Schedule name {name!r} is defined on both the "
                f"{backend_alias!r} and {other_alias!r} backends; schedule "
                "names must be unique across backends."
            )
        # The retry delay for every failure a task's own backoff does not
        # decide: tasks that declare none, a backoff that raised or answered
        # something unusable, and attempts that never reached the task.
        self.backoff_initial: float = _backoff_seconds(
            backoff_initial, options, "BACKOFF_INITIAL", 5.0
        )
        self.backoff_max: float = _backoff_seconds(
            backoff_max, options, "BACKOFF_MAX", 600.0
        )
        # TASK_TIMEOUT, the per-queue TASK_TIMEOUTS and TASK_TIMEOUT_GRACE,
        # validated the same way the system check validates them. The
        # keywords override the default and the grace; per-queue values
        # still come from the options. A task's own timeout wins over both
        # for its attempts; see TaskTimeouts.for_attempt.
        if task_timeout is not None:
            options = {**options, "TASK_TIMEOUT": task_timeout}
        if task_timeout_grace is not None:
            options = {**options, "TASK_TIMEOUT_GRACE": task_timeout_grace}
        self.timeouts = task_timeouts_from_options(options, backend.queues)
        # The index is the slot number under `ox_worker --processes N`, so a
        # log line or a worker_ids entry names the slot as well as the pid.
        # It rides on the id rather than replacing the random part; a
        # restarted slot is a new worker and must not inherit the old lease.
        # A child of os.fork() gets a new id with the same suffix;
        # _after_fork_in_child.
        self._worker_id_suffix = "" if worker_index is None else f"-{worker_index}"
        self.worker_id = _new_worker_id(self._worker_id_suffix)
        # The process this Worker's id and locks belong to; _in_own_process.
        self._pid = os.getpid()
        # Updated at the head of every poll and drain pass and before each
        # claim, and nowhere else; django_ox.heartbeat says what a fresh file
        # does and does not prove.
        # The path is this process's own: ox_worker adds the slot suffix
        # under a supervisor before it gets here.
        self.heartbeat_file = heartbeat_file
        self._heartbeat = (
            HeartbeatFile(heartbeat_file, owner=f"Worker {self.worker_id}")
            if heartbeat_file
            else None
        )
        self._stop = Event()
        # Resolved once, here, and every statement this worker runs goes to
        # it. ox_worker --database sets it; otherwise it is the alias the
        # router sends OxTask writes to.
        self._db_alias = (
            db_alias if db_alias is not None else router.db_for_write(OxTask)
        )
        #: Rate-limits what dispatch failures log; _DispatchReport says how.
        self._dispatch_report = _DispatchReport(self.worker_id, self._db_alias)
        # (pk, lease_epoch) of every execution running right now, added and
        # removed by execute(). Renewal reads it rather than renewing
        # everything stamped with this worker_id, so a row whose execution
        # is gone stops being renewed and the reaper can still recover it.
        self._in_flight: set[tuple[Any, int]] = set()
        self._in_flight_lock = Lock()
        # The entries of _in_flight whose claim run_once() made inside its
        # caller's atomic block, under the same lock. Such a claim is the
        # caller's uncommitted write. No other connection can see its lease,
        # so renewing it protects nothing, and its row is locked by the
        # caller's transaction, so on MySQL a renewal that names it waits for
        # that transaction and renews no other row of this Worker's until it
        # ends. Renewal leaves these rows out, _renewable, and nothing else
        # reads this set: such a row is in _in_flight like any other, so a
        # look for a claim that raised still knows it, and it moves through
        # _handed_off and _unsettled as every claim does. execute() adds an
        # entry in the step that puts it in _in_flight, and each step that
        # takes it out of there removes it, so this never names an
        # execution that is not in flight.
        self._in_callers_atomic_block: set[tuple[Any, int]] = set()
        # How execute() learns that its claim was made inside the caller's
        # atomic block, with no argument that an override or a wrapper of
        # execute() written to its 1.7.0 signature would refuse. Under the
        # same lock, one entry per run_once() that claimed inside its
        # caller's atomic block and is calling execute() for that claim:
        # (thread ident, pk, lease_epoch), under a key of the call's own.
        # run_once() adds it just before the call. The base execute() takes
        # the entry of its own thread and pair in the step that puts the
        # pair in flight and records it above, and run_once() drops its own
        # entry when the call returns or raises, so an override that raises,
        # or returns without calling the base execute(), leaves nothing
        # behind. A call drops only its own entry and a nested call adds one
        # of its own, so no call overwrites, takes or drops another's.
        self._claimed_in_callers_atomic_block: dict[object, tuple[int, Any, int]] = {}
        # Two more sets of (pk, lease_epoch), under the same lock, which
        # together with _in_flight name every claim of this worker that
        # returned and may still be RUNNING under its id. _recover_claims
        # releases a row of this worker's only when it is in none of them.
        #
        # _handed_off: a claim that returned and whose execution has not
        # registered yet. Added on the claiming thread before the row is
        # submitted, and moved into _in_flight by execute() in one step,
        # because a pool thread registers only after a thread handoff and
        # its own connection setup, and a row in neither set there would
        # look exactly like one whose claim raised.
        #
        # _unsettled: an execution that ended without its outcome recorded,
        # or that the watchdog took off its thread. Its body ran, or may
        # have, so its row must never be released as a claim that did not
        # happen.
        #
        # A look drops an entry of either only when it reads that the claim
        # is over, which can never become untrue: _recover_claims. An entry
        # whose row no look can see stays, however long.
        self._handed_off: set[tuple[Any, int]] = set()
        self._unsettled: set[tuple[Any, int]] = set()
        # The claim fence. A look that ran while a claim was on its way back
        # would find that claim's row RUNNING under this worker's id and in
        # none of the sets above. So every claim, run()'s, run_once()'s and
        # the base claim_one()'s, counts itself in flight and moves the
        # generation on before it claims, and counts itself out only once
        # the row it returned is in _handed_off; a look makes no read while
        # a claim is in flight, and releases nothing if the generation moved
        # while it read. The lock guards those two numbers and nothing else,
        # and is never held across a database call: a claim that waits on
        # the database, an override's own statements after the base claim
        # included, holds up no other claim of this worker's. Claims made
        # inside claims count twice, which is what an override that calls
        # the base claim_one() does. _claiming, _recover_claims.
        #
        # A claim can run on a task's thread, under a timeout, so claims and
        # looks take the raw lock the way _disarm takes the injection lock
        # below, never through the Condition: its with statement is Python,
        # and an exception delivered inside it leaves the lock held. The
        # Condition is for the stop-time look's wait alone,
        # _recover_claims_by.
        self._fence_lock = Lock()
        self._fence = Condition(self._fence_lock)
        self._claims_in_flight = 0
        self._claim_generation = 0
        # time.monotonic() of the most recent claim_one() that raised a
        # database error on a connection the worker owned, while no look
        # since has settled it; None otherwise. See _recover_claims.
        self._claim_unconfirmed_at: float | None = None
        # Thread ident -> the attempt running on that thread under a
        # timeout. The lock is the injection lock: the watchdog injects only
        # while it holds the lock and the entry is present, and the runner
        # removes the entry under the same lock, so an injection can never
        # be aimed at a thread that has already left the task.
        #
        # Pool threads take the raw lock, never the Condition. An injected
        # exception lands at the next bytecode, and Condition.__enter__ is
        # Python: an exception delivered inside it, after the acquire and
        # before the with statement has installed its exit, leaves the lock
        # held forever. The C lock closes most of that gap, but from Python
        # 3.14 the with statement itself acquires one instruction before
        # its cleanup is installed, so the injectable path in _disarm takes
        # the lock through an explicit try/finally built around a single
        # indivisible acquire instead.
        self._watches: dict[int, _Watch] = {}
        self._watch_lock = Lock()
        self._watch_cv = Condition(self._watch_lock)
        self._watchdog: Thread | None = None
        # Pool threads the backstop gave up on, as ident -> the attempt it was
        # running when we gave up. The drain does not wait for those; they die
        # with the process. The attempt is part of the key because a pool
        # thread is reused: its ident stays alive and idle after a stuck task
        # finally returns, and again under the next task, so an ident alone
        # cannot say whether the thread is still inside the work we abandoned.
        self._stuck: dict[int, tuple[Any, int]] = {}
        # What each pool thread is executing right now, ident -> attempt.
        # Present only for the duration of an attempt.
        self._running_on: dict[int, tuple[Any, int]] = {}
        self._recycling = False
        # Set once the worker has said that a tracing tool is holding
        # timeouts to the backstop, so it is said once and not per attempt.
        self._backstop_only_notice = False
        # Said once per worker, not once per claim.
        self._claim_filter_notice = False
        self._backstop_only_lock = Lock()
        # The running attempt's policy, per pool thread; see _AttemptPolicy.
        # On the watchdog's thread, the metadata handle of the stuck attempt
        # it is recording; see _handle_stuck.
        self._attempt_local = threading.local()
        # Said at startup when the options configure a timeout, and otherwise
        # by the first attempt that arms one, which is how a worker whose
        # only timeouts are tasks' own finds out.
        if self.timeouts.enabled and _inject_async_exc is None:
            self._note_injection_unavailable()
        # Last, so a fork never finds a Worker whose __init__ has not run.
        _live_workers.add(self)

    def _in_own_process(self) -> None:
        """
        Make this Worker the current process's own, _after_fork_in_child,
        when the process is not the one it was built in or last made its
        own in: a copy made by a fork that ran no at-fork hook, as uWSGI's
        does unless told to. Called first by claim_one(), _claim(), the
        looks and run(), before any of the Worker's locks is touched, since
        an inherited one may be held forever. Costs one getpid() otherwise.
        """
        pid = os.getpid()
        if self._pid == pid:
            return
        # Taken as _claiming takes the fence: a claim's thread runs this.
        lock = _reidentifying.setdefault(pid, Lock())
        held: list[bool] = []
        try:
            held.extend(map(lock.acquire, (True,)))
            if self._pid != pid:
                self._after_fork_in_child()
        finally:
            if held:
                lock.release()

    def _after_fork_in_child(self) -> None:
        """
        Called in the child of a fork for a Worker the fork copied, by the
        at-fork hook or else by _in_own_process: make the child's copy a
        worker of its own, and leave the parent's alone. The parent keeps
        its id, its rows and its bookkeeping.

        - A new worker id, with the same slot suffix. Every row the child
          claims carries it, so neither process's look for a claim that
          raised can take the other's row for its own; _recover_claims.
        - Bookkeeping empty: _in_flight, _in_callers_atomic_block,
          _handed_off and _unsettled name the parent's executions, and so
          do the timeout watches and the maps of the parent's pool
          threads, none of which exist here. So does
          _claimed_in_callers_atomic_block, of the parent's calls. No look
          pending, no claim in flight, and no count of claims: the parent
          made those.
        - Every lock new, and every Condition and Event built on one. A
          lock another thread held when the process forked stays held in
          the child forever, with no thread left to release it. The stop
          flag keeps its state.
        - The same heartbeat file, which the child goes on updating, as a
          launcher that builds the Worker and forks it expects; what it
          reports names the child's id.
        - The dispatch report and the notices said once per worker start
          over, under the new id.

        The process is recorded last, so _in_own_process in another thread
        finds it only once everything above is in place.
        """
        self.worker_id = _new_worker_id(self._worker_id_suffix)
        self._heartbeat = (
            HeartbeatFile(self.heartbeat_file, owner=f"Worker {self.worker_id}")
            if self.heartbeat_file
            else None
        )
        stop = Event()
        if self._stop.is_set():
            stop.set()
        self._stop = stop
        self._claimed = 0
        self._claim_contended = False
        self._dispatch_report = _DispatchReport(self.worker_id, self._db_alias)
        self._in_flight = set()
        self._in_flight_lock = Lock()
        self._in_callers_atomic_block = set()
        self._claimed_in_callers_atomic_block = {}
        self._handed_off = set()
        self._unsettled = set()
        self._fence_lock = Lock()
        self._fence = Condition(self._fence_lock)
        self._claims_in_flight = 0
        self._claim_generation = 0
        self._claim_unconfirmed_at = None
        self._watches = {}
        self._watch_lock = Lock()
        self._watch_cv = Condition(self._watch_lock)
        self._watchdog = None
        self._stuck = {}
        self._running_on = {}
        self._recycling = False
        self._backstop_only_notice = False
        self._claim_filter_notice = False
        self._backstop_only_lock = Lock()
        self._pid = os.getpid()

    # -- logging -----------------------------------------------------------

    def _log_extra(
        self, event: str, db_task: OxTask, **extra: object
    ) -> dict[str, object]:
        """
        Stable extra keys for JSON log handlers. Every task lifecycle
        record carries at least these; the keys are documented on the
        Monitoring page and must not change casually.
        """
        return {
            "event": event,
            "task_id": str(db_task.id),
            "task_path": db_task.task_path,
            "queue": db_task.queue_name,
            "attempt": db_task.attempts,
            "worker_id": self.worker_id,
            **extra,
        }

    # -- claiming ----------------------------------------------------------

    def claim_filter_q(self) -> Q | None:
        """
        An extra condition on what this worker may claim, or None.

        Applied to the candidate queryset on the two claim paths that build
        one. claim_filter_sql() is the same condition for the path that does
        not. A subclass that overrides this hook alone keeps its condition on
        every database: on PostgreSQL the worker takes the
        ``SELECT ... FOR UPDATE SKIP LOCKED`` path, which applies it, and logs
        ``claim_filter_sql_missing`` once.
        """
        return None

    def claim_filter_sql(self) -> tuple[str, dict[str, Any]]:
        """
        claim_filter_q() as a WHERE fragment and its parameters, for the
        PostgreSQL claim, which builds its own SQL.

        The fragment is appended to the candidate select's conditions as a
        bare ``AND ...`` conjunct against the task table, so it carries its
        own leading separator. That placement is the contract; the statement
        it lands in is not. Returning ("", {}) leaves the emitted SQL
        unchanged.
        """
        return "", {}

    def _postgresql_honours_the_claim_filter(self) -> bool:
        """
        May the single-statement PostgreSQL claim be used?

        Only when this worker's claim filter reaches it. The fast path builds
        its own SQL, so it reads `claim_filter_sql()` and knows nothing about
        `claim_filter_q()`. A subclass that overrides the queryset hook alone
        would narrow SQLite and MySQL and claim the very rows it meant to
        exclude on PostgreSQL, with nothing raised and nothing logged: a
        condition that holds on two databases and does nothing on the third.

        Falling back to the `SELECT ... FOR UPDATE SKIP LOCKED` path rather
        than refusing to start. Both hooks are a published stability surface,
        so a subclass that works today on two databases has to keep working;
        it gives up one statement per claim on PostgreSQL and gets the
        exclusion it asked for. A subclass that implements both keeps the fast
        path.
        """
        if self.claim_filter_q() is None:
            return True
        fragment, _ = self.claim_filter_sql()
        if fragment:
            return True
        if not self._claim_filter_notice:
            self._claim_filter_notice = True
            logger.warning(
                "%s overrides claim_filter_q() but not claim_filter_sql(), so "
                "the single-statement PostgreSQL claim cannot apply it. Using "
                "the SELECT ... FOR UPDATE SKIP LOCKED path instead, which "
                "costs one extra statement per claim. Implement "
                "claim_filter_sql() to keep the faster path.",
                type(self).__name__,
                extra={
                    "event": "claim_filter_sql_missing",
                    "worker_id": self.worker_id,
                    "worker_class": type(self).__name__,
                },
            )
        return False

    def _ready_queryset(self) -> QuerySet[OxTask]:
        # run_after stays on process time, on both sides of this comparison
        # and in the retry that writes it. Database-side time is the right
        # clock for the lease, but not here: on SQLite, Now() renders
        # milliseconds and Now() + interval renders microseconds, and text
        # comparison then reads "12:00:00.604000" as later than
        # "12:00:00.604", so a retry written with no backoff is not eligible
        # for up to a millisecond. Skew in run_after
        # only makes a retry early or late; mixing the two clocks across a
        # comparison would be worse than either clock consistently.
        #
        # Where the claim is compare-and-set, its candidates name the metadata
        # column without reading it, since that claim reads them with the
        # column deferred. A table that migration 0009 has not reached then
        # refuses the read, so the claim fails before it writes anything.
        # Deferred and not named, the claim would commit its UPDATE and only
        # then fail to read the row back, leaving it RUNNING with an attempt
        # charged and nothing to run it. The locking read reads the whole row,
        # which names the column already.
        queryset = (
            OxTask.objects.using(self._db_alias)
            .filter(status=OxTask.Status.READY)
            .filter(Q(run_after__isnull=True) | Q(run_after__lte=timezone.now()))
        )
        if self.queues:
            queryset = queryset.filter(queue_name__in=self.queues)
        extra = self.claim_filter_q()
        if extra is not None:
            queryset = queryset.filter(extra)
        conn = connections[self._db_alias]
        if not conn.features.has_select_for_update_skip_locked:
            queryset = queryset.annotate(**{METADATA_PROBE: _metadata_probe(conn)})
        return queryset.order_by("-priority", "enqueued_at")

    def _claim_fields(self, candidate: OxTask) -> dict[str, Any]:
        # lease_epoch is a literal rather than F("lease_epoch") + 1 so the
        # claimed value is known here without reading it back; the callers
        # both compare-and-set on the old value, which is what makes the
        # literal exact.
        return {
            "status": OxTask.Status.RUNNING,
            "locked_by": self.worker_id,
            "locked_at": _lease_now(),
            "lease_expires_at": _lease_expiry(self.lock_timeout),
            "lease_epoch": candidate.lease_epoch + 1,
            "attempts": candidate.attempts + 1,
            "started_at": candidate.started_at or _lease_now(),
            "last_attempted_at": _lease_now(),
            "worker_ids": [*candidate.worker_ids, self.worker_id],
        }

    def _claim_one_postgresql(self, run_after_cutoff: datetime) -> OxTask | None:
        # run_after_cutoff is the worker's own clock, and it is the only
        # value in this statement that is: everything the claim writes is
        # STATEMENT_TIMESTAMP(). See _ready_queryset for why run_after is
        # the exception.
        queue_clause = 'AND "queue_name" = ANY(%(queues)s)' if self.queues else ""
        extra_clause, extra_params = self.claim_filter_sql()
        # One clock stamps the lease, whichever it is. _lease_now() decides
        # which; this statement has to agree with it or the renewal and the
        # reaper are judging a column a different clock wrote.
        lease_clock = "STATEMENT_TIMESTAMP()" if settings.USE_TZ else "%(lease_now)s"
        sql = POSTGRES_CLAIM_SQL.format(
            table=OxTask._meta.db_table,
            queue_clause=queue_clause,
            extra_clause=extra_clause,
            lease_clock=lease_clock,
        )
        # db_manager, not objects.raw: a RawQuerySet routes through
        # db_for_read, and unlike select_for_update() it does not mark itself
        # for write, so Django has no way to know this SQL is an UPDATE. With a
        # read replica in the router the claim either raises on a read-only
        # standby or lands off-primary, and neither is a claim.
        rows = OxTask.objects.db_manager(self._db_alias).raw(
            sql,
            {
                "running": OxTask.Status.RUNNING,
                "ready": OxTask.Status.READY,
                "worker_id": self.worker_id,
                "worker_id_json": json.dumps([self.worker_id]),
                "now": run_after_cutoff,
                "lease_now": _lease_now() if not settings.USE_TZ else None,
                # psycopg adapts a timedelta to an interval, so this works
                # against either lease clock without branching the SQL.
                "lease_ttl": timedelta(seconds=self.lock_timeout),
                "queues": self.queues,
                **extra_params,
            },
        )
        return next(iter(rows), None)

    def claim_one(self) -> OxTask | None:
        """Atomically claim the next runnable task, or return None."""
        self._in_own_process()
        # Inside the claim fence, and registered before the claim counts
        # itself out, so a caller that claims here directly and executes the
        # row later is never taken for a claim that raised; see
        # _recover_claims.
        db_task = self._claiming(self._claim_one)
        if db_task is not None:
            logger.debug(
                "Claimed task id=%s path=%s (attempt %d/%d)",
                db_task.id,
                db_task.task_path,
                db_task.attempts,
                db_task.max_attempts,
                extra=self._log_extra("task_claimed", db_task),
            )
        return db_task

    def _claim_one(self) -> OxTask | None:
        connection = connections[self._db_alias]
        skip_locked = connection.features.has_select_for_update_skip_locked
        if (
            connection.vendor == "postgresql"
            and skip_locked
            and self._postgresql_honours_the_claim_filter()
        ):
            return self._claim_one_postgresql(timezone.now())
        if skip_locked:
            with transaction.atomic(using=self._db_alias):
                candidate = (
                    self._ready_queryset().select_for_update(skip_locked=True).first()
                )
                if candidate is None:
                    return None
                written = self._claim_fields(candidate)
                OxTask.objects.using(self._db_alias).filter(pk=candidate.pk).update(
                    **written
                )
                # The claim wrote database-side timestamps, which cannot be
                # mirrored onto the instance from here; re-read the row so
                # the instance and the row agree. The PostgreSQL path gets
                # this for free from RETURNING *.
                #
                # On the alias the claim was written to, and the alias is
                # what makes this a read of the row it just claimed.
                # Unqualified, it follows db_for_read: under a router that
                # splits reads from writes the worker is handed the row as
                # it stood before the claim, runs the task holding a lease
                # the row no longer has, and its own finish write is fenced
                # out. This branch is every claim on MySQL and MariaDB.
                #
                # Only the columns the claim wrote are read back. The locking
                # read loaded the rest, under the row lock this transaction
                # still holds, metadata among them, which is read once.
                candidate.refresh_from_db(using=self._db_alias, fields=list(written))
                return candidate
        # Optimistic compare-and-set. attempts and lease_epoch double as
        # version counters: if another worker claimed (and possibly
        # requeued) the row between the fetch and this UPDATE, both have
        # moved and the literal bookkeeping values below cannot stomp its
        # writes.
        read_any = False
        # Read without metadata. A candidate here is only compared and
        # counted, and up to CLAIM_BATCH_SIZE are read to claim one: the row
        # an attempt runs with is the one _reload_claimed reads back, whole.
        for candidate in self._ready_queryset().defer("metadata")[:CLAIM_BATCH_SIZE]:
            read_any = True
            granted_epoch = candidate.lease_epoch + 1
            claimed = (
                OxTask.objects.using(self._db_alias)
                .filter(
                    pk=candidate.pk,
                    status=OxTask.Status.READY,
                    attempts=candidate.attempts,
                    lease_epoch=candidate.lease_epoch,
                )
                .update(**self._claim_fields(candidate))
            )
            if claimed:
                held = self._reload_claimed(candidate.pk, granted_epoch)
                if held is None:
                    continue
                return held
        # Every candidate went to another claimer, but the read only ever
        # looks at CLAIM_BATCH_SIZE rows and more may be due behind them. The
        # SKIP LOCKED paths never come back empty while an unlocked row is
        # due, so only this one has to say so.
        if read_any:
            self._claim_contended = True
        return None

    def _reload_claimed(self, pk: uuid.UUID, granted_epoch: int) -> OxTask | None:
        """
        Re-read a freshly claimed row, pinned to the epoch it was granted.

        The claiming UPDATE autocommits, so this is a second statement with a
        gap in front of it, and the row can move inside that gap: pause for
        longer than LOCK_TIMEOUT and the reaper requeues the row and another
        worker claims it. Reading the row back unconditionally would load that
        worker's lease onto this instance, and every later fence check would
        compare against an epoch this execution was never granted, which is
        what lets a straggler's outcome overwrite the real holder's.

        Pinning the read to the granted epoch turns that into a miss.
        None means the lease was lost inside the gap, so there is nothing here
        to execute. The PostgreSQL path never has the gap, because RETURNING *
        is the same statement, and the SKIP LOCKED path holds a row lock
        across it.
        """
        return (
            OxTask.objects.using(self._db_alias)
            .filter(pk=pk, lease_epoch=granted_epoch)
            .first()
        )

    # -- a claim that raised -----------------------------------------------

    def _hand_off(self, db_task: OxTask) -> None:
        """
        Register a claim that returned, until execute() moves it into
        _in_flight. The lock is taken as _claiming takes the fence's.
        """
        entry = (db_task.pk, db_task.lease_epoch)
        lock = self._in_flight_lock
        held: list[bool] = []
        try:
            held.extend(map(lock.acquire, (True,)))
            self._handed_off.add(entry)
        finally:
            if held:
                lock.release()

    def _claiming(self, claim: Callable[[], OxTask | None]) -> OxTask | None:
        """
        The claim fence around one claim: counted in flight, and the claim
        generation moved on, before `claim` runs; the row it returns
        registered, _hand_off; then counted out, however it ended, so a
        claim that raised never holds a look off. Nothing is held while
        `claim` runs.

        A task's thread can run this under a timeout, and an exception
        delivered to it, the watchdog's TaskTimeout or a KeyboardInterrupt,
        lands at the next instruction that checks for one. Each acquire is
        _disarm's: recorded in `held` by the same instruction, inside the
        try whose finally releases it, so no delivery leaves the lock held.
        The count-out is set up before the count-in, and counts the claim
        out in the finally that follows its own acquire, so a delivery
        anywhere after the count-in still counts it out. The count goes up
        before `counted` records it: a delivery between the two could only
        leave the count too high, which makes looks defer as they do to a
        claim in flight, never too low.
        """
        lock = self._fence_lock
        counted: list[bool] = []
        # The count-out's acquire, built before the count-in, so that the
        # count-out's first instruction that can take a delivery is the one
        # after its acquire.
        count_out = map(lock.acquire, (True,))
        try:
            held: list[bool] = []
            try:
                held.extend(map(lock.acquire, (True,)))
                self._claims_in_flight += 1
                self._claim_generation += 1
                counted.append(True)
            finally:
                if held:
                    lock.release()
            db_task = claim()
            if db_task is not None:
                self._hand_off(db_task)
            return db_task
        finally:
            # Counted out on the fence it was counted on. A fork that made
            # the Worker another process's own in between gave it a new
            # fence, which never counted this claim, and the old one's lock
            # may be held by a thread the child does not have.
            if counted and self._fence_lock is lock:
                held = []
                try:
                    held.extend(count_out)
                finally:
                    if held:
                        try:
                            self._claims_in_flight -= 1
                            if not self._claims_in_flight:
                                self._fence.notify_all()
                        finally:
                            lock.release()

    def _claim(self, *, recover: bool = True) -> OxTask | None:
        """
        claim_one() as run() and run_once() call it.

        A claim can commit and still raise: the connection goes after the
        server has applied it and before its reply arrives. The row is then
        RUNNING under this worker's id with an attempt charged, nothing runs
        it and nothing renews it, and it waits out its lease until a reaper
        takes it back with the attempt spent, or marks it LOST on its last.
        Nothing here replays the claim or takes the error for a rollback. For
        run()'s claims the failure is noted, and _recover_claims later reads
        what the database holds.

        Noted only when `recover` is set, as run() leaves it; only for a
        connection the worker owned when the claim began, _owns_connection,
        decided here, before the claim; and only where the look can be
        bounded, _looks_for_claims. Every database error out of claim_one()
        is noted, whichever statement raised it: an override may make reads
        of its own first, and a look that finds nothing costs one read on a
        path that has already failed.

        The whole of claim_one(), an override's included, runs inside the
        claim fence, _claiming, with no lock held across it: an override's
        own statements after the base claim can wait on the database without
        holding up another claim of this worker's. The row it returns is
        registered before the claim counts itself out, here as well as in
        the base claim_one(), so an override that claims without calling it
        is covered too; so is the note of a claim that raised, which a look
        already under way therefore never clears.
        """
        self._in_own_process()
        noted = (
            recover
            and self._owns_connection()
            and _looks_for_claims(connections[self._db_alias])
        )

        def claim() -> OxTask | None:
            try:
                return self.claim_one()
            except Error:
                if noted:
                    self._claim_unconfirmed_at = time.monotonic()
                raise

        return self._claiming(claim)

    def _owns_connection(self) -> bool:
        """
        Whether a claim made now would be the worker's own: autocommit on and
        no atomic block open on its database's connection. Inside a caller's
        transaction, an atomic block or a connection the caller took out of
        autocommit, the claim belongs to that transaction and commits or
        rolls back with it. Decided before the claim, never from what an
        error leaves behind.
        """
        conn = connections[self._db_alias]
        return not conn.in_atomic_block and conn.get_autocommit()

    def _claim_inline(self) -> OxTask | None:
        """
        _claim() for run_once(), on the caller's thread; run_tasks() calls
        claim_one() itself, which is the same but for the registration an
        override of claim_one() may skip, and its Worker lasts one call.

        A claim that raises is raised at once, and nothing else is done:
        it is not noted, no look is made for it or for one noted earlier,
        and the caller's connection is left as the claim left it, with
        whatever the caller holds on its session. A claim that committed
        before its reply was lost is the reaper's once its lease expires,
        as it always was for these calls. Only run() looks for such a
        claim, on its own thread.
        """
        return self._claim(recover=False)

    def _claim_recovery(self) -> str | None:
        """For log records: "pending" while a look is owed, else None."""
        return None if self._claim_unconfirmed_at is None else "pending"

    def _recover_claims_once(self) -> None:
        """
        The bounded look, _recover_claims_by, as the worker stops, with
        anything it raises logged rather than raised: whatever is left is
        the reaper's.
        """
        self._in_own_process()
        if self._claim_unconfirmed_at is None:
            return
        try:
            self._recover_claims_by(time.monotonic() + OWN_CONNECTION_DEADLINE)
        except Exception as exc:
            # The thread's connection is left as it is, and Django's pool
            # with it: there is no next statement for a closed connection
            # or a swept pool to serve.
            logger.warning(
                "Worker %s could not look for a claim of its own that raised "
                "and may have committed (%s: %s). It is stopping, so a row that "
                "did land is the reaper's once its lease expires, with the "
                "attempt charged",
                self.worker_id,
                type(exc).__qualname__,
                _reason(exc),
                exc_info=True,
                extra={
                    "event": "worker_claim_recovery_failed",
                    "worker_id": self.worker_id,
                    "claim_recovery": "expired",
                },
            )

    def _recover_claims_by(self, deadline: float) -> None:
        """
        _recover_claims() as a stopping worker makes it: done by `deadline`,
        on time.monotonic(), or given up, on PostgreSQL with psycopg 3; with
        each wait on the server bounded, on MySQL. Returns at once when no
        look is pending.

        A claim of this worker's in flight on another thread is waited for,
        and the wait ends at the deadline. A claim that begins while the
        look is under way leaves it pending, _recover_claims, and the look
        is given up then too: the worker is stopping and makes no other.
        The look runs on a connection of the thread's own, _answering_by. On
        PostgreSQL it opens by the deadline, or by a shorter positive
        connect_timeout, and every reply is held to the deadline, so a
        database that is gone, or
        that stops answering once connected, costs the stop no more than
        that. It is never one of Django's pool's. On MySQL its connect, read
        and write timeouts bound each operation instead, not the look as a
        whole. A look given up is a look that failed: nothing is inferred
        from it and nothing is refunded, and a row that did land is the
        reaper's. It is not made while the thread's connection may hold a
        caller's transaction, as _recover_claims says.

        On any other database the look runs on the thread's connection, as
        _recover_claims does, bounded only by the driver's own timeouts.
        """
        self._in_own_process()
        if self._claim_unconfirmed_at is None:
            return
        if not _worker_may_use(connections[self._db_alias]):
            return
        # The fence this call waits on is the one it releases, whatever
        # self._fence names by then. It is never held across a statement,
        # so the acquire is short, and bounded all the same. It is taken as
        # _claiming takes it, so that no delivery between the acquire and
        # the try leaves it held; the Condition is used for the wait alone.
        fence, lock = self._fence, self._fence_lock
        taken: list[bool] = []
        try:
            taken.extend(
                map(lock.acquire, (True,), (max(deadline - time.monotonic(), 0.0),))
            )
            clear = taken[0] and fence.wait_for(
                lambda: not self._claims_in_flight,
                timeout=max(deadline - time.monotonic(), 0.0),
            )
        finally:
            if taken and taken[0]:
                lock.release()
        if not clear:
            raise TimeoutError("another claim of this worker's was on its way back")
        with _answering_by(self._db_alias, deadline):
            if not self._recover_claims():
                raise RuntimeError(
                    "another claim of this worker's began while it looked"
                )

    def _recovery_connection(self, conn: Any) -> None:
        """
        Leave `conn`, which is outside any atomic block and in autocommit or
        not yet open, with no connection open, or with one that answers, so
        the look runs on a connection that answers rather than one a claim
        just failed on. One that does not is closed, and the look's read
        opens another. It holds no transaction, being in autocommit.

        Only on the recovery path, where the probe's round trip is paid once
        per look. A look _recover_claims_by makes on a connection of its own
        finds it not yet open and pays nothing. Django's pool is not swept
        here: run()'s failed pass sweeps it, when the pass lost its
        connection, and nothing on a caller's thread does.
        """
        if conn.connection is None:
            return
        if not conn.is_usable():
            with suppress(Error):
                conn.close()

    def _recover_claims(self) -> bool:
        """
        Look for a claim of this worker's that raised and may have committed,
        and put each one found back on the queue with its attempt refunded.
        Returns False when a claim of this worker's leaves the look pending,
        as below, and True otherwise.

        Only while one is pending, as _claim noted it; only within
        LOCK_TIMEOUT of the latest claim that raised, after which it stops
        looking, says so, and the reaper owns such a row as it always did;
        and only on a connection _worker_may_use passes, checked again here
        whoever asks: never inside an atomic block or on a connection out of
        autocommit, which may hold a caller's transaction. Returns at once
        when nothing is pending, so the ordinary path pays nothing. A claim
        of the worker's own that left its connection out of autocommit has
        had that connection closed first, by run()'s failed pass: Django's
        close_old_connections() closes a connection whose autocommit is not
        the configured one.

        The look is one read on a usable connection: every row RUNNING under
        this worker's id, less those in _in_flight, _handed_off and
        _unsettled, taken as one snapshot under their lock before the read.
        A claim on its way back, committed and not yet registered, would be
        in none of them, so the claim fence decides whether the look may
        use what it read, _claiming. It makes no read while a claim of this
        worker's is in flight; it takes the snapshot after that check; and
        if a claim has begun since the check, whose row the read may have
        seen before the claim registered it, it releases nothing and the
        look stays pending. A claim that begins after that comparison
        commits after the read, so its row is not among those released, but
        it may yet raise, and the look stays pending for it too. Neither
        check waits, and no statement runs under the fence's lock: a look
        that meets a claim is made again on the next pass. Every claim that
        returned is in one of the sets until its outcome is recorded. The
        worker id belongs to this Worker instance alone, so no other
        worker's row can match: a copy of the
        Worker that a fork made gets a new id in the child before it claims
        or looks, _after_fork_in_child. What is left is a claim that raised.
        Absence from _in_flight alone is never taken as that: a claim still
        being handed to a pool thread, and an execution whose outcome could
        not be recorded, are absent from it too.

        A row whose lease the reaper would already take is left to the
        reaper: the read carries the reaper's own test of the lease, on the
        same clock. A row whose history does not hold one entry per attempt,
        ending with this worker, is not released and is logged: that is a
        defect to report, not something a refund may paper over.

        The release is one UPDATE per row, pinned on (pk, RUNNING, this
        worker, the epoch read): READY, the lease and ownership fields
        cleared, the epoch moved on as the reaper moves it, the attempt taken
        back, the history entry this claim appended removed, and started_at
        cleared when no attempt is left on the row, since the claim that set
        it never began. Every value comes from the read. The row is then as it
        was before the claim but for the epoch, which fences the lost claim
        the way a reaper's requeue fences a lease, and last_attempted_at,
        which keeps the instant of the claim. A pinned update that
        matches nothing is not a release: a reaper requeued the row (the
        epoch moved) or marked it LOST (it is not RUNNING), and that decision
        stands. Only a release that landed is logged, as
        worker_claim_released.

        An entry of _handed_off or _unsettled is dropped only on positive
        evidence that its claim is over: its row read at a later epoch, or at
        the same epoch in another state or under another owner. Every claim
        moves the epoch, so neither can be undone. A row the look cannot see,
        or sees at an earlier epoch, keeps its entry: a claim made inside a
        caller's atomic block is registered at once and invisible to this
        connection until the caller commits. The rows of entries the first
        read did not return are read for this, and only then, which costs
        the recovery path a second read and the ordinary path nothing. Only
        entries in the snapshot are judged; one registered since stays.

        A database error ends the look with it still pending, and is raised,
        so run() handles it as a failed pass. A release that committed but
        whose reply was lost is not logged, and the next look finds the row
        READY and has nothing to do. That look is never a claim: a released
        row is claimed afresh, by this worker or another, and charged then.
        """
        self._in_own_process()
        # The fence's lock is taken as _claiming takes it, here too: from
        # Python 3.14 a with statement acquires one instruction before its
        # cleanup covers the lock.
        lock = self._fence_lock
        held: list[bool] = []
        try:
            held.extend(map(lock.acquire, (True,)))
            if self._claims_in_flight:
                return False
            since = self._claim_unconfirmed_at
            if since is None:
                return True
            generation = self._claim_generation
            expired = time.monotonic() - since > self.lock_timeout
            if expired:
                self._claim_unconfirmed_at = None
        finally:
            if held:
                lock.release()
        if expired:
            logger.warning(
                "Worker %s stopped looking for a claim of its own that "
                "raised and may have committed: %gs have passed since it "
                "raised. A row that did land is the reaper's once its "
                "lease expires, with the attempt charged",
                self.worker_id,
                self.lock_timeout,
                extra={
                    "event": "worker_claim_recovery_expired",
                    "worker_id": self.worker_id,
                    "claim_recovery": "expired",
                },
            )
            return True
        conn = connections[self._db_alias]
        if not _worker_may_use(conn):
            return True
        self._recovery_connection(conn)
        with self._in_flight_lock:
            known = self._in_flight | self._handed_off | self._unsettled
            examined = self._handed_off | self._unsettled
        cutoff = _lease_now() - timedelta(seconds=self.lock_timeout)
        rows = list(
            OxTask.objects.using(self._db_alias)
            .filter(status=OxTask.Status.RUNNING, locked_by=self.worker_id)
            .annotate(
                ox_lease_abandoned=ExpressionWrapper(
                    self._abandoned_lease_q(cutoff), output_field=BooleanField()
                )
            )
            .values_list(
                "pk",
                "lease_epoch",
                "attempts",
                "worker_ids",
                "task_path",
                "queue_name",
                "ox_lease_abandoned",
            )
        )
        # Positive evidence only, as the docstring says: absence from the
        # read above is not evidence, since an uncommitted claim is absent
        # from it too. A claim made since the check cannot undo it: every
        # claim moves the epoch, and only entries in the snapshot are judged.
        state: dict[Any, tuple[int, str, str | None]] = {
            pk: (epoch, OxTask.Status.RUNNING, self.worker_id) for pk, epoch, *_ in rows
        }
        unseen = list({pk for pk, _ in examined} - state.keys())
        for start in range(0, len(unseen), RECOVERY_READ_CHUNK):
            for pk, epoch, status, owner in (
                OxTask.objects.using(self._db_alias)
                .filter(pk__in=unseen[start : start + RECOVERY_READ_CHUNK])
                .values_list("pk", "lease_epoch", "status", "locked_by")
            ):
                state[pk] = (epoch, status, owner)
        over: set[tuple[Any, int]] = set()
        for pk, epoch in examined:
            if pk not in state:
                continue
            row_epoch, status, owner = state[pk]
            if row_epoch > epoch or (
                row_epoch == epoch
                and (status != OxTask.Status.RUNNING or owner != self.worker_id)
            ):
                over.add((pk, epoch))
        with self._in_flight_lock:
            self._handed_off -= over
            self._unsettled -= over
        # A claim that began after the check may have committed before the
        # read and registered after the snapshot: its row would be in `rows`
        # and not in `known`. One that begins after this comparison committed
        # after the read, so its row is not in `rows`.
        held = []
        try:
            held.extend(map(lock.acquire, (True,)))
            moved = self._fence_lock is not lock or self._claim_generation != generation
        finally:
            if held:
                lock.release()
        if moved:
            return False
        known_pks = {pk for pk, _ in known}
        for pk, epoch, attempts, history, task_path, queue, abandoned in rows:
            if pk in known_pks:
                continue
            if abandoned:
                logger.warning(
                    "Worker %s found task id=%s path=%s RUNNING under its "
                    "own id though no claim of it returned. Its lease has "
                    "expired, so it is the reaper's, with the attempt "
                    "charged",
                    self.worker_id,
                    pk,
                    task_path,
                    extra={
                        "event": "worker_claim_recovery_expired",
                        "task_id": str(pk),
                        "task_path": task_path,
                        "queue": queue,
                        "worker_id": self.worker_id,
                        "claim_recovery": "expired",
                    },
                )
                continue
            if not (
                isinstance(history, list)
                and attempts >= 1
                and len(history) == attempts
                and history[-1] == self.worker_id
            ):
                logger.error(
                    "Worker %s found task id=%s path=%s RUNNING under its "
                    "own id though no claim of it returned, and did not "
                    "release it: its history does not hold one entry per "
                    "attempt ending with this worker (attempts %s, "
                    "worker_ids %r). The reaper takes it back once its "
                    "lease expires",
                    self.worker_id,
                    pk,
                    task_path,
                    attempts,
                    history,
                    extra={
                        "event": "worker_claim_release_refused",
                        "task_id": str(pk),
                        "task_path": task_path,
                        "queue": queue,
                        "worker_id": self.worker_id,
                        "attempts": attempts,
                        "worker_ids": history,
                    },
                )
                continue
            self._release_claim(pk, epoch, attempts, history, task_path, queue)
        # Cleared only if no claim began since the check: one that raised
        # meanwhile noted a look this one has not made.
        held = []
        try:
            held.extend(map(lock.acquire, (True,)))
            if self._fence_lock is not lock or self._claim_generation != generation:
                return False
            self._claim_unconfirmed_at = None
        finally:
            if held:
                lock.release()
        return True

    def _release_claim(
        self,
        pk: Any,
        epoch: int,
        attempts: int,
        history: list[str],
        task_path: str,
        queue: str,
    ) -> bool:
        """
        The pinned release _recover_claims describes, for one row read as
        (`epoch`, `attempts`, `history`). True when it landed.
        """
        refunded = attempts - 1
        fields: dict[str, Any] = {
            "status": OxTask.Status.READY,
            "locked_by": None,
            "locked_at": None,
            "lease_expires_at": None,
            "lease_epoch": epoch + 1,
            "attempts": refunded,
            "worker_ids": history[:-1],
        }
        if refunded == 0:
            fields["started_at"] = None
        released = (
            OxTask.objects.using(self._db_alias)
            .filter(
                pk=pk,
                status=OxTask.Status.RUNNING,
                locked_by=self.worker_id,
                lease_epoch=epoch,
            )
            .update(**fields)
        )
        if not released:
            return False
        logger.warning(
            "Worker %s released task id=%s path=%s: a claim of it raised, "
            "though it had committed. It is READY again with the attempt "
            "refunded (attempts %d -> %d, lease epoch %d -> %d)",
            self.worker_id,
            pk,
            task_path,
            attempts,
            refunded,
            epoch,
            epoch + 1,
            extra={
                "event": "worker_claim_released",
                "task_id": str(pk),
                "task_path": task_path,
                "queue": queue,
                "attempt": refunded,
                "worker_id": self.worker_id,
                "old_epoch": epoch,
                "new_epoch": epoch + 1,
                "refunded_attempts": 1,
                "reason": "claim_outcome_unknown",
            },
        )
        return True

    # -- lease renewal -----------------------------------------------------

    def _renewable(self) -> set[Any]:
        """
        The rows a renewal names: every row in flight, less those whose
        latest execution in flight is inside its caller's atomic block,
        _in_callers_atomic_block.

        Renewal runs on a connection of its own, and one statement covers
        every row it names. A claim run_once() made inside its caller's
        atomic block is uncommitted until that block ends. The task runs
        inside the call, and Django refuses a commit inside the block, so
        the claim stays uncommitted for as long as its execution is in
        flight. Another connection sees the row as it was before the claim,
        with no lease to renew or to expire, and cannot take it: the
        caller's transaction holds its lock. In 1.7.0, a renewal that named
        the row matched nothing on PostgreSQL and went on. On MySQL it
        waited for the caller's transaction, 50 seconds an attempt by
        default, and renewed none of the other rows it named either. Their
        leases expired under running tasks, a reaper requeued them, and
        their bodies ran again. So renewal leaves the row out, and every other
        row of this Worker's is renewed as if the call were not there.

        The latest execution of a row decides for the row. Every claim
        moves the epoch on, so of two executions of one row in flight only
        the one with the higher epoch can still hold it. While that one is
        inside a caller's atomic block, the row is locked by the caller's
        transaction whichever execution it is named for, and it is left
        out. An earlier one says nothing about a later claim of the row,
        which is renewed like any other.

        SQLite is not helped. Its one write lock is the caller's for as
        long as the caller's transaction is open, and a renewal of any row
        waits for it whatever it names.
        """
        with self._in_flight_lock:
            latest: dict[Any, int] = {}
            for pk, epoch in self._in_flight:
                latest[pk] = max(epoch, latest.get(pk, epoch))
            return {
                pk
                for pk, epoch in latest.items()
                if (pk, epoch) not in self._in_callers_atomic_block
            }

    def renew_leases(self) -> int:
        """
        Refresh the lock timestamp on this worker's in-flight rows.

        One UPDATE whatever the concurrency, and it can only ever touch
        rows this worker still holds: the pk list is the executions running
        right now, and locked_by and status are checked in the same
        statement, so a row the reaper already took away or another worker
        already claimed is not renewed here.

        This is the whole of the worker's side of the lease. Renewal is
        deliberately blind to what the task itself is doing: even a wedged
        task keeps its lease while renewal reaches the database on time.
        With Django's PostgreSQL pool, renewal needs a connection; 1.4.0
        opens one outside the pool with a bounded deadline and a short
        pooled fallback. A live worker can still lose its lease if renewal
        cannot reach the database in time. Sizing LOCK_TIMEOUT alone does
        not prevent a reclaim. Recovering a wedged task whose lease keeps
        renewing is an operator's job, not the reaper's.

        A row run_once() claimed inside its caller's atomic block is not
        among them, _renewable: its claim is uncommitted, and the caller's
        transaction is what keeps it from being reclaimed.
        """
        pks = self._renewable()
        if not pks:
            return 0
        return (
            OxTask.objects.using(self._db_alias)
            .filter(
                pk__in=pks,
                status=OxTask.Status.RUNNING,
                locked_by=self.worker_id,
            )
            .update(
                locked_at=_lease_now(),
                lease_expires_at=_lease_expiry(self.lock_timeout),
            )
        )

    def _renewal_loop(self, stop: Event) -> None:
        """
        Renew every renew_interval until stopped, timed from the start of one
        renewal to the start of the next, as _every says, with or without a
        pool and whether a renewal succeeds, fails or has nothing to renew.
        Runs on its own thread, and on a pooled PostgreSQL database on its
        own connection, as _renew_on says.
        """
        # Cap private connection establishment at the renewal interval.
        # Pool fallback can add up to 0.1 s. DNS can exceed the deadline.
        # Setup queries and renewal statements are outside this budget.
        # An overrun starts the next tick immediately.
        budget = min(OWN_CONNECTION_DEADLINE, self.renew_interval)
        with _outside_the_pool(self._db_alias, budget) as own:
            report = _RenewalReport(self.worker_id)
            safe_until = time.monotonic() + self.lock_timeout

            def tick() -> None:
                nonlocal safe_until
                if own is None:
                    self._renew_or_warn()
                else:
                    safe_until = self._renew_on(own, report, safe_until)

            try:
                _every(self.renew_interval, stop, tick)
            finally:
                connections.close_all()

    def _renew_or_warn(self) -> bool:
        """
        Renew on the thread's connection for the worker's alias. On failure,
        say so, drop the connection and return False.
        """
        try:
            self.renew_leases()
        except Exception:
            # A missed renewal is survivable by design: the interval is a
            # third of the timeout. Drop the connection so the next tick
            # reconnects, and keep going, because giving up here would
            # silently expire every live lease.
            #
            # Every exception, not a chosen class. Nothing restarts this
            # thread and nothing checks it is alive, and a renewal loop that
            # stops lets every in-flight lease expire.
            # `django.db.InterfaceError` sits beside `DatabaseError` under
            # `django.db.Error`, so a dropped connection, the likeliest
            # failure here, has to be caught too. The consequence of
            # guessing wrong is severe and silent, which is exactly when a
            # guess should not be made.
            logger.warning(
                "Lease renewal failed for worker %s; next retry due within %.1fs",
                self.worker_id,
                self.renew_interval,
                exc_info=True,
                extra={
                    "event": "lease_renew_failed",
                    "worker_id": self.worker_id,
                },
            )
            connections.close_all()
            return False
        return True

    def _renew_on(
        self, own: _OwnConnection, report: _RenewalReport, safe_until: float
    ) -> float:
        """
        One renewal on a pooled PostgreSQL database. Returns the new
        `safe_until`: the earliest a lease this worker holds can expire, on
        time.monotonic(). A lease renewed or taken no earlier than the last
        renewal that succeeded, or than the last tick with nothing to
        renew, lasts lock_timeout from then. A lease renewal leaves out,
        _renewable, is not one of them: no other connection can see it.

        With nothing to renew, renew_leases() is called without opening
        the thread's own connection first, which for the stock method opens
        nothing. Otherwise the renewal runs on the thread's own connection
        when it is open or can be opened by own.budget from the start of the
        tick, and failing that on a connection from Django's pool, waited
        for at most POOL_FALLBACK_WAIT and given back straight after: the
        connection renewal used before it had one of its own, so a pool with
        one to spare is no worse off than it was. Both happen: the server
        can have no slot left for a connection of the worker's own, and new
        connections can stall while those already open still flow. With
        neither, the renewal is missed and the next tick tries again. A
        tick takes no longer than the deadline and the wait together, so
        ticks never overlap and nothing waits behind them.

        With less of `safe_until` left than an attempt at its own
        connection and the wait for the pool would take, the tick asks the
        pool first, waiting no longer than is left, and tries its own
        connection only when the pool has none. It still tries its own:
        `safe_until` moves only when a renewal succeeds, so once one is
        missed a pool with nothing to spare would otherwise be all any tick
        tried again. A failed renewal statement is not a missing
        connection: it is reported as _renew_or_warn says, and its
        connection is dropped.
        """
        started = time.monotonic()
        if not self._renewable():
            # Nothing to renew, so nothing is opened first. renew_leases() is
            # still called once, as it is without a pool: the stock one
            # returns without a query, and a subclass that overrides it is
            # called every tick. A connection it opens keeps to this tick's
            # deadline. A lease taken from here on lasts lock_timeout from a
            # later instant than this.
            own.connect_by(started + own.budget)
            self._renew_or_warn()
            return started + self.lock_timeout
        renewed = started + self.lock_timeout
        if not own.is_open:
            left = safe_until - started
            hurry = left < own.budget + POOL_FALLBACK_WAIT
            pool_why = ""
            if hurry:
                why = f"not tried first, {max(left, 0.0):.1f}s left on the leases"
                pool_why = self._renew_borrowing(own, safe_until)
                if not pool_why:
                    report.pool(why)
                    return renewed
            try:
                own.open(started + own.budget)
            except Exception as exc:
                why = _reason(exc)
                if not hurry:
                    pool_why = self._renew_borrowing(own, safe_until)
                    if not pool_why:
                        report.pool(why)
                        return renewed
                report.missed(why, pool_why)
                return safe_until
        if not self._renew_or_warn():
            return safe_until
        report.own()
        return renewed

    def _renew_borrowing(self, own: _OwnConnection, safe_until: float) -> str:
        """
        Renew on a connection from the pool, waited for at most
        POOL_FALLBACK_WAIT and not past `safe_until`. Returns "" when the
        renewal went through, or why it did not.
        """
        wait = min(POOL_FALLBACK_WAIT, safe_until - time.monotonic())
        try:
            with own.borrowed(max(wait, POOL_SHORTEST_WAIT)):
                if self._renew_or_warn():
                    return ""
        except Exception as exc:
            return _reason(exc)
        return "the renewal statement failed"

    # -- execution ---------------------------------------------------------

    def _write_outcome(
        self,
        db_task: OxTask,
        *,
        status: OxTask.Status,
        duration_ms: int,
        **fields: Any,
    ) -> bool:
        """
        Write this attempt's outcome, but only while it still holds the lease.

        The fence is the lease epoch the claim handed out. It identifies
        this execution rather than this task, so a worker that stalled long
        enough for the reaper to requeue the row matches nothing and its
        UPDATE touches zero rows instead of overwriting whatever happened
        next. Handovers are the only thing that moves the number, and every
        handover that puts the row back on the queue moves it.

        One deliberately does not: the reaper's exhausted branch writes LOST
        and leaves the epoch alone, and says why. LOST is an open question
        rather than a settled outcome, and the holder of that epoch is the
        only party who could still answer it, so it keeps the right to write
        over the top. Nothing can re-claim such a row, because the claim
        filters on READY, so no second execution can share the epoch.

        WRITABLE_STATUSES is a second lock on the same door. The epoch alone
        is sufficient given that every handover bumps it, and this condition
        costs one enum comparison to stop depending on that being true
        forever: whatever the epoch says, an outcome may only be written
        onto a row that is still running, or onto one the reaper marked LOST.

        LOST is in the set on purpose. It means nobody saw the outcome, and
        the holder of that epoch is the only party who could ever supply
        one, so this write must still land there. It cannot land on anybody
        else's row, because no other execution ever holds that number.

        Every field must be a value, never a database-side expression. The
        mirror below is what makes the log line and the TaskResult describe
        the row, and it can only copy what the caller already holds; an
        expression would have to be read back afterwards, which is a second
        round trip on the path every task takes. _lease_now says which
        columns are worth that and which are not.

        Returns True when the write landed, having mirrored the stored
        values onto the in-memory instance so the log record and the
        TaskResult that follow describe what is actually in the row.
        Returns False when the lease was gone, having logged it; the caller
        must then abandon the rest of its branch, and in particular must not
        send task_finished for an outcome it does not own.
        """
        updated = (
            OxTask.objects.using(self._db_alias)
            .filter(
                pk=db_task.pk,
                lease_epoch=db_task.lease_epoch,
                status__in=WRITABLE_STATUSES,
            )
            .update(status=status, **fields)
        )
        if not updated:
            logger.warning(
                "Task id=%s path=%s lost its lease on attempt %d/%d; dropping "
                "the %s write, this row belongs to another worker now",
                db_task.id,
                db_task.task_path,
                db_task.attempts,
                db_task.max_attempts,
                status,
                extra=self._log_extra(
                    "task_lease_lost",
                    db_task,
                    duration_ms=duration_ms,
                    dropped_status=str(status),
                ),
            )
            return False
        db_task.status = status
        for name, value in fields.items():
            setattr(db_task, name, value)
        return True

    def _write_outcome_reconnecting(
        self,
        db_task: OxTask,
        *,
        status: OxTask.Status,
        duration_ms: int,
        **fields: Any,
    ) -> bool:
        """
        _write_outcome for an attempt's own record, written once more on
        another connection when the first write finds this thread's
        connection to the worker's database gone. Returns what _write_outcome
        returns, or False, having logged it, when the second try fails as
        well.

        The drop before the write, _discard_unusable_connections, catches a
        connection one of the task's statements failed on. It cannot see
        one that died while the task was not using it: the server ended
        the session while the task worked on after its last query, or
        restarted between two tasks while this thread kept a persistent
        connection and the next task made no query. The outcome write is
        then the first statement on the dead connection, and it raised,
        left the row RUNNING with its lease no longer renewed, and the
        reaper ran a finished task again, or requeued a failure with
        neither its error nor its backoff. A probe before every write would
        cost a statement on every outcome and still race with the drop, so
        the write is its own probe, and only its failure costs anything.

        Only a lost connection earns the second try: an OperationalError or
        InterfaceError, after which _outcome_connection_lost holds. A lock
        or statement timeout, a serialization failure or SQLite's "database
        is locked" leave a connection that still answers, which a reconnect
        repairs nothing about, and they are raised as before; so is
        anything inside a caller's transaction, which a close would end.
        The task body never runs again, only the write, with the values
        the caller computed once, run_after and the errors list included.

        Between the two tries the dead connection is closed and, with
        Django's PostgreSQL pool, the pool's idle connections are swept,
        _close_lost_connection. After a restart they are all as dead as
        this one, and the second try would otherwise check one of them out
        and fail the same way. The sweep discards them untested, the ones
        that still answered among them, and does not promise the second try
        a fresh connection: a replacement may still be connecting, and the
        database may still be down. The second try then fails as the first
        did. There is no third for a lost connection, and no wait before the
        second.

        A write whose connect was refused is the exception, and only it: the
        host is out of ephemeral ports, or the database at its connection
        limit, and both clear as other sockets close. It finds no connection
        open and none lost, and it is tried again after the short waits of
        _outcome_connect_delays, doubling from 50 ms and held to a tenth of
        the lease in all. The waits are on the outcome write alone, never
        the task body, and the fence is the same on every try. A refusal
        that outlasts them ends as a second failure does.

        The second try is earned by a connection that is gone, and the
        sweep by one that was lost, which is narrower. A write whose
        checkout timed out, or whose connect was refused, finds none open
        and held none: the pool it could not get a connection from is not
        one to discard, and a pool that is only too small would be
        discarded at every such write. So every connection the first try
        holds or opens is kept while it runs, _Seen, and the pool is swept
        only if the driver reports one of them lost. That also holds for an
        override that writes in a transaction: Django replaces a connection
        lost inside one, and the override may close the replacement to say none
        is left, and the one that was lost is still among those kept.

        A write can commit and still raise, when the connection goes
        between the commit and its reply. Writing it again records nothing
        twice: every field is a value, not an increment, and the landed
        write took the row out of WRITABLE_STATUSES, so the fence matches
        nothing. The fence cannot say why it matched nothing, though, and
        _write_outcome would log a lease loss, and the caller skip
        task_finished, for an outcome that is on the row. So the second
        try first asks whether the row already holds this write,
        _outcome_already_written, and one that does is taken as written.
        A first write the server is still running when the second try
        asks, because the client gave up on a session the server has not
        yet ended, is not seen: the second write waits on its row lock,
        matches nothing once it commits, and the attempt logs a lease loss
        for an outcome that is on the row, once.

        A second failure is logged once, as task_outcome_unrecorded, and
        not raised. The outcome is then unconfirmed, not necessarily
        absent: the first write may have landed, or another recovery path,
        the watchdog's stuck-attempt record or a reaper, may already have
        fenced this attempt. A row that still awaits recovery is the
        reaper's once its lease expires, as before. The line says as much,
        which "Unhandled error executing task" did not. Nothing waits
        between the two tries of a lost connection, so an outage of any
        length that spans both ends here. Whatever the second try raises that
        is not a database error is raised.
        """
        seen = _Seen(self._db_alias)
        seen.watch()
        try:
            landed = self._write_outcome(
                db_task, status=status, duration_ms=duration_ms, **fields
            )
        except (InterfaceError, OperationalError) as exc:
            if not self._outcome_connection_lost():
                raise
            lost = f"{type(exc).__qualname__}: {_reason(exc)}"
        else:
            if landed:
                self._report_metadata_reconnected(db_task, status, duration_ms)
            return landed
        finally:
            seen.unwatch()
        conn = connections[self._db_alias]
        # Outside any atomic block, so the close forgets the dead connection
        # and the next statement checks out or opens another. With Django's
        # pool that other one would be one the pool held idle, which a
        # restart left as dead as this one, so the pool is swept first, when
        # the first try lost a connection and did not merely fail to get
        # one; even so, the next one is not certain to be alive.
        lost_a_connection = seen.lost()
        # A connect the server refused: the first try held no connection and
        # opened none, so nothing was open and nothing was lost. Such a refusal
        # can clear within a moment, so this write waits out a few short
        # delays, _outcome_connect_delays, before each try. A try that held
        # or opened a connection, lost or not as the driver tells it, goes at
        # once, as before.
        retry_delays = (
            []
            if lost_a_connection or seen.raws
            else _outcome_connect_delays(self.lock_timeout)
        )
        if retry_delays and conn.connection is None and not conn.in_atomic_block:
            _pause(retry_delays.pop(0), self._stop)
        _close_lost_connection(conn, lost=lost_a_connection)
        while True:
            tried = _Seen(self._db_alias)
            tried.watch()
            try:
                written = self._outcome_already_written(db_task, status, fields)
                landed = written or self._write_outcome(
                    db_task, status=status, duration_ms=duration_ms, **fields
                )
                break
            except Error as exc:
                # Refused only if this try held and opened no connection.
                refused = (
                    isinstance(exc, InterfaceError | OperationalError)
                    and not tried.raws
                    and conn.connection is None
                    and not conn.in_atomic_block
                )
                with suppress(Error):
                    conn.close()
                if refused and retry_delays:
                    _pause(retry_delays.pop(0), self._stop)
                    continue
                self._log_outcome_unrecorded(db_task, status, duration_ms, lost, exc)
                return False
            finally:
                tried.unwatch()
        if written:
            db_task.status = status
            for name, value in fields.items():
                setattr(db_task, name, value)
        if landed:
            logger.warning(
                "Task id=%s path=%s lost its connection to database %r writing "
                "the %s outcome of attempt %d/%d (%s); %s",
                db_task.id,
                db_task.task_path,
                self._db_alias,
                status,
                db_task.attempts,
                db_task.max_attempts,
                lost,
                (
                    "a new connection found it already written"
                    if written
                    else "wrote it on a new connection"
                ),
                extra=self._log_extra(
                    "task_outcome_reconnected",
                    db_task,
                    duration_ms=duration_ms,
                    outcome=str(status),
                    already_written=written,
                ),
            )
        return landed

    def _report_metadata_reconnected(
        self, db_task: OxTask, status: OxTask.Status, duration_ms: int
    ) -> None:
        """
        Say, once the outcome has landed, that this attempt's connection was
        lost and that what the attempt left was recorded on a new one, when
        the save of its metadata was the statement that found out.

        With no metadata to save, the outcome write is the first statement
        after the body, and its own second try reports the loss as
        task_outcome_reconnected. For a task that left metadata to save,
        that save comes first, finds the connection gone and goes once more,
        _AttemptMetadata.flush, and the outcome write then meets a
        connection that works and has nothing to report. It is the same
        loss and the same recovery, so it is the same event, said here: the
        outcome had not been written, and was written on the new connection.
        """
        policy = self._attempt_policy(db_task)
        handle = None if policy is None else policy.metadata
        if handle is None or handle.reconnected is None:
            return
        lost, handle.reconnected = handle.reconnected, None
        logger.warning(
            "Task id=%s path=%s lost its connection to database %r saving the "
            "metadata attempt %d/%d left (%s); saved it and wrote the %s "
            "outcome on a new connection",
            db_task.id,
            db_task.task_path,
            self._db_alias,
            db_task.attempts,
            db_task.max_attempts,
            lost,
            status,
            extra=self._log_extra(
                "task_outcome_reconnected",
                db_task,
                duration_ms=duration_ms,
                outcome=str(status),
                already_written=False,
            ),
        )

    def _log_outcome_unrecorded(
        self,
        db_task: OxTask,
        status: OxTask.Status,
        duration_ms: int,
        lost: str,
        exc: Error,
    ) -> None:
        """The one line for an outcome write that failed on its last try."""
        logger.error(
            "Task id=%s path=%s lost its connection to database %r writing "
            "the %s outcome of attempt %d/%d (%s), and a new connection "
            "failed too (%s: %s). The outcome is unconfirmed, not "
            "necessarily absent: the first write may have landed, or "
            "another recovery path may already have fenced this attempt. "
            "If the row still awaits recovery, the reaper handles it once "
            "its lease expires",
            db_task.id,
            db_task.task_path,
            self._db_alias,
            status,
            db_task.attempts,
            db_task.max_attempts,
            lost,
            type(exc).__qualname__,
            _reason(exc),
            exc_info=exc,
            extra=self._log_extra(
                "task_outcome_unrecorded",
                db_task,
                duration_ms=duration_ms,
                dropped_status=str(status),
            ),
        )

    def _outcome_connection_lost(self) -> bool:
        """
        Whether this thread's connection to the worker's database is gone,
        and the worker's to replace, after an outcome write raised.

        Inside an atomic block it belongs to whoever opened the block, an
        inline run_once() in a caller's transaction, or an override of
        _write_outcome that wraps it in one, and closing it would end their
        transaction; the error is theirs. A connection the task itself took
        out of autocommit is left alone for the same reason, the transaction
        being the task's: no attempt starts on one a caller took out of
        autocommit, _refuse_a_manual_transaction. Otherwise it is gone when
        there is none open, because the connect itself failed or the driver
        dropped it, or when is_usable() fails: one probe, only here.

        Gone is what earns the write its second try. It does not say that a
        connection was lost, which is what sweeps the pool: none open is
        also what a checkout that timed out leaves.
        """
        conn = connections[self._db_alias]
        if conn.in_atomic_block:
            return False
        if conn.connection is None:
            return True
        return bool(conn.autocommit) and not conn.is_usable()

    def _outcome_already_written(
        self, db_task: OxTask, status: OxTask.Status, fields: dict[str, Any]
    ) -> bool:
        """
        Whether the row already holds this outcome write: its status, at
        the epoch the write leaves, with every column it set that compares
        in SQL. The JSON columns are left out, because equality on them
        differs by database, and the rest already pin the write down:
        finished_at or run_after is this process's clock to the
        microsecond, and nothing else writes it at this epoch.
        """
        match = {
            name: value
            for name, value in fields.items()
            if not isinstance(OxTask._meta.get_field(name), JSONField)
        }
        return (
            OxTask.objects.using(self._db_alias)
            .filter(
                pk=db_task.pk,
                status=status,
                **{"lease_epoch": db_task.lease_epoch, **match},
            )
            .exists()
        )

    def execute(self, db_task: OxTask, *, inline: bool = False) -> None:
        """
        Run a claimed (RUNNING, locked) task to a terminal or retry state.

        A thread whose connection is out of autocommit with no atomic block
        open, or inside an atomic block opened with autocommit off, is
        refused before the attempt starts, with TransactionManagementError
        and without running the task: _refuse_a_manual_transaction. Only
        the connection to the worker's database is checked. The attempt this
        worker's own pool dispatched is not refused: a pool thread holds no
        caller's transaction.

        `inline` says this is running on the caller's own thread rather than
        on the pool, which decides what happens to an exception that was
        aimed at the process rather than at the task. See _run_attempt.

        Per-attempt bookkeeping (started_at, last_attempted_at, worker_ids)
        was already written by the claim UPDATE. The (pk, lease_epoch) pair
        joins the renewal set for the duration, so renewal is attempted
        while this execution runs. The lease holds only while renewal
        reaches the database on time. The pair leaves the set when this
        execution ends.

        It joins the set in the same step that takes it out of _handed_off,
        and leaves it for _unsettled unless the attempt's outcome was
        recorded, so at no instant is a claim that returned in none of the
        three; _recover_claims depends on that.

        A claim run_once() made inside its caller's atomic block on the
        worker's database, as it decides before it claims, comes with an
        entry of run_once()'s for this thread and pair,
        _claimed_in_callers_atomic_block. The pair is then in flight like any
        other, and no renewal names its row; _renewable says why. The entry
        is taken, and the pair recorded in _in_callers_atomic_block, in the
        step that puts the pair in flight, and the record is taken back in
        the step that takes it out, so no renewal ever sees the pair in
        flight and not left out. An override or a wrapper of this method
        with its signature keeps that by calling it; one that never calls it
        never had it. Any other execution takes such a record of its own
        pair back as it starts: a claim that was rolled back gave its epoch
        back with it, and the next claim of the row is granted the same
        pair.
        """
        held = (db_task.pk, db_task.lease_epoch)
        ident = threading.get_ident()
        with self._in_flight_lock:
            if self._take_claimed_in_callers_atomic_block(ident, held):
                self._in_callers_atomic_block.add(held)
            else:
                self._in_callers_atomic_block.discard(held)
            self._handed_off.discard(held)
            self._in_flight.add(held)
            self._running_on[ident] = held
        # The policy _run_attempt resolves lives for this attempt only. A task
        # that runs another inline finds its own restored afterwards.
        outer = getattr(self._attempt_local, "policy", None)
        self._attempt_local.policy = None
        executing = _executing.set(db_task.task_path)
        recorded = False
        try:
            recorded = self._run_attempt(db_task, inline=inline)
        finally:
            _executing.reset(executing)
            # A context kept past its attempt must not save. An inline claim
            # rolled back with its caller's transaction gives its epoch back,
            # and the next claim of the row is granted the same pair, which
            # the fence alone would let it write over.
            ended: _AttemptPolicy | None = getattr(self._attempt_local, "policy", None)
            if ended is not None and ended.metadata is not None:
                ended.metadata.close()
            self._attempt_local.policy = outer
            with self._in_flight_lock:
                self._in_flight.discard(held)
                self._in_callers_atomic_block.discard(held)
                # Only an outcome that landed settles the row. False is a
                # lease lost or an outcome that could not be written, and an
                # override may answer False for either; a raise says nothing.
                # Short of a landed outcome the row stays excluded, because
                # its body ran, or may have, and a look must never refund it.
                # After a lost lease that costs an entry the next look drops.
                if recorded is True:
                    self._unsettled.discard(held)
                else:
                    self._unsettled.add(held)
                if self._running_on.get(ident) == held:
                    del self._running_on[ident]

    def _take_claimed_in_callers_atomic_block(
        self, ident: int, held: tuple[Any, int]
    ) -> bool:
        """
        Called by execute() holding _in_flight_lock, in the step that puts
        `held` in flight on the thread `ident`: take run_once()'s entry for
        that thread and that pair out of _claimed_in_callers_atomic_block,
        and say whether there was one. Of two, the later is taken: a call
        nested inside another on the same thread runs before the outer one
        returns. An entry of another thread's, or of the same row at another
        epoch, is not this execution's, and is left as it is.
        """
        claimed = self._claimed_in_callers_atomic_block
        for call in reversed(claimed):
            if claimed[call] == (ident, *held):
                del claimed[call]
                return True
        return False

    def _add_claimed_in_callers_atomic_block(
        self, call: object, db_task: OxTask
    ) -> None:
        """
        run_once()'s entry for a claim it made inside its caller's atomic
        block, added under `call`, its own key, just before it hands the
        claim to execute(): this thread, and the claim's pair. The lock is
        taken as _hand_off takes it, since run_once() can run on a task's
        thread under a timeout.
        """
        entry = (threading.get_ident(), db_task.pk, db_task.lease_epoch)
        lock = self._in_flight_lock
        held: list[bool] = []
        try:
            held.extend(map(lock.acquire, (True,)))
            self._claimed_in_callers_atomic_block[call] = entry
        finally:
            if held:
                lock.release()

    def _drop_claimed_in_callers_atomic_block(self, call: object) -> None:
        """
        Drop run_once()'s entry under `call`, if execute() did not take it,
        and nothing else: an override that raised, or returned without
        calling the base execute(), leaves nothing behind, and no other
        call's entry goes with it. The entry is dropped in the finally of
        the acquire, as _claiming counts a claim out, so an exception
        delivered as the lock is taken does not leave it behind.
        """
        lock = self._in_flight_lock
        held: list[bool] = []
        try:
            held.extend(map(lock.acquire, (True,)))
        finally:
            if held:
                try:
                    self._claimed_in_callers_atomic_block.pop(call, None)
                finally:
                    lock.release()

    def _run_attempt(self, db_task: OxTask, *, inline: bool = False) -> bool:
        """
        One attempt: rebuild the task, call it, record what happened. Returns
        True when the attempt's outcome was written to the row, and False when
        it was not: the lease was lost, or the write failed.

        The task is rebuilt from the row for every attempt, so the policy it
        runs under is the one the code declares now, with the row's stored
        budget. That policy is resolved once, here, and kept for this
        attempt: the timeout is chosen before the call, and the backoff that
        _handle_failure consults is the one this rebuild found, not a second
        import halfway through recording the failure. An attempt that fails
        before the rebuild, because the task no longer imports, its module
        raised or its declaration was refused, has a policy with no task: it
        takes the row's budget and the worker's backoff, and recording the
        failure does not import the task again. execute() clears the policy
        when the attempt ends.
        """
        from .results import task_from_db, task_result_from_db

        started = time.monotonic()
        attempt = (db_task.pk, db_task.lease_epoch)
        # Before anything of the attempt is set up: raised here, execute()
        # leaves the pair unsettled, as for any attempt that recorded nothing.
        # Not for the attempt this worker's pool dispatched, which has no
        # caller; any other, run_once()'s, run_tasks()' or the application's
        # own execute(), even one made inside a task on a pool thread, is
        # checked.
        if getattr(self._attempt_local, "dispatched", None) != attempt:
            _refuse_a_manual_transaction(self._db_alias, "execute()", claiming=False)
        # Before the task can open a block of its own: what is inside one
        # now is the caller's, and a timeout leaves it to them.
        callers = _caller_transactions()
        self._attempt_local.policy = _AttemptPolicy(
            attempt=attempt,
            task=None,
            backoff=None,
            inline=inline,
            caller_transactions=callers,
        )
        try:
            task = task_from_db(db_task)
            self._attempt_local.policy = _AttemptPolicy(
                attempt=attempt,
                task=task,
                backoff=task_policy(task)[1],
                inline=inline,
                caller_transactions=callers,
            )
            task_result = task_result_from_db(db_task, task=task)
            handle: _AttemptMetadata | None = None
            if task.takes_context:
                # Only a task that is given a context can reach its metadata,
                # so only its attempt pays for any of this.
                handle = _AttemptMetadata(self, db_task, task_result)
                self._attempt_local.policy = dataclasses.replace(
                    self._attempt_local.policy, metadata=handle
                )
            # send_robust: these are an observability surface, and a
            # receiver's exception is not the task's fault. task_started fires
            # before the function is reached, so a receiver that raises must
            # not be charged to the task as an attempt.
            task_started.send_robust(sender=type(self.backend), task_result=task_result)
            logger.debug(
                "Starting task id=%s path=%s (attempt %d/%d)",
                db_task.id,
                db_task.task_path,
                db_task.attempts,
                db_task.max_attempts,
                extra=self._log_extra("task_started", db_task),
            )
            # The task's own timeout, then its queue's, then the worker's.
            timeout = self.timeouts.for_attempt(
                db_task.queue_name, task_policy(task)[2]
            )
            # A with statement adds no frame, so the seam leaves the stored
            # traceback as it was; see _task_body.
            with self._task_body(db_task):
                if handle is not None:
                    handle.body_started()
                if timeout is None:
                    # No timeout for this attempt: the call is the one the
                    # worker made directly, frame for frame, so the
                    # stored traceback of an ordinary failure is unchanged.
                    if task.takes_context:
                        raw_return_value = task.call(
                            self._task_context(db_task, task_result),
                            *db_task.args,
                            **db_task.kwargs,
                        )
                    else:
                        raw_return_value = task.call(*db_task.args, **db_task.kwargs)
                else:
                    raw_return_value = self._call_task(
                        task, db_task, task_result, timeout
                    )
                return_value = normalize_json(raw_return_value)
        except TaskTimeout as exc:
            duration_ms = _elapsed_ms(started)
            logger.warning(
                "Task id=%s path=%s ran past its %ss timeout on attempt %d/%d; "
                "recording the attempt as failed",
                db_task.id,
                db_task.task_path,
                "?" if exc.timeout is None else f"{exc.timeout:g}",
                db_task.attempts,
                db_task.max_attempts,
                extra=self._log_extra(
                    "task_timed_out",
                    db_task,
                    duration_ms=duration_ms,
                    timeout_s=exc.timeout,
                ),
            )
            self._discard_connections()
            return self._handle_failure(db_task, exc, duration_ms)
        except (KeyboardInterrupt, SystemExit) as exc:
            # Aimed at the process, not at this task. On the pool it is
            # recorded as a failed attempt and kept there deliberately: one
            # task calling sys.exit() must not be able to stop a fleet, and
            # raising out of a pool thread would end only that thread anyway.
            #
            # Inline is the opposite. run_once() is called from somebody
            # else's process, and swallowing their Ctrl-C into a task failure
            # takes an interrupt they aimed at their own program and files it
            # against the work.
            if inline:
                raise
            return self._handle_failure(db_task, exc, _elapsed_ms(started))
        except BaseException as exc:
            return self._handle_failure(db_task, exc, _elapsed_ms(started))
        else:
            duration_ms = _elapsed_ms(started)
            # A task that caught a database error which ended its connection
            # still succeeded, and this write is the only record of it. On the
            # dead connection it would raise, leave the row RUNNING with its
            # lease no longer renewed, and the reaper would run the task
            # again. Only connections an error left unusable are dropped, so
            # an ordinary success costs no statement here. A connection that
            # died unnoticed is found by the write itself, which then goes
            # once more on another; _write_outcome_reconnecting says when.
            self._discard_unusable_connections()
            self._flush_metadata(db_task)
            if not self._write_outcome_reconnecting(
                db_task,
                status=OxTask.Status.SUCCESSFUL,
                duration_ms=duration_ms,
                return_value=return_value,
                # The errors this execution started with, which is what the
                # row holds unless the reaper wrote its lost-lease note in
                # the meantime. That note says the outcome was never
                # observed, and this write is the observation, so it goes.
                # Leaving it would hand every error reporter reading
                # result.errors an exception nobody raised, on a task that
                # succeeded. _handle_failure rebuilds errors from the same
                # list, so both resolutions leave the same kind of record.
                errors=db_task.errors,
                # Process time, not the lease clock; _lease_now says why.
                finished_at=timezone.now(),
                locked_by=None,
                locked_at=None,
                lease_expires_at=None,
            ):
                return False
            logger.info(
                "Task id=%s path=%s succeeded in %dms",
                db_task.id,
                db_task.task_path,
                duration_ms,
                extra=self._log_extra(
                    "task_succeeded", db_task, duration_ms=duration_ms
                ),
            )
            task_finished.send_robust(
                sender=type(self.backend),
                task_result=task_result_from_db(db_task, task=task),
            )
            return True

    def _task_context(
        self, db_task: OxTask, task_result: "TaskResult[..., Any]"
    ) -> OxTaskContext[Any, Any]:
        """
        The context a takes_context task is called with: the attempt's own,
        one object for the whole attempt whichever call site reaches the
        task. A call for a result this attempt did not build gets a context
        that can read metadata and cannot save it.
        """
        policy = self._attempt_policy(db_task)
        handle = None if policy is None else policy.metadata
        if handle is not None and handle.context.task_result is task_result:
            return handle.context
        return OxTaskContext(task_result=task_result)

    def _flush_metadata(self, db_task: OxTask) -> None:
        """The end-of-attempt save, for this thread's attempt on `db_task`."""
        policy = self._attempt_policy(db_task)
        if policy is not None and policy.metadata is not None:
            policy.metadata.flush()

    def _metadata_mark(self, db_task: OxTask) -> tuple[Any, str | None] | None:
        """
        What the row is known to hold as metadata, for a _task_body that
        opens a savepoint on the worker's database around this thread's
        attempt on `db_task`; None when the attempt has no metadata to save.
        """
        policy = self._attempt_policy(db_task)
        if policy is None or policy.metadata is None:
            return None
        return policy.metadata.mark()

    def _metadata_rolled_back(
        self, db_task: OxTask, mark: tuple[Any, str | None] | None
    ) -> None:
        """
        The savepoint `mark` was taken at has been rolled back, and with it
        every save this thread's attempt on `db_task` made since.
        """
        policy = self._attempt_policy(db_task)
        if mark is not None and policy is not None and policy.metadata is not None:
            policy.metadata.rolled_back(mark)

    def _save_metadata(self, db_task: OxTask, cleaned: CleanMetadata) -> bool:
        """
        Write `cleaned` as the row's metadata while this attempt holds the
        lease: one UPDATE of that column alone, under the outcome write's own
        fence, and True when it landed.

        It sets nothing else. A save is not a renewal and touches no indexed
        column, and it does not go through _write_outcome, so nothing that
        hooks the outcome sees it. Empty metadata is stored as NULL.
        """
        return bool(
            OxTask.objects.using(self._db_alias)
            .filter(
                pk=db_task.pk,
                lease_epoch=db_task.lease_epoch,
                status__in=WRITABLE_STATUSES,
            )
            .update(metadata=None if cleaned.empty else cleaned.value)
        )

    def _task_body(self, db_task: OxTask) -> AbstractContextManager[None]:
        """
        The context an attempt's task body runs in: entered once the task is
        rebuilt, its task_started signal sent and its timeout chosen, and left
        when the call has returned and its value been converted for storage,
        before the outcome is recorded. It encloses nothing else, so a
        failure in the rebuild, a signal or the outcome write never passes
        through it.

        The worker's own is empty. django_ox.testing.run_tasks() gives the
        body a savepoint and runs its commit callbacks here. An exception the
        body raises reaches the failure handling as the same object with the
        same traceback, unless the context raises one of its own in its
        place; the with statement that enters it is in _run_attempt's frame
        and adds none.
        """
        return nullcontext()

    # -- timeouts ----------------------------------------------------------

    def _call_task(
        self,
        task: "Task[..., Any]",
        db_task: OxTask,
        task_result: "TaskResult[..., Any]",
        timeout: float,
    ) -> Any:
        """
        Call the task function under a timeout and return what it returned.

        The attempt is registered with the watchdog for the duration of the
        call, and the attempt's deadline is published for deadline() and
        remaining(). An attempt with no timeout never comes here: _run_attempt
        calls the task directly.

        A sync task is interrupted by TaskTimeout raised on this thread, at
        the next bytecode after the deadline. The exception can therefore
        surface anywhere between registration and deregistration, including
        inside the deregistration itself. One that lands in the task is the
        timeout. One that lands in the deregistration arrived after the
        task had already returned or raised, so it is absorbed there, the
        deregistration is finished, and the task's own outcome stands; the
        flush in _disarm is what makes that delivery happen there rather
        than in the bookkeeping that follows. Past the deregistration
        nothing is pending, because the watchdog injects only while the
        entry is present and the entry is gone. An async task is cancelled
        inside its event loop instead.

        A thread that a coverage tool or debugger is watching is left
        alone. The attempt is registered for the grace backstop and nothing
        is raised inside it, so a task that returns first is recorded as
        whatever it did, however long it ran, and one still running when the
        backstop fires is recorded as failed and recycles the worker.
        """

        def invoke() -> Any:
            if task.takes_context:
                return task.call(
                    self._task_context(db_task, task_result),
                    *db_task.args,
                    **db_task.kwargs,
                )
            return task.call(*db_task.args, **db_task.kwargs)

        if iscoroutinefunction(task.func):
            return self._call_async(task, db_task, task_result, timeout)

        ident = threading.get_ident()
        token = _deadline.set(None)
        monotonic_token = _deadline_monotonic.set(None)
        try:
            try:
                # Registered inside the try, so that a delivery landing
                # between the registration and the call (the watchdog may
                # inject the moment _arm releases the lock) unwinds through
                # the deregistration below like any other.
                watch = self._arm(ident, db_task, timeout, injectable=True)
                _deadline.set(watch.deadline_at)
                _deadline_monotonic.set(watch.deadline)
                return invoke()
            finally:
                # The absorbing try lives in this frame on purpose: the
                # first place a pending delivery can land after invoke()
                # returns is the entry of _disarm, which is inside it.
                try:
                    self._disarm(ident)
                except TaskTimeout:
                    self._disarm(ident)
        except BaseException as exc:
            timed_out = _timeout_in(exc)
            if timed_out is None:
                raise
            self._describe_timeout(timed_out, timeout)
            if timed_out is exc:
                raise
            # Something raised while the task unwound from its timeout, and
            # that is what reached here. The attempt timed out; record it
            # as one, with the whole chain in the traceback.
            raise TaskTimeout(
                self._timeout_message(timeout, unwound=type(exc).__qualname__),
                timeout=timeout,
            ) from exc
        finally:
            _deadline.reset(token)
            _deadline_monotonic.reset(monotonic_token)

    def _call_async(
        self,
        task: "Task[..., Any]",
        db_task: OxTask,
        task_result: "TaskResult[..., Any]",
        timeout: float,
    ) -> Any:
        """
        Run a coroutine task under asyncio's own timeout.

        The coroutine is cancelled at the deadline, sees CancelledError at
        the await it was on like any cancelled coroutine, and the
        cancellation becomes a TaskTimeout out here, with the cancellation
        as its cause so the record shows where the task was. Nothing is
        injected: asgiref runs the loop on a thread of its own, and the
        loop already has a cooperative way to stop. The watchdog still
        registers the attempt, for the grace backstop only.
        """

        # Taken here, on the attempt's thread: run() is on the event loop's,
        # where this thread's attempt record cannot be read.
        context = (
            self._task_context(db_task, task_result) if task.takes_context else None
        )

        async def run() -> Any:
            if context is not None:
                awaitable = task.func(context, *db_task.args, **db_task.kwargs)
            else:
                awaitable = task.func(*db_task.args, **db_task.kwargs)
            coroutine = cast("Coroutine[Any, Any, Any]", awaitable)
            try:
                async with asyncio.timeout(timeout) as scope:
                    return await coroutine
            except TimeoutError as exc:
                if not scope.expired():
                    raise
                raise TaskTimeout(
                    self._timeout_message(
                        timeout, delivered="its coroutine was cancelled"
                    ),
                    timeout=timeout,
                ) from (exc.__cause__ or exc)

        ident = threading.get_ident()
        watch = self._arm(ident, db_task, timeout, injectable=False)
        token = _deadline.set(watch.deadline_at)
        monotonic_token = _deadline_monotonic.set(watch.deadline)
        try:
            return async_to_sync(run)()
        finally:
            self._disarm(ident)
            _deadline.reset(token)
            _deadline_monotonic.reset(monotonic_token)

    def _timeout_message(
        self,
        timeout: float,
        *,
        delivered: str = "TaskTimeout was raised inside it",
        unwound: str | None = None,
    ) -> str:
        then = (
            " and this attempt is recorded as failed"
            if unwound is None
            else f", {unwound} was raised while it unwound, and this attempt is "
            "recorded as failed"
        )
        return (
            f"Task ran past the {timeout:g}s timeout on worker "
            f"{self.worker_id!r}; {delivered}{then}."
        )

    def _describe_timeout(self, exc: TaskTimeout, timeout: float) -> None:
        """
        Fill in an injected TaskTimeout. It was raised by class, so it
        carries no message and no timeout; one the task raised itself
        keeps whatever it said.
        """
        if exc.timeout is None:
            exc.timeout = timeout
        if not any(exc.args):
            exc.args = (self._timeout_message(timeout),)

    def _discard_connections(self) -> None:
        """
        Drop every database connection this thread holds, whatever state
        it is in, so that the outcome write opens a fresh one.

        A TaskTimeout is delivered at the next line of Python, and a
        driver that runs a statement through Python (psycopg does) can
        take it after the query was sent and before its result was read;
        the connection then has a command in flight and refuses the next
        one. A delivery inside atomic()'s entry or exit leaves Django's
        wrapper inside a transaction no exit will ever close, and that
        state survives close(): Django keeps a connection closed inside a
        transaction so that the next query fails loudly. Reset the
        transaction state first, so close() forgets the object. The lease
        epoch is unchanged, so the outcome write is the same write on
        either connection.

        A connection that was already inside an atomic block when the
        attempt started is not the attempt's to drop. It carries its
        caller's transaction: run_once() inside their atomic(), or inside a
        TestCase. Resetting and closing it would roll that transaction back,
        the claim and the caller's own rows with it, and leave the
        connection in autocommit, where every write after it commits for
        real. The rolled back claim gives its lease epoch back, so the next
        claim of the row is granted the same pair, and this attempt's
        failure write and its metadata save would land on that claim's row.
        It stays open, with its flags as they are, and is only put back at
        the caller's depth, _restore_caller_transaction; the outcome write
        then lands inside the caller's transaction. Which connections those
        are is recorded as the attempt starts rather than read here. On a
        worker's own thread no connection is inside a block when an attempt
        starts, and one found inside a block now is there because the
        delivery cut through the task's own atomic() entry or exit, the case
        the reset above exists for.
        """
        policy: _AttemptPolicy | None = getattr(self._attempt_local, "policy", None)
        callers = () if policy is None else policy.caller_transactions
        for conn in connections.all(initialized_only=True):
            caller = next((c for c in callers if c.connection is conn), None)
            if caller is not None:
                _restore_caller_transaction(conn, caller)
                continue
            conn.in_atomic_block = False
            conn.savepoint_ids = []
            conn.atomic_blocks = []
            conn.needs_rollback = False
            conn.closed_in_transaction = False
            # close() drops its reference to the driver connection even
            # when closing it raises; a connection broken this way may.
            with suppress(Error):
                conn.close()

    def _discard_unusable_connections(self) -> None:
        """
        Close this thread's connections that an error has left unusable, so
        what runs next on this thread, the outcome write and a task's
        backoff before it, checks out or opens another instead of failing
        on the dead one. A failure checks twice when a backoff was asked:
        before it, and after it, since the callback is task code and can end
        one too.

        A task can end its own connection and still reach an outcome: a
        statement the server terminated, a failover, a network drop it
        raised through or caught. Django notices only at the end of a
        request, in close_old_connections(), and a worker's attempt is not
        a request, so without this the write runs on the dead connection,
        raises, and leaves the row RUNNING with its lease no longer renewed.

        This is Django's own test from close_old_connections(), narrowed to
        what is certain: a connection with an error since its last commit
        that fails is_usable(). Checking only flagged connections keeps the
        ordinary outcome free of any extra statement, and a flagged one that
        still answers is kept. The price is that a connection that died with
        no statement failing on it, while the task was not using it, is not
        flagged, and the write is the first to find it dead; that write goes
        once more on another connection, _write_outcome_reconnecting.

        Closing a pooled connection hands it back for Django's pool to
        discard, and the write then checks out one the pool held idle.
        After a restart those are as dead as the one closed, so each close
        here also sweeps its alias's pool, _close_lost_connection, which
        discards them without testing any when the driver reports the
        closed one lost. That does not make the write's connection certain
        to be alive: a replacement may still be connecting, and the
        database may still be down. A connection that is kept, or that has
        no pool, costs no sweep.

        One inside an atomic block is left alone: it belongs to whoever
        opened the block, and closing it would end their transaction; an
        inline run_once() inside a caller's transaction is theirs. Every
        alias this thread has opened is checked, not only the worker's: the
        task_finished receivers after the write run on this thread too. Runs
        on the attempt's own thread only, because Django's connections are
        per thread and another thread's are not this one's to close.
        """
        for conn in connections.all(initialized_only=True):
            if conn.connection is None or conn.in_atomic_block:
                continue
            if conn.errors_occurred and not conn.is_usable():
                _close_lost_connection(conn)

    def _note_injection_unavailable(self) -> None:
        """
        Say once, not once per attempt, that this interpreter cannot raise
        TaskTimeout inside a thread, so the grace backstop is the whole
        enforcement.
        """
        with self._backstop_only_lock:
            if self._backstop_only_notice:
                return
            self._backstop_only_notice = True
        logger.warning(
            "Worker %s cannot raise TaskTimeout inside a running task on "
            "this interpreter, so the %gs grace backstop is the whole "
            "enforcement. A task that returns before the backstop fires "
            "is recorded as whatever it did, however long it ran; one "
            "still running when it fires is recorded as failed and "
            "recycles this worker with exit code %d",
            self.worker_id,
            self.timeouts.grace,
            RECYCLE_EXIT_CODE,
            extra={
                "event": "timeouts_backstop_only",
                "worker_id": self.worker_id,
                "reason": "interpreter",
                "grace_s": self.timeouts.grace,
            },
        )

    def _note_backstop_only(self, tracer: str) -> None:
        """
        Say once, not once per attempt, that a tracing tool is holding this
        worker's timeouts to the grace backstop.
        """
        with self._backstop_only_lock:
            if self._backstop_only_notice:
                return
            self._backstop_only_notice = True
        logger.warning(
            "Worker %s runs its tasks under %s, so TaskTimeout is not raised "
            "inside a running sync task (an async task is still cancelled at "
            "its deadline) and the %gs grace backstop is the whole "
            "enforcement. A task that returns before the backstop fires is "
            "recorded as whatever it did, however long it ran; one still "
            "running when it fires is recorded as failed and recycles this "
            "worker with exit code %d",
            self.worker_id,
            tracer,
            self.timeouts.grace,
            RECYCLE_EXIT_CODE,
            extra={
                "event": "timeouts_backstop_only",
                "worker_id": self.worker_id,
                "reason": "tracing_tool",
                "tracer": tracer,
                "grace_s": self.timeouts.grace,
            },
        )

    def _arm(
        self, ident: int, db_task: OxTask, timeout: float, *, injectable: bool
    ) -> _Watch:
        # Asked here, on the thread the exception would be raised inside,
        # and asked for every attempt: the trace hook is per thread, so the
        # watchdog cannot answer this from its own, and a tool can be
        # installed long after the worker started. A tool that starts
        # watching this thread after the attempt is armed is not seen until
        # the next attempt; there is no way to read another thread's hook,
        # so the watchdog cannot re-ask at the deadline.
        tracer = (
            _active_tracer() if injectable and _inject_async_exc is not None else None
        )
        if tracer is not None:
            self._note_backstop_only(tracer)
        elif injectable and _inject_async_exc is None:
            self._note_injection_unavailable()
        now = time.monotonic()
        policy = self._attempt_policy(db_task)
        watch = _Watch(
            ident=ident,
            # The watchdog writes the stuck record onto its own copy, so the
            # epoch it moves is never mirrored onto the instance the stuck
            # thread still holds; that thread's own write stays fenced.
            db_task=copy.copy(db_task),
            attempt=(db_task.pk, db_task.lease_epoch),
            timeout=timeout,
            started=now,
            deadline=now + timeout,
            deadline_at=timezone.now() + timedelta(seconds=timeout),
            injectable=injectable and tracer is None,
            tracer=tracer,
            live=db_task,
            metadata=None if policy is None else policy.metadata,
        )
        with self._watch_lock:
            self._watches[ident] = watch
            if self._watchdog is None or not self._watchdog.is_alive():
                self._watchdog = Thread(
                    target=self._watchdog_loop, name="ox-watchdog", daemon=True
                )
                self._watchdog.start()
            self._watch_cv.notify_all()
        return watch

    def _disarm(self, ident: int) -> None:
        # This runs while an injection can still be pending, and on Python
        # 3.14 a with statement acquires the lock one instruction before
        # the block's cleanup covers it, so a delivery attributed to the
        # acquiring call would leave the lock held with nobody to release
        # it. extend(map(...)) makes the acquire and its record one
        # indivisible instruction: `held` is non-empty exactly when this
        # thread took the lock, whatever instruction the delivery hits,
        # and the finally is installed before any of it runs.
        held: list[bool] = []
        try:
            held.extend(map(self._watch_lock.acquire, (True,)))
            if self._watches.pop(ident, None) is not None:
                # The watchdog may be sleeping out this attempt's grace;
                # wake it so it recomputes from what is left.
                self._watch_cv.notify_all()
        finally:
            if held:
                self._watch_lock.release()
        _flush_pending_async_exc()

    def _watchdog_loop(self) -> None:
        """
        Fire deadlines and grace backstops. One thread for every attempt
        this worker has under a timeout; it exits when idle and is started
        again by the next attempt that needs it.
        """
        with _outside_the_pool(self._db_alias) as own:
            try:
                while True:
                    with self._watch_lock:
                        if not self._watches:
                            self._watch_cv.wait(WATCHDOG_IDLE)
                            if not self._watches:
                                self._watchdog = None
                                return
                        due = min(
                            watch.grace_at if watch.fired else watch.deadline
                            for watch in self._watches.values()
                        )
                        remaining = due - time.monotonic()
                        if remaining > 0:
                            self._watch_cv.wait(min(remaining, WATCHDOG_MAX_WAIT))
                        stuck = self._fire_due()
                    if stuck:
                        self._record_stuck(own, stuck)
            finally:
                connections.close_all()

    def _record_stuck(self, own: _OwnConnection | None, stuck: list[_Watch]) -> None:
        """
        Record the attempts in `stuck` and recycle as _handle_stuck says,
        as one batch on one connection, which _watchdog_connection acquires
        for the first record and every other record in the batch reuses.

        An attempt whose grace passes while the batch is acquiring its
        connection or recording joins the batch. Attempts that go stuck
        together, their graces milliseconds apart, would otherwise fall
        into batches of their own, and each would wait out an acquisition
        of its own before its recycle.
        """
        # This thread is the whole of the timeout backstop and nothing
        # restarts it mid-attempt, so a failure on one watch must not end it
        # for the others, nor a failure to give the batch's connection back
        # end it at all. _fire_due has already taken these watches out of
        # the table, so the loop carries on rather than retrying a watch
        # whose grace has passed.
        try:
            with self._watchdog_connection(own):
                while stuck:
                    for watch in stuck:
                        try:
                            self._handle_stuck(watch)
                        except Exception:
                            logger.exception(
                                "Worker %s could not record a stuck attempt; "
                                "the timeout backstop continues for the others",
                                self.worker_id,
                                extra={
                                    "event": "watchdog_error",
                                    "worker_id": self.worker_id,
                                },
                            )
                    with self._watch_lock:
                        stuck = self._fire_due()
        except Exception:
            # Every record in the batch has run by now: only giving its
            # connection back failed.
            logger.exception(
                "Worker %s could not give back the connection its timeout "
                "watchdog recorded stuck attempts on; the timeout backstop "
                "continues",
                self.worker_id,
                extra={"event": "watchdog_error", "worker_id": self.worker_id},
            )

    @contextmanager
    def _watchdog_connection(self, own: _OwnConnection | None) -> Iterator[None]:
        """
        Put one connection under a batch of stuck-attempt records: the
        watchdog's own, opened by its deadline as renewal's is, or else one
        from Django's pool, waited for at most POOL_FALLBACK_WAIT. Either is
        acquired once, and no record in the batch connects again: when
        there is neither, or the one there is stops working part way, every
        record after that fails at once, and each recycle still happens.
        So the recycle is delayed by at most one bounded acquisition
        sequence, whatever the batch's size, except that resolving a host
        name is not bounded by the deadline. The connection is closed, or
        given back to the pool, when the batch ends, however it ends; the
        next batch acquires one again.

        Without a pool the batch runs on the thread's ordinary connection,
        as Django opens it, and that too is closed when the batch ends,
        however it ends. The thread lives as long as any attempt is under a
        timeout, and nothing else closes its connection until the thread
        exits. Kept, a connection the server ended between two batches (a
        restart, a failover) failed every record of the second, and each of
        those rows stayed RUNNING until the reaper took it back, with no
        TaskTimeout recorded and no backoff. A connection that breaks during
        a batch still fails the records after it, as the pooled batch's does.
        """
        if own is None:
            try:
                yield
            finally:
                # Quiet about a database error, as own.close() is; anything
                # else reaches _record_stuck, which logs it and carries on.
                with suppress(Error):
                    connections[self._db_alias].close()
            return
        with ExitStack() as scope:
            scope.callback(own.close)
            try:
                own.open(time.monotonic() + own.budget)
            except Exception as exc:
                try:
                    scope.enter_context(
                        own.borrowed(POOL_FALLBACK_WAIT, reconnect=False)
                    )
                except Exception as pool_exc:
                    logger.warning(
                        "Worker %s's timeout watchdog has no connection to "
                        "record a stuck attempt on: not its own (%s), and "
                        "none from the connection pool (%s)",
                        self.worker_id,
                        _reason(exc),
                        _reason(pool_exc),
                        extra={
                            "event": "watchdog_connection_unavailable",
                            "worker_id": self.worker_id,
                            "error": _reason(exc),
                            "fallback_error": _reason(pool_exc),
                        },
                    )
            own.connect_by(-math.inf)
            yield

    def _fire_due(self) -> list[_Watch]:
        """
        Under the watch lock: inject into every attempt past its deadline,
        and take out of the table every attempt past its grace. Returns the
        latter; the caller records them without holding the lock.
        """
        now = time.monotonic()
        stuck: list[_Watch] = []
        for ident, watch in list(self._watches.items()):
            if not watch.fired and now >= watch.deadline:
                watch.fired = True
                watch.grace_at = now + self.timeouts.grace
                if watch.injectable and _inject_async_exc is not None:
                    _inject_async_exc(ident)
            elif watch.fired and now >= watch.grace_at:
                del self._watches[ident]
                stuck.append(watch)
        return stuck

    def _handle_stuck(self, watch: _Watch) -> None:
        """
        The backstop. The thread did not stop within the grace. The usual
        reason is a call that never returns to Python, where TaskTimeout
        cannot land (a socket with no timeout, a sleep, a lock), but a task
        that caught the exception and kept running looks the same from
        here, and the record says only what was seen. Record the attempt
        as failed and move the lease epoch so nothing the thread writes
        later lands, stop renewing its lease, and recycle this worker so
        the thread dies with the process. Runs on the watchdog thread, on
        its own connection.
        """
        db_task = watch.db_task
        live = watch.live
        if live is not None and "metadata" in live.__dict__:
            # The copy was taken when the timeout was armed, before the body
            # ran, and a save replaces the value on the attempt's own
            # instance, never on this copy. This is the last value its thread
            # recorded as stored, which a final record of an attempt that
            # sent a save replaces with what the row holds once its write has
            # landed, _read_stored_metadata. It stays where that read fails.
            db_task.metadata = live.__dict__["metadata"]
        duration_ms = _elapsed_ms(watch.started)
        with self._in_flight_lock:
            self._in_flight.discard(watch.attempt)
            self._in_callers_atomic_block.discard(watch.attempt)
            # Its thread is still inside the body, so its row must never be
            # released as a claim that did not happen, whatever the record
            # below manages; see _recover_claims.
            self._unsettled.add(watch.attempt)
        logger.error(
            "Task id=%s path=%s did not stop %gs after its %gs timeout on "
            "attempt %d/%d; recording the attempt as failed and recycling "
            "worker %s",
            db_task.id,
            db_task.task_path,
            self.timeouts.grace,
            watch.timeout,
            db_task.attempts,
            db_task.max_attempts,
            self.worker_id,
            extra=self._log_extra(
                "task_stuck",
                db_task,
                duration_ms=duration_ms,
                timeout_s=watch.timeout,
                grace_s=self.timeouts.grace,
            ),
        )
        if watch.tracer is not None:
            delivered = (
                f"nothing was raised inside it, because this worker's threads "
                f"are watched by {watch.tracer}"
            )
            usually = ""
        elif not watch.injectable:
            delivered = "its coroutine was cancelled at the deadline"
            usually = (
                " A thread that does not stop is usually in a call that never "
                "returns to Python (a socket with no timeout, time.sleep(), a "
                "lock, a long database statement), or the task caught the "
                "cancellation and kept running."
            )
        elif _inject_async_exc is None:
            delivered = (
                "nothing was raised inside it, because this interpreter "
                "cannot raise TaskTimeout inside a running task"
            )
            usually = ""
        else:
            delivered = "TaskTimeout was raised inside it at the deadline"
            usually = (
                " A thread that does not stop is usually in a call that never "
                "returns to Python (a socket with no timeout, time.sleep(), a "
                "lock, a long database statement), or the task caught "
                "TaskTimeout and kept running."
            )
        exc = TaskTimeout(
            f"Task ran past the {watch.timeout:g}s timeout on worker "
            f"{self.worker_id!r}: {delivered}, and the thread did not stop "
            f"within the {self.timeouts.grace:g}s grace.{usually} This attempt "
            f"is recorded as failed, the worker is recycling so that the thread "
            f"dies with the process, and the outcome the thread eventually "
            f"reports is refused by the lease.",
            timeout=watch.timeout,
        )
        # Held for this record on the watchdog's thread, where nothing else
        # of the attempt can be read: _handle_failure takes no attempt, and
        # _read_stored_metadata asks this handle whether to read.
        self._attempt_local.stuck_metadata = watch.metadata
        try:
            self._handle_failure(db_task, exc, duration_ms, release=True)
        except Exception:
            # Every exception, not a chosen class. The thread is wedged
            # whether or not this write succeeds, and the recycle below is
            # what stops the worker keeping a dead pool slot and waiting for
            # that thread forever; anything that escapes here skips it.
            #
            # `django.db.Error` is not a wide enough net. Django raises
            # ValueError from adapt_datetimefield_value on a naive value, and
            # a driver can raise UnicodeEncodeError on a traceback character
            # the column's charset cannot hold. Neither is a database error
            # by Django's taxonomy, and both reach this path.
            logger.warning(
                "Worker %s could not record the stuck attempt for task id=%s; "
                "recycling anyway",
                self.worker_id,
                db_task.id,
                exc_info=True,
                extra=self._log_extra("task_stuck_unrecorded", db_task),
            )
        finally:
            self._attempt_local.stuck_metadata = None
        # Whether the write landed and whether the thread is stuck are
        # different questions. A lost write can mean the thread's own
        # outcome landed first, so it did come back; it can equally mean a
        # reaper requeued the row underneath us while the thread runs on.
        # Only the thread knows whether it is still inside this attempt, so
        # ask it; the answer does not depend on any database write.
        #
        # Written under the lock `_stuck_alive` iterates it under. The drain
        # is what holds the process open while a stuck attempt is still
        # running, so its iteration must never see this dict change size.
        with self._in_flight_lock:
            still_running = self._running_on.get(watch.ident) == watch.attempt
            if still_running:
                self._stuck[watch.ident] = watch.attempt
        if still_running:
            self._recycle(db_task)

    def _recycle(self, db_task: OxTask) -> None:
        if self._recycling:
            return
        self._recycling = True
        logger.warning(
            "Worker %s recycling: no new claims, draining the other in-flight "
            "tasks, then exiting with code %d",
            self.worker_id,
            RECYCLE_EXIT_CODE,
            extra={
                "event": "worker_recycling",
                "worker_id": self.worker_id,
                "task_id": str(db_task.id),
                "exit_code": RECYCLE_EXIT_CODE,
            },
        )
        self._stop.set()

    @property
    def recycling(self) -> bool:
        """
        True once the backstop has given up on a thread. run() then drains
        and returns, and the process must exit with RECYCLE_EXIT_CODE via
        os._exit, because the stuck thread is not a daemon and would block a
        normal exit at interpreter shutdown, which is the exact wait the
        recycle exists to end.

        `manage.py ox_worker` does that, and the supervisor reads the code and
        replaces the child. Anyone embedding Worker.run() has to do it too:
        returning from run() is not the end of it, and a caller who simply
        falls out of main() hangs on the thread that was abandoned.
        """
        return self._recycling

    def _stuck_alive(self) -> int:
        """
        How many pool threads are still inside an attempt we gave up on.

        Counted by the attempt, not by the thread being alive. A pool thread
        is reused, so its ident is still alive and idle after a stuck task
        finally returns, and alive again under the next task. Counting idents
        therefore over-counts, and the drain would stop waiting for healthy
        work and let the process exit out from under it.
        """
        with self._in_flight_lock:
            return sum(
                1
                for ident, attempt in self._stuck.items()
                if self._running_on.get(ident) == attempt
            )

    def _handle_failure(
        self,
        db_task: OxTask,
        exc: BaseException,
        duration_ms: int,
        *,
        release: bool = False,
    ) -> bool:
        """
        Record a failed attempt: a retry with backoff, or FAILED when the
        attempts are spent. Returns True when the write landed.

        The row's max_attempts decides whether attempts are spent, whatever
        the task declares now. With attempts left, the delay is the task's
        own backoff's answer when the attempt resolved one (see
        _backoff_decision), and the worker's exponential backoff otherwise.
        A backoff that answers None records FAILED now.

        release=True is the stuck-thread case. The execution is being taken
        off the row while its thread is still running, so the write also
        moves the lease epoch, the same way the reaper moves it when it
        takes a row off a worker that went quiet. Whatever that thread
        writes later carries the old number and matches nothing. That path
        never calls a task's backoff: it runs on the watchdog thread, whose
        job is to fence the row and recycle the worker, not to run task code.
        """
        from .results import task_result_from_db

        if not release:
            # A task can end its own connection and then fail, often because
            # of it: a statement the server terminated, a network drop it
            # raised through. The write below runs on this thread's
            # connection for the worker's alias, and on the dead one it
            # raises: the row stays RUNNING with its lease no longer renewed,
            # the error is never recorded, and the reaper later requeues the
            # row with no backoff, or marks it LOST on its last attempt. The
            # task's backoff, when there is one to ask, runs next on the
            # same fresh connections. The stuck-thread record, release=True,
            # runs on the watchdog's own connection while the task's thread
            # may still be using its own, which is not the watchdog's to
            # close.
            self._discard_unusable_connections()
            # Before the backoff is asked, so its result and the next
            # attempt both start from what was stored. Never on the
            # stuck-thread record: that thread may still be changing the
            # dict.
            self._flush_metadata(db_task)
        # The attempt's own record goes once more on another connection
        # when the write finds this thread's connection gone; the stuck-thread
        # record is the watchdog's, on its own connection, and keeps the
        # single write it always had.
        write = self._write_outcome if release else self._write_outcome_reconnecting

        handover: dict[str, Any] = (
            {"lease_epoch": db_task.lease_epoch + 1} if release else {}
        )
        exception_type = type(exc)
        errors = [
            *db_task.errors,
            {
                "exception_class_path": (
                    f"{exception_type.__module__}.{exception_type.__qualname__}"
                ),
                "traceback": _stored_traceback(exc),
            },
        ]
        policy = None if release else self._attempt_policy(db_task)

        delay: float | None = None
        declined = False
        if db_task.attempts < db_task.max_attempts:
            if policy is not None and policy.backoff is not None:
                delay, declined = self._backoff_decision(policy, db_task, exc, errors)
                # The callback is task code on this thread's connections, and
                # it can end one the way the task can: a statement the server
                # terminated, a network drop, caught or raised through. The
                # write below would then fail on it as it would have on the
                # task's. Checked again, at no cost unless an error flagged
                # a connection.
                self._discard_unusable_connections()
            if delay is None and not declined:
                # The exponent is capped before the multiplication, not
                # after. `attempts` is a PositiveSmallIntegerField and can
                # reach 32767, and 2 ** 32766 overflows on the way to a float
                # the min() would have discarded. This runs on the failure
                # path, where raising would leave the row RUNNING for the
                # reaper.
                #
                # Capping at 64 doublings is far past any backoff_max anyone
                # configures and keeps the arithmetic in range.
                doublings = min(max(db_task.attempts - 1, 0), 64)
                delay = min(self.backoff_initial * (2**doublings), self.backoff_max)

        if delay is None:
            if not write(
                db_task,
                status=OxTask.Status.FAILED,
                duration_ms=duration_ms,
                errors=errors,
                # Process time, not the lease clock; _lease_now says why.
                finished_at=timezone.now(),
                locked_by=None,
                locked_at=None,
                lease_expires_at=None,
                **handover,
            ):
                return False
            task_result: TaskResult[..., Any] | None = None
            if release:
                self._read_stored_metadata(db_task)
            if policy is None:
                # No attempt on this thread: the stuck-thread handover, or a
                # caller recording a failure directly. Nothing says whether
                # the task imports, so it is imported to find out.
                try:
                    task_result = task_result_from_db(db_task)
                except ImportError:
                    # Task module no longer importable; the row still records
                    # the failure, but no result object can be built to signal.
                    task_result = None
            elif policy.task is not None:
                # The task this attempt rebuilt, rather than a second import
                # of code that may have changed since.
                task_result = task_result_from_db(db_task, task=policy.task)
            # Otherwise this attempt failed before it had a task, and that
            # failure is the one being recorded. A second import would fail
            # again, and not always with ImportError: a module that raises
            # TypeError or InvalidTask while importing would escape here,
            # after the FAILED write and before task_failed is logged, and
            # the final attempt would read as a worker_error. There is no
            # task to build a result from, so no task_finished is sent.
            if task_result is not None:
                task_finished.send_robust(
                    sender=type(self.backend), task_result=task_result
                )
            if declined:
                logger.error(
                    "Task id=%s path=%s failed on attempt %d/%d (%s); its "
                    "backoff returned None, so it is not retried",
                    db_task.id,
                    db_task.task_path,
                    db_task.attempts,
                    db_task.max_attempts,
                    exception_type.__qualname__,
                    extra=self._log_extra(
                        "task_failed",
                        db_task,
                        duration_ms=duration_ms,
                        exception=exception_type.__qualname__,
                        reason="backoff_declined",
                    ),
                )
            else:
                logger.error(
                    "Task id=%s path=%s failed after %d/%d attempts (%s)",
                    db_task.id,
                    db_task.task_path,
                    db_task.attempts,
                    db_task.max_attempts,
                    exception_type.__qualname__,
                    extra=self._log_extra(
                        "task_failed",
                        db_task,
                        duration_ms=duration_ms,
                        exception=exception_type.__qualname__,
                        reason="attempts_exhausted",
                    ),
                )
        else:
            if not write(
                db_task,
                status=OxTask.Status.READY,
                duration_ms=duration_ms,
                errors=errors,
                run_after=timezone.now() + timedelta(seconds=delay),
                locked_by=None,
                locked_at=None,
                lease_expires_at=None,
                **handover,
            ):
                return False
            logger.warning(
                "Task id=%s path=%s attempt %d/%d failed (%s); retrying in %.1fs",
                db_task.id,
                db_task.task_path,
                db_task.attempts,
                db_task.max_attempts,
                exception_type.__qualname__,
                delay,
                extra=self._log_extra(
                    "task_retrying",
                    db_task,
                    duration_ms=duration_ms,
                    exception=exception_type.__qualname__,
                    retry_in_s=delay,
                ),
            )
        return True

    def _read_stored_metadata(self, db_task: OxTask) -> None:
        """
        Put on the stuck-thread record, `db_task`, the metadata the row holds
        once that record's write has landed: the write moved the lease
        epoch, so no save of the attempt can land after it, and the value
        read is the last one the attempt stored.

        The attempt's own instance, which _handle_stuck copies from first,
        can lag the row: a save still waiting on its statement when the
        watchdog read the instance lands before the record's write, and the
        instance learns of it only when the statement returns. A read that
        fails leaves the value _handle_stuck copied.

        Only an attempt that sent a save reads, and only on the stuck-thread
        path. Asked after the record's write has landed, the answer cannot
        miss a save that landed before it: the attempt says it has sent one
        before the statement leaves. An attempt that sent none, a task
        without context or one that never saved, left the row as it was
        claimed, which is the copy's value, and sends the statements 1.10.0
        sent.
        """
        handle: _AttemptMetadata | None = getattr(
            self._attempt_local, "stuck_metadata", None
        )
        if handle is None or not handle.sent:
            return
        with suppress(Error):
            for held in (
                OxTask.objects.using(self._db_alias)
                .filter(pk=db_task.pk)
                .values_list("metadata", flat=True)
            ):
                db_task.metadata = held

    def _attempt_policy(self, db_task: OxTask) -> _AttemptPolicy | None:
        """The policy this thread's attempt on `db_task` resolved, if any."""
        policy: _AttemptPolicy | None = getattr(self._attempt_local, "policy", None)
        if policy is None or policy.attempt != (db_task.pk, db_task.lease_epoch):
            return None
        return policy

    def _backoff_decision(
        self,
        policy: _AttemptPolicy,
        db_task: OxTask,
        exc: BaseException,
        errors: list[dict[str, str]],
    ) -> tuple[float | None, bool]:
        """
        Ask the task's backoff about this failure: ``(delay, declined)``.

        ``(seconds, False)`` retries after that many seconds, which may
        exceed BACKOFF_MAX: the backend's caps bound its own formula, not a
        task's answer. ``(None, True)`` is the callback answering None,
        which records FAILED now. ``(None, False)`` is a callback that
        raised or answered something unusable; that is logged as
        ``task_policy_error`` and the worker's backoff decides instead.
        Either way the failure recorded is the task's own exception, never
        the callback's.

        The callback runs synchronously on the attempt's thread, before the
        outcome write and inside no transaction of ours, with no row lock
        held. It gets the exception and a TaskResult as the row would read
        if this attempt were final: FAILED, this claim in attempts and
        worker_ids, this error last in errors. That snapshot is in memory
        only; the row goes to READY or FAILED by the write that follows.
        It uses this thread's ordinary Django connections, after
        _handle_failure has dropped any that a timeout or a database error
        left unusable, and any it leaves unusable are dropped again before
        the write. Nothing bounds how long it runs, so it has to be quick.
        """
        from .results import task_result_from_db

        snapshot = copy.copy(db_task)
        snapshot.status = OxTask.Status.FAILED
        snapshot.errors = errors
        snapshot.finished_at = timezone.now()
        backoff = cast("BackoffCallback", policy.backoff)
        try:
            answer = backoff(exc, task_result_from_db(snapshot, task=policy.task))
        except (KeyboardInterrupt, SystemExit):
            # Aimed at the caller's process when inline, as the task's own
            # would be; see _run_attempt. On the pool it is the callback
            # failing like any other.
            if policy.inline:
                raise
            self._log_policy_error(db_task, exc, "raised", exc_info=True)
            return None, False
        # Any other BaseException too: asyncio.CancelledError, or a class of
        # the application's own. Let out of here on the pool, it would leave
        # _handle_failure before the outcome write and the thread with no
        # log line, the row RUNNING until its lease expired and the task's
        # own error never recorded. Inline, one that is not an Exception is
        # the caller's to handle, as the two above are.
        except BaseException as policy_error:
            if policy.inline and not isinstance(policy_error, Exception):
                raise
            self._log_policy_error(db_task, exc, "raised", exc_info=True)
            return None, False
        if answer is None:
            return None, True
        if inspect.isawaitable(answer):
            if inspect.iscoroutine(answer):
                # Never awaited, and closed so Python does not warn that it
                # was not.
                answer.close()
            self._log_policy_error(
                db_task, exc, "returned an awaitable, which is not awaited"
            )
            return None, False
        seconds: float | None = None
        if isinstance(answer, timedelta):
            seconds = answer.total_seconds()
        elif isinstance(answer, int) and not isinstance(answer, bool):
            seconds = answer
        if seconds is None or not 0 <= seconds <= MAX_SECONDS:
            self._log_policy_error(
                db_task,
                exc,
                f"returned {answer!r}, not a whole number of seconds or a "
                f"timedelta from 0 to {MAX_SECONDS:.0f} seconds, or None",
            )
            return None, False
        return float(seconds), False

    def _log_policy_error(
        self,
        db_task: OxTask,
        exc: BaseException,
        what: str,
        *,
        exc_info: bool = False,
    ) -> None:
        logger.error(
            "Task id=%s path=%s attempt %d/%d failed (%s), and its backoff %s; "
            "retrying on the worker's backoff instead",
            db_task.id,
            db_task.task_path,
            db_task.attempts,
            db_task.max_attempts,
            type(exc).__qualname__,
            what,
            exc_info=exc_info,
            extra=self._log_extra(
                "task_policy_error",
                db_task,
                policy="backoff",
                exception=type(exc).__qualname__,
                error=what,
            ),
        )

    # -- reaping -----------------------------------------------------------

    def reap(self) -> int:
        """
        Take tasks back from workers that stopped renewing their lease.

        A RUNNING row whose locked_at is older than lock_timeout has a
        holder that has gone quiet. That is the only thing the reaper knows,
        and it is all it is allowed to act on. It cannot tell a dead worker
        from a starved one, so it never writes a verdict on the work:

        - **Attempts remaining.** Put the row back to READY and bump the
          lease epoch. The bump is what makes this safe to guess at: if the
          old worker was only slow, its finish write now matches nothing,
          and the row it was going to overwrite is somebody else's.
        - **Attempts exhausted.** Mark the row LOST, which says the lease
          was lost and nothing about the outcome. It records no cause,
          because it witnessed none. The epoch is deliberately *not* bumped
          here: LOST is an open question, and the holder of that epoch is
          the only party who could ever answer it, so it keeps the right to
          write the real outcome over the top.

        Returns the number of rows reclaimed. Sends no signal either way: a
        supervisor that has observed nothing has nothing to announce, and
        announcing a guess would be a second task_finished for a task that
        may yet report its own.
        """
        cutoff = _lease_now() - timedelta(seconds=self.lock_timeout)
        # The row's own expiry decides, and this worker's timeout only decides
        # for a row that has none. Deriving the deadline here instead means
        # every reaper answers with its own configuration, so a rolling deploy
        # that changes LOCK_TIMEOUT puts two answers in one fleet and the
        # shorter one reclaims live work from a worker renewing correctly on
        # the longer.
        #
        # NULL is a lease taken before the column existed. Those keep the old
        # comparison until their first renewal fills the column in, which is
        # what lets a fleet upgrade one worker at a time with nothing to run.
        # An expiry older than the row's own locked_at was written by an
        # earlier holder and left in place by a worker that does not know the
        # column; it says nothing about the current lease, so the row is
        # judged on locked_at like one with no expiry at all.
        stuck = OxTask.objects.using(self._db_alias).filter(
            self._abandoned_lease_q(cutoff),
            status=OxTask.Status.RUNNING,
        )
        return self._requeue_abandoned(stuck) + self._abandon_exhausted(stuck, cutoff)

    @staticmethod
    def _abandoned_lease_q(cutoff: Any) -> Q:
        """
        The lease looks abandoned: its stored expiry has passed, or it has no
        usable expiry and its lock is older than the cutoff.
        """
        # Shaped so the planner can seek ox_reaper_expiry_idx on the expiry
        # range: the expiry has passed, and either it belongs to this lease
        # (not older than the lock) or the lock itself is past the cutoff.
        return Q(lease_expires_at__lt=_lease_now()) & (
            Q(lease_expires_at__gte=F("locked_at")) | Q(locked_at__lt=cutoff)
        ) | Q(lease_expires_at__isnull=True, locked_at__lt=cutoff)

    def _requeue_abandoned(self, stuck: QuerySet[OxTask]) -> int:
        """
        Put abandoned rows that still have attempts back on the queue.

        One UPDATE per pass, whatever the number of rows, and it carries the
        full lease predicate rather than trusting the read that chose them: a
        lease renewed in between no longer matches, so the row stays with the
        worker that renewed it.

        The cost is the reason. Every worker reaps on its own interval, so a
        fleet that has just lost half its members runs this on every survivor
        at once, against a database still recovering. A statement per row,
        times the workers, is a second outage on top of the first.

        Two bounds, and both of them matter:

        - The pass takes at most `reap_batch` rows, so memory and log volume
          are bounded whatever the size of the stuck set. The remainder goes
          on the next pass.
        - The UPDATE is restricted to the ids that were read. That is what
          makes the record exact. `cutoff` is a database expression evaluated
          per statement, so without the restriction the UPDATE's cutoff is
          later than the SELECT's and rows can *enter* the set as well as
          leave it. One entering and one leaving keeps the counts equal, and
          the pass then names a task it did not reclaim, with its live holder
          in `held_by`, in the one record an operator reads to explain a task
          that ran twice.

        Pinned to those ids the set can only shrink, so equal counts really do
        mean the manifest describes the write. When it shrank, the pass
        reports the count and names nobody.
        """
        requeue = stuck.filter(attempts__lt=F("max_attempts"))
        manifest = list(
            requeue.order_by("id").values_list(
                "id", "task_path", "queue_name", "attempts", "locked_by"
            )[: self.reap_batch]
        )
        if not manifest:
            return 0
        requeued = requeue.filter(pk__in=[row[0] for row in manifest]).update(
            status=OxTask.Status.READY,
            locked_by=None,
            locked_at=None,
            lease_expires_at=None,
            lease_epoch=F("lease_epoch") + 1,
        )
        if not requeued:
            return 0
        if requeued == len(manifest):
            for task_id, task_path, queue_name, attempts, held_by in manifest:
                logger.warning(
                    "Reclaimed stuck task id=%s path=%s (attempt %d) -> %s",
                    task_id,
                    task_path,
                    attempts,
                    OxTask.Status.READY,
                    extra={
                        "event": "task_reclaimed",
                        "task_id": str(task_id),
                        "task_path": task_path,
                        "queue": queue_name,
                        "attempt": attempts,
                        "worker_id": self.worker_id,
                        # The reaper's own id answers "who noticed". The
                        # question an operator is actually asking of this
                        # record is "who stopped", and only the row knows.
                        "held_by": held_by,
                        "status": str(OxTask.Status.READY),
                    },
                )
        else:
            logger.warning(
                "Reclaimed %d stuck task(s) -> %s; leases were renewed during "
                "the pass, so this record names none of them",
                requeued,
                OxTask.Status.READY,
                extra={
                    "event": "task_reclaimed",
                    "worker_id": self.worker_id,
                    "status": str(OxTask.Status.READY),
                    "count": requeued,
                },
            )
        return requeued

    def _abandon_exhausted(
        self, stuck: QuerySet[OxTask], cutoff: datetime | CombinedExpression
    ) -> int:
        """
        Mark abandoned rows whose attempts are spent LOST.

        This branch writes something specific to each row, the holder that
        went quiet appended to that row's own error list, so it cannot
        collapse into a single statement the way the requeue does. It is
        bounded instead: `reap_batch` rows per pass, the rest on the next
        one. Exhausting every attempt is the exception, and a bounded walk
        keeps a reaper's cost independent of how many workers died at once.

        Reading first means the write has to re-ask what the read assumed.
        Two predicates, two races: the epoch catches a handover, and the
        expiry catches a renewal, which the epoch cannot see because
        renewing writes locked_at and lease_expires_at and nothing else.
        """
        lost = 0
        candidates = (
            stuck.filter(attempts__gte=F("max_attempts"))
            .only(
                "id",
                "task_path",
                "queue_name",
                "attempts",
                "max_attempts",
                "locked_by",
                "errors",
                "lease_epoch",
            )
            .order_by("id")[: self.reap_batch]
        )
        for db_task in candidates:
            changed = (
                OxTask.objects.using(self._db_alias)
                .filter(
                    self._abandoned_lease_q(cutoff),
                    pk=db_task.pk,
                    status=OxTask.Status.RUNNING,
                    lease_epoch=db_task.lease_epoch,
                )
                .update(
                    status=OxTask.Status.LOST,
                    locked_by=None,
                    locked_at=None,
                    lease_expires_at=None,
                    # Process time, not the lease clock; _lease_now says why.
                    finished_at=timezone.now(),
                    errors=[
                        *db_task.errors,
                        {
                            "exception_class_path": (
                                f"{TaskAbandoned.__module__}."
                                f"{TaskAbandoned.__qualname__}"
                            ),
                            "traceback": (
                                f"Worker {db_task.locked_by!r} stopped renewing "
                                f"its lease on this task; the lease expired "
                                f"with no attempts remaining. What the "
                                f"attempt did was never "
                                f"observed: it may have succeeded, it may have "
                                f"failed, it may not have got that far. This "
                                f"record is the lost lease, not a cause."
                            ),
                        },
                    ],
                )
            )
            if changed:
                lost += 1
                logger.warning(
                    "Reclaimed stuck task id=%s path=%s (attempt %d/%d) -> %s",
                    db_task.id,
                    db_task.task_path,
                    db_task.attempts,
                    db_task.max_attempts,
                    OxTask.Status.LOST,
                    extra=self._log_extra(
                        "task_reclaimed",
                        db_task,
                        status=str(OxTask.Status.LOST),
                        held_by=db_task.locked_by,
                    ),
                )
        return lost

    # -- scheduling --------------------------------------------------------

    def _latest_ticks(
        self, schedules: list[Schedule], since: datetime
    ) -> dict[str, TickRead]:
        """
        Latest recorded tick per dispatch key, for the pass's schedules,
        counting only ticks at or after `since`: for each key the tick, no
        tick, or a tick that holds a value that does not read.

        The bound is what keeps this cheap. Asked for the newest tick per
        schedule over all of history, no database can seek to it: PostgreSQL
        reads the whole tick table and hash-aggregates it, MySQL scans the
        unique index end to end. That is a cost proportional to everything
        ever dispatched, paid on every pass by every worker, and `ox_prune`
        is the only thing holding it down.

        `since` is the oldest tick any of the pass's schedules is currently
        asking about, so the answer this method exists to give is complete
        within it, and (schedule_name, scheduled_for) turns into a range the
        index can seek. A schedule whose newest tick predates the bound is
        absent from the result, which reads as "nothing recorded for the
        tick in question", which is exactly what the caller does with it, and
        the caller distinguishes that from a schedule with no ticks at all by
        asking.

        One grouped statement for as many keys as the connection takes
        parameters for, one per key plus the bound: SQLite before 3.32.0
        refuses a statement carrying more than 999, and Django splits an IN
        list only where the backend declares a maximum, which is Oracle. A
        backend that declares no limit reads them in one.

        The newest tick comes back as its text and is decoded per key, so a
        value Django's converter would raise on in the middle of the
        result, a year past 9999 or a date that does not exist, is that
        key's answer rather than the end of the read for every key: the
        caller skips that schedule and dispatches the rest.
        _stored_read.latest_ticks says how a statement that fails as a
        whole is narrowed down to its key.
        """
        reads = latest_ticks(
            [schedule.key for schedule in schedules], since, using=self._db_alias
        )
        return {key: read for key, read in reads.items() if not read.absent}

    def _anchor_boundary(self, key: str, own_pk: int, now: datetime) -> datetime | None:
        """
        The earliest tick recorded for `key` other than this pass's own row,
        or None when there is none, which makes this pass the first sighting.

        An earliest tick that holds a value that does not read raises
        _TickUnreadable, both times it is read. It is history whose meaning
        is lost, not an absence of history: read as none, this pass would
        anchor the schedule again over a tick it already has.

        Called inside the dispatch transaction, after this pass's tick row
        is in. That row is excluded because it is visible in here, and
        counting it would make every schedule look like it already had
        history.

        A plain read cannot answer "none". Two workers whose first passes
        fall either side of a minute boundary, or whose clocks differ by
        one, hold different candidate ticks: their INSERTs take different
        keys, so the constraint serialises neither, and neither's read sees
        the other's uncommitted row. Both anchor, and the later instant is
        claimed with no task and never fires. The constraint does serialise
        workers that write the same key, so a pass that reads no history
        writes one: a latch row at a fixed instant per schedule, inserted
        and deleted again inside this transaction. The second worker's
        latch INSERT waits for the first's transaction to end, as a unique
        index does with an uncommitted duplicate. Once that commits, its
        latch is gone, this INSERT goes through, and the read repeated
        after it finds the anchor. The repeat is a locking read where the
        database has one, so it is a current read rather than this
        transaction's snapshot, and it skips locked rows where it can: a
        row another worker has inserted and not committed is locked by
        that worker, who may be waiting on this latch, and a locking read
        that waited on it would deadlock. Skipping it is right in any
        case, since an uncommitted row is not history. Every committed
        row is unlocked, because the only thing that locks tick rows is
        this read, and the latch admits one of it at a time.

        Deleted rather than released with a savepoint. What the other
        worker waits on is the transaction that owns the tuple; rolling a
        savepoint back ends that wait before the anchor is committed, and
        a delete does not.

        The latch never commits, so nothing ever reads it: not the bounded
        tick read, not ox_prune, not the admin. SQLite has one writer, so
        the tick INSERT already serialises first sightings there, and the
        latch is two statements that change nothing.

        Each read is one statement in this transaction, with no savepoint
        around it: the tick comes back as text and is decoded here, so a
        value that does not read fails no statement. A read the database
        itself refuses is raised as it is, and takes this schedule's
        transaction with it like any other statement of its dispatch.
        """
        earliest = earliest_tick(key, using=self._db_alias, exclude=(own_pk,))
        if earliest.unreadable:
            raise _TickUnreadable(earliest)
        if not earliest.absent:
            return earliest.at
        latch = OxScheduleTick.objects.using(self._db_alias).create(
            schedule_name=key,
            scheduled_for=_latch_instant(),
            task_id=None,
            created_at=now,
        )
        earliest = earliest_tick(
            key, using=self._db_alias, exclude=(own_pk, latch.pk), lock=True
        )
        if earliest.unreadable:
            # The rollback this raises into takes the latch with it. No
            # anchor is written, so a worker that waited on the latch reads
            # the same tick and skips the schedule too.
            raise _TickUnreadable(earliest)
        OxScheduleTick.objects.using(self._db_alias).filter(pk=latch.pk).delete()
        return earliest.at

    def _session(self) -> tuple[Any, Any] | None:
        """
        The database session this worker's connection is on right now, as
        something to compare later, or None when there is no connection.

        Read from the driver's own state, with no round trip: the driver's
        connection object, and the server's id for the session where there
        is one (PostgreSQL's backend pid, MySQL's connection id). The object
        alone is not enough. PyMySQL reconnects in place, keeping the
        object and changing the session under it, whenever a ping is made
        with reconnect on, which Django's `is_usable()` does.
        """
        connection = connections[self._db_alias]
        raw = connection.connection
        if raw is None:
            return None
        server_id: Any = None
        try:
            if connection.vendor == "postgresql":
                info = getattr(raw, "info", None)
                server_id = (
                    info.backend_pid if info is not None else raw.get_backend_pid()
                )
            elif connection.vendor == "mysql":
                server_id = raw.thread_id()
        except Exception:
            # A driver that cannot say which session it is on is not on
            # the one it was: an object equal to nothing else.
            server_id = object()
        return (raw, server_id)

    def _unusable_after_failure(self, before: tuple[Any, Any] | None) -> str | None:
        """
        Why the dispatch pass cannot go on after one schedule's block
        failed, or None when it can. `before` is `_session()` from just
        before the block.

        Asked after the block's rollback, of the connection that ran it and
        on the alias it ran on. Three things end the pass.

        A session that is not the one the block ran on. When an outermost
        rollback fails, Django closes the connection, and the same exit
        then turns autocommit back on, which opens a new one. By the time
        anyone looks there is a connection and it works, and it is not the
        one that failed: judged by whether it answers, a server that had
        dropped the session reads as a schedule the database refused.

        An enclosing transaction marked for rollback: inside a transaction
        the caller owns, a savepoint whose rollback failed leaves nothing
        more that can run this pass.

        A session that does not answer a trivial query once the rollback is
        through. The query goes out on the connection as it stands, never
        through Django's `is_usable()`, which on PyMySQL pings with
        reconnect on.
        """
        connection = connections[self._db_alias]
        after = self._session()
        if (
            after is None
            or before is None
            or after[0] is not before[0]
            or after[1] != before[1]
        ):
            return (
                "the connection a schedule's dispatch ran on was lost; its "
                "rollback did not go through"
            )
        if connection.needs_rollback:
            return (
                "the rollback to a schedule's savepoint did not go through, "
                "and the enclosing transaction can only be rolled back"
            )
        try:
            with connection.cursor() as cursor:
                cursor.execute(f"SELECT 1{connection.features.bare_select_suffix}")
                cursor.fetchone()
        except Error as exc:
            return f"the connection did not answer after a schedule's failure: {exc}"
        return None

    def _log_tick_dropped(
        self, schedule: Schedule, scheduled_for: datetime, now: datetime
    ) -> None:
        """
        Record a tick the starting deadline dropped.

        A dropped tick is a decision, not an absence, so it is logged with
        its lateness and can be alerted on. Once per tick per worker: the
        same tick stays droppable until the next one comes due, and an
        alertable event that repeats once a second is an alert nobody can
        act on.
        """
        if self._dropped_reported.get(schedule.key) == scheduled_for:
            return
        self._dropped_reported[schedule.key] = scheduled_for
        late = (now - scheduled_for).total_seconds()
        logger.warning(
            "Dropped schedule %s tick %s: %.0fs late, past its starting deadline",
            schedule.name,
            scheduled_for.isoformat(),
            late,
            extra={
                "event": "schedule_tick_dropped",
                "schedule": schedule.name,
                "scheduled_for": scheduled_for.isoformat(),
                "late_seconds": late,
                "worker_id": self.worker_id,
            },
        )

    def _still_due(
        self,
        current: Schedule,
        scheduled_for: datetime,
        local_now: datetime,
        now: datetime,
    ) -> bool:
        """
        Does this schedule, as it stands now, still want this exact tick?

        Recomputed rather than re-checked column by column. A retimed
        schedule answers a different instant, a moved boundary excludes it,
        a tightened deadline drops it, and a schedule whose timing was
        changed by a route that touches no model code is caught the same
        way as one changed through the admin, because the answer comes from
        the columns rather than from anything a write path remembered to
        update.

        `local_now` is the snapshot the tick was derived from, so the tick
        recomputed here is the one the caller holds. `now` is the clock as
        it stands when the question is asked, which under the row's lock is
        later than the snapshot by however long the lock took; the deadline
        is judged against that.
        """
        tick = current.trigger.previous(local_now)
        if tick is None:
            return False
        due = timezone.make_aware(tick) if settings.USE_TZ else tick
        if due != scheduled_for:
            return False
        if current.start_time is not None and scheduled_for < current.start_time:
            return False
        if current.end_time is not None and scheduled_for > current.end_time:
            return False
        return not (
            current.starting_deadline is not None
            and now - scheduled_for > current.starting_deadline
        )

    def dispatch_schedules(self) -> int:
        """
        Enqueue one task for each schedule whose latest tick has passed and
        was not yet dispatched. Returns the number of tasks enqueued.

        Safe to run from every worker: the unique constraint on
        (schedule_name, scheduled_for) lets exactly one INSERT per tick
        commit, and a loser's transaction rolls back tick row and task row
        together. If workers were down across one or more ticks, only the
        latest missed tick fires. A schedule with no rows yet is anchored
        at its current tick without firing, so it first fires at the next
        tick after deployment rather than for a time before it existed.

        One schedule's failure is that schedule's, whatever raised it. Each
        schedule is dispatched in a transaction of its own, and everything
        that concerns that schedule alone runs inside the boundary around
        it: the read asking whether a future-dated tick already covers it,
        its row lock, the tick INSERT, the enqueue and the tick update.
        When any of those raises, the transaction rolls back, the tick stays
        unclaimed, and the pass goes on to the next schedule, provided the
        rollback went through and the same connection still answers a
        trivial query. A database that refuses one schedule's arguments,
        which PostgreSQL does with a DataError, MySQL with an
        OperationalError and SQLite with an IntegrityError for the same
        non-finite float, is one `schedule_dispatch_error` on every engine,
        and the schedules after it still fire.

        The exception's class cannot make that call. A class names what the
        driver saw, not whose failure it was: the same OperationalError is a
        refused argument on MySQL and a dropped connection anywhere. What a
        refusal leaves behind is a connection that still works, and what an
        outage leaves is one that does not, so that is what is asked. A
        check that passes says the connection is usable, not that the
        failure was the schedule's for good. The schedule is tried again on
        the next pass under the usual rules and fires once whatever refused
        it stops refusing.

        The pass fails, and this raises, when the failure is not one
        schedule's: a shared read before the loop (the source's own reads,
        the bounded tick read) that the database failed, a rollback that
        did not go through, or a connection that does not answer after one.
        Nothing is given up on the strength of how many schedules failed
        before: a run of refused schedules followed by a healthy one leaves
        the healthy one to fire.

        A tick in the log that holds a value that does not read is not a
        failed read. It belongs to the one schedule whose key it carries,
        and that schedule is skipped, `schedule_tick_unreadable`, until the
        value is repaired or the tick removed: neither the newest tick nor
        the anchor is guessed at, since a guess either fires a tick that
        has already run or anchors the schedule over history it has.
        """
        schedules = self._schedule_source.schedules()
        # Forget schedules that no longer exist, so the failure report
        # holds state for at most the schedules that do. That is wider than
        # the ones answered this pass: a stored row that is paused is left
        # out of them, and forgetting it at the pause would report the same
        # refusal as a new first failure, traceback and all, if it resumes
        # unrepaired, and no recovery if it was repaired while paused. The
        # stored source says which rows exist from the reads it already
        # makes; any other source is taken at its answer.
        keys = {schedule.key for schedule in schedules}
        stored_keys = getattr(self._schedule_source, "_stored_keys", None)
        if stored_keys is not None:
            keys |= stored_keys()
        self._dispatch_report.retain(keys)
        if not schedules:
            return 0
        now = timezone.now()
        # Cron fields describe wall-clock time in the project's timezone.
        local_now = (
            timezone.localtime(now).replace(tzinfo=None) if settings.USE_TZ else now
        )
        # Every schedule's due tick first, so the tick log is read once and
        # only as far back as the oldest of them.
        due: list[tuple[Schedule, datetime]] = []
        for schedule in schedules:
            # Each schedule's tick, and the comparisons below with its
            # bounds, are that schedule's own: arithmetic its timing cannot
            # do, or a bound its clock cannot be compared with, is its
            # failure and not the pass's. Raised from here they ended the
            # pass, and the worker, for every schedule. Nothing in this
            # part reads the database, so a database error is not one.
            try:
                tick = schedule.trigger.previous(local_now)
                if tick is None:
                    # A one-shot trigger whose instant has not arrived.
                    # Nothing is due and nothing is recorded, so it stays a
                    # candidate.
                    continue
                scheduled_for = timezone.make_aware(tick) if settings.USE_TZ else tick
                ahead = scheduled_for > now
            except DatabaseError:
                raise
            except Exception as exc:
                self._dispatch_report.schedule_failed(schedule, exc)
                continue
            if ahead:
                # A tick is the latest instant at or before now, so one in
                # the future is not due and must not be enqueued. It can
                # arise where a local time does not exist: on the day a
                # zone springs forward, a wall clock of 02:30 in a
                # one-hour-past-the-hour sequence is a time that never
                # happens, and attaching the zone to it resolves to 03:30,
                # which has not arrived. Enqueueing there would run the
                # task early and stamp it with an instant that suppresses
                # the real 03:30 tick when it comes.
                continue
            due.append((schedule, scheduled_for))
        if not due:
            return 0
        since = min(scheduled_for for _, scheduled_for in due)
        latest = self._latest_ticks(schedules, since)
        dispatched = 0
        for schedule, scheduled_for in due:
            # Absent from the read: nothing recorded within the bound.
            read = latest.get(schedule.key, TickRead(schedule.key))
            # The comparisons with the schedule's bounds and its newest
            # tick are its own, like those above: raised from here, they
            # would end the pass for every schedule after this one.
            try:
                if (
                    schedule.start_time is not None
                    and scheduled_for < schedule.start_time
                ):
                    # Before the schedule existed, or before it was retimed.
                    continue
                if schedule.end_time is not None and scheduled_for > schedule.end_time:
                    continue
                if read.unreadable:
                    # Its newest tick is there and does not read. Taken as
                    # no tick, the schedule would fire one already run, or
                    # anchor again; it is skipped instead, and the rest of
                    # the pass goes on.
                    self._dispatch_report.tick_unreadable(
                        schedule,
                        read,
                        "latest",
                        functools.partial(
                            newest_tick_pk,
                            schedule.key,
                            since,
                            using=self._db_alias,
                        ),
                    )
                    continue
                last = read.at
                if last is not None or not schedule.anchors:
                    # Nothing more of its history is read this pass.
                    self._dispatch_report.tick_readable(schedule)
                if last is not None and scheduled_for <= last and last <= now:
                    continue
            except DatabaseError:
                raise
            except Exception as exc:
                self._dispatch_report.schedule_failed(schedule, exc)
                continue
            result = None
            # Set once this pass's tick row is in. An IntegrityError arriving
            # with it clear is the INSERT losing the constraint; with it set,
            # a later statement's.
            claimed = False
            # Set by the first transaction.on_commit callback of the block,
            # registered before anything a task_enqueued receiver can add.
            # Django runs the callbacks in order once the commit is through,
            # and does not guard them, so an exception arriving with this
            # set was raised by a receiver's callback after the transaction
            # committed, whatever its class. One arriving with it clear came
            # before the commit or from the commit itself, and the handlers
            # below read its class. A flag set at the end of the body could
            # not tell those apart: a commit that fails has run the whole
            # body too.
            committed = False

            def mark_committed() -> None:
                nonlocal committed
                committed = True

            # Set once the block has exited without an exception: the tick
            # is committed, or, inside a transaction the caller owns, its
            # savepoint is released. Either way this schedule dispatched.
            settled = False
            # The session this schedule's block runs on, to tell afterwards
            # whether a failure left it standing. Opened first if nothing
            # has yet, so a connection the block itself opens is not taken
            # for a replacement.
            connections[self._db_alias].ensure_connection()
            session = self._session()
            try:
                try:
                    # The newest tick in the log is in the future, which a
                    # clock-skewed worker's write can leave behind. That must
                    # not suppress ticks which are due now, so the comparison
                    # against the newest one cannot decide this. Ask about
                    # this instant instead: if it has already been recorded,
                    # it has run.
                    #
                    # One extra query, and only while a future tick is the
                    # newest one. In ordinary operation the comparison before
                    # this block answers. Inside the boundary, since it is a
                    # read about this schedule alone.
                    if (
                        last is not None
                        and scheduled_for <= last
                        and OxScheduleTick.objects.using(self._db_alias)
                        .filter(schedule_name=schedule.key, scheduled_for=scheduled_for)
                        .exists()
                    ):
                        continue
                    # After the suppression, not before. A tick that already
                    # fired is not a tick that was dropped, and checking the
                    # deadline first would report one as dropped on every
                    # pass until its next tick came due, which for a daily
                    # schedule is a warning a second for a day.
                    if schedule.starting_deadline is not None and (
                        now - scheduled_for > schedule.starting_deadline
                    ):
                        self._log_tick_dropped(schedule, scheduled_for, now)
                        continue
                    with transaction.atomic(using=self._db_alias):
                        transaction.on_commit(mark_committed, using=self._db_alias)
                        # The definition as it stands now, under its own lock.
                        # Everything above this line was a filter over a snapshot
                        # that may be minutes old; everything below decides from
                        # the row itself.
                        #
                        # The lock is taken before the enqueue rather than after.
                        # The enqueue itself is an INSERT that takes no lock on
                        # this row, so for it there is no order to invert, and
                        # deciding first means a refused tick commits nothing:
                        # on PostgreSQL and MySQL it writes nothing at all, and
                        # on SQLite the lock is itself a no-op UPDATE that the
                        # rollback takes back. A task_enqueued receiver is
                        # another matter:
                        # it runs inside this transaction, under this lock, and
                        # can take locks of its own. The documented rule for
                        # receivers is that they take none a transaction that
                        # writes schedules may hold, because that pair deadlocks.
                        current = (
                            schedule.refresh()
                            if schedule.refresh is not None
                            else schedule
                        )
                        # The clock again, now that the lock is held. Waiting
                        # for it takes as long as whoever holds it: another
                        # dispatcher's enqueue and its receivers, an admin save,
                        # up to the lock-wait timeout on MySQL. The starting
                        # deadline is a promise about how late a run may begin,
                        # and a clock read before the wait cannot keep it. The
                        # tick itself is still the snapshot's: which instant is
                        # due comes from the timing, not from when the lock was
                        # granted.
                        admitted_at = timezone.now()
                        if current is None or not self._still_due(
                            current, scheduled_for, local_now, admitted_at
                        ):
                            raise _NotAdmitted
                        # The tick row goes in first, before anything is
                        # enqueued. Every worker derives the same tick times, so
                        # on every tick all of them reach this line and exactly
                        # one INSERT survives the unique constraint. Claiming the
                        # instant before doing the work means the losers do no
                        # work: they raise here and enqueue nothing.
                        #
                        # enqueue() saves and fires task_enqueued before any outer
                        # rollback could unwind it, which is why the constraint
                        # has to decide before the enqueue and not after.
                        #
                        # Through the alias this transaction was opened on. The
                        # INSERT and the enqueue have to commit or roll back
                        # together: that is what makes the constraint the
                        # coordination mechanism. Left to its own routing this
                        # row could land outside the transaction, and a tick
                        # recorded without its task is a tick nothing will run
                        # again. django_ox.E008 checks that the two models
                        # resolve to one database.
                        tick_row = OxScheduleTick.objects.using(self._db_alias).create(
                            schedule_name=current.key,
                            scheduled_for=scheduled_for,
                            task_id=None,
                            created_at=now,
                        )
                        claimed = True
                        # A schedule that anchors records its first sighting
                        # without firing, because first observation is the only
                        # boundary it has. One carrying its own start_time was
                        # given a boundary when it was created, so its first due
                        # tick fires even if no worker saw the schedule appear.
                        #
                        # Whether this is the first sighting is decided here,
                        # from the log, rather than from the snapshot taken
                        # before the loop. Another worker can commit this
                        # schedule's anchor in between, and then this pass is
                        # not the first sighting at all: anchoring again writes
                        # a second no-task row, this time over a tick that had a
                        # boundary and should have fired. The constraint then
                        # holds that instant for good, and the run it was for
                        # never happens. _anchor_boundary says how two workers
                        # holding different ticks are kept from both anchoring.
                        #
                        # Asked only while the bounded read found nothing for
                        # this schedule. One whose newest tick is at or after
                        # the bound has `last` set and skips it; one whose
                        # newest tick predates the bound pays the one indexed
                        # read on every dispatch, and a schedule alone in its
                        # pass, whose bound is its own due tick, is always in
                        # that position. It is not "only until it has a tick".
                        first_sighting = False
                        if last is None and current.anchors:
                            anchor = self._anchor_boundary(
                                current.key, tick_row.pk, now
                            )
                            self._dispatch_report.tick_readable(schedule)
                            if anchor is None:
                                first_sighting = True
                            elif scheduled_for < anchor:
                                # A tick from before the schedule's anchor: this
                                # worker's clock, or its pass, is behind the one
                                # that saw the schedule first. The anchor is the
                                # boundary, and nothing before it fires.
                                raise _NotAdmitted
                        if not first_sighting:
                            result = current.task.enqueue(
                                *current.args, **current.kwargs
                            )
                            tick_row.task_id = result.id
                            tick_row.save(using=self._db_alias, update_fields=["task"])
                    settled = True
                except Exception:
                    if not committed:
                        raise
                    # The transaction is committed and a
                    # transaction.on_commit callback, registered by a
                    # task_enqueued receiver, raised. Read by its class it
                    # would count as a lost race, contention, or a database
                    # fault that ends the pass, and a task that exists would
                    # go uncounted. The task exists and the tick is
                    # recorded, so the dispatch stands and the callback's
                    # failure is its own event.
                    logger.warning(
                        "Schedule %s dispatched, then a post-commit callback failed",
                        schedule.name,
                        exc_info=True,
                        extra={
                            "event": "schedule_dispatch_callback_failed",
                            "schedule": schedule.name,
                            "task_id": str(result.id) if result is not None else None,
                            "worker_id": self.worker_id,
                        },
                    )
            except _NotAdmitted:
                # The schedule changed between the read and now (disabled,
                # retimed, or gone), or the tick predates its anchor. The
                # rollback took the tick row with it, and the tick stays
                # unclaimed so a worker with a current view can still act
                # on it.
                continue
            except _TickUnreadable as exc:
                # The earliest tick, which says whether this is a first
                # sighting, does not read. The rollback took this pass's
                # tick row and any latch with it, and nothing was enqueued.
                # Reported once as what it is, not as a dispatch error too.
                self._dispatch_report.tick_unreadable(schedule, exc.read, "anchor")
                continue
            except Exception as exc:
                if (
                    not claimed
                    and isinstance(exc, IntegrityError)
                    and _lost_the_race(exc)
                ):
                    # Another worker claimed this tick first: its INSERT won
                    # the unique constraint and ours rolled back before it
                    # enqueued anything. Silent, and the ordinary case on
                    # every tick with more than one worker, so it costs no
                    # check of the connection either: a duplicate key is the
                    # database answering. Only this: before the tick row is
                    # in, and only a duplicate key. Once the row is in, the
                    # failure is a later statement's, the enqueue's or the
                    # latch's, and reading it as a lost race would retry it
                    # silently for as long as it kept failing. Asking the log
                    # whether the tick row exists cannot tell them apart
                    # either: a winner committing between the rollback and
                    # that read made a real failure look like a lost race.
                    continue
                # Whether the pass can go on is the connection's to say, not
                # the exception's; dispatch_schedules says why.
                broken = self._unusable_after_failure(session)
                if broken is not None:
                    if isinstance(exc, DatabaseError):
                        raise
                    raise DatabaseError(broken) from exc
                if isinstance(exc, OperationalError) and lock_contention(exc):
                    # The database gave up waiting for a lock: another
                    # worker held this tick's unique row, or the schedule's
                    # row, for longer than the engine's patience. That is a
                    # lost race with a slow winner, not a broken schedule,
                    # so it is one warning without a traceback, and the tick
                    # fires on a later pass if it is still unclaimed. The
                    # stored source treats a timeout on its own row lock the
                    # same way.
                    logger.warning(
                        "Could not claim schedule %s this pass, the database "
                        "gave up waiting for a lock: %s",
                        schedule.name,
                        exc,
                        extra={
                            "event": "schedule_lock_unavailable",
                            "schedule": schedule.name,
                            "worker_id": self.worker_id,
                        },
                    )
                    continue
                # This schedule's own failure, database or not: arguments the
                # database refused, a task that will not enqueue, a
                # task_enqueued receiver whose SQL aborted the transaction, a
                # row that raised. A schedule read from a row is input from a
                # person, and the guarantee that one bad schedule cannot stop
                # the others has to hold for the exception nobody predicted
                # as much as for the ones that were. Tried again next pass;
                # reported in full once and then in summary.
                self._dispatch_report.schedule_failed(schedule, exc)
                continue
            if result is not None:
                dispatched += 1
                logger.info(
                    "Dispatched schedule %s tick %s (task id=%s)",
                    schedule.name,
                    scheduled_for.isoformat(),
                    result.id,
                    extra={
                        "event": "schedule_dispatched",
                        "schedule": schedule.name,
                        "task_id": str(result.id),
                        "worker_id": self.worker_id,
                    },
                )
            # A committed tick, whether it enqueued or anchored, ends a run
            # of failures for this schedule on this worker.
            if settled or committed:
                self._dispatch_report.schedule_dispatched(schedule)
        return dispatched

    # -- lifecycle ---------------------------------------------------------

    def _warn_if_the_connection_pool_is_short(self) -> None:
        """
        Say so at startup when Django's PostgreSQL connection pool for this
        worker's database cannot give every task thread and the poll loop a
        connection at the same time.

        Each task thread holds a connection for the whole of its attempt and
        the poll loop holds one for the life of the process; the renewal and
        watchdog threads connect outside the pool and are not counted. Below
        that, task queries and outcome writes wait for a connection, time
        out and are retried. A warning rather than a refusal, because such
        configurations ran before and still run. It counts this alias alone,
        not other aliases, connections tasks open themselves or the server's
        own limit.
        """
        pool = _pool_options(self._db_alias)
        if pool is None or connections[self._db_alias].vendor != "postgresql":
            return
        # psycopg_pool reads a missing max_size as min_size, and min_size
        # defaults to 4.
        max_size = pool.get("max_size")
        if max_size is None:
            max_size = pool.get("min_size", 4)
        if not isinstance(max_size, int) or isinstance(max_size, bool) or max_size < 1:
            # Only a whole number of connections is compared. psycopg_pool
            # itself refuses None, a string or a size below 1 when Django
            # opens the pool, and this warning must never be what stops the
            # worker.
            return
        needed = self.concurrency + 1
        if max_size >= needed:
            return
        # Two whatever the options say. The watchdog opens its connection for
        # any attempt that has a timeout, and a task can declare its own, so
        # a worker whose options configure none can still start one; nothing
        # at startup can say that no task it claims will. Counting it always
        # is the budget that is never short. It is a worst case, not a count
        # of what the worker will open, and the text says so: a worker whose
        # tasks never have a timeout uses only the renewal connection.
        unpooled = 2
        outside = (
            "Lease renewal normally uses a private connection outside the "
            "pool. The timeout watchdog uses a second one whenever an attempt "
            "has a timeout, and a task can declare its own, so this assumes "
            "the worst case and counts both; if no task this worker runs has "
            "a timeout, only the first is used. Budget 2 additional connections"
        )
        logger.warning(
            "Worker %s: Django's PostgreSQL connection pool for database %r "
            "has a connection limit of %d. Allow at least %d pooled connections "
            "at concurrency %d: one per task thread and one for the poll loop. "
            "Task queries and outcome writes can time out waiting for a connection. "
            "Tasks can be retried and repeat side effects. "
            "Set max_size in OPTIONS['pool'] to at least %d for task-thread "
            "and poll-loop capacity. This does not reserve fallback capacity "
            "or prove that the server has enough slots. Budget all processes, "
            "aliases, private connections and other clients. Account for reserved "
            "slots and role limits. Pool fallback adds resilience, not capacity. "
            "%s per worker process in normal operation, plus 1 during a stop-time "
            "recovery look.",
            self.worker_id,
            self._db_alias,
            max_size,
            needed,
            self.concurrency,
            needed,
            outside,
            extra={
                "event": "connection_pool_too_small",
                "worker_id": self.worker_id,
                "database": self._db_alias,
                "concurrency": self.concurrency,
                "max_size": max_size,
                "recommended_max_size": needed,
                "unpooled_connections": unpooled,
            },
        )

    def _hint_if_every_task_reconnects(self) -> None:
        """
        Say so at startup when every task attempt opens a new connection.

        That is CONN_MAX_AGE of 0 with no Django pool on PostgreSQL or MySQL.
        PostgreSQL gets a warning: a benchmark on a local server measured
        about 5 ms per new connection, and enough of them exhaust a host's
        ephemeral ports. MySQL stays at INFO, because no such cost has been
        measured there. SQLite opens a file and gets nothing. Both lines
        are the event worker_connection_hint, once per Worker.run(), so once
        per worker process, never per task or thread.
        Settings are read and no connection is opened.
        """
        conn = connections[self._db_alias]
        if conn.vendor not in ("postgresql", "mysql"):
            return
        if conn.settings_dict.get("CONN_MAX_AGE", 0) != 0:
            return
        if conn.vendor == "postgresql" and _pool_options(self._db_alias) is not None:
            return
        extra = {
            "event": "worker_connection_hint",
            "worker_id": self.worker_id,
            "database": self._db_alias,
            "vendor": conn.vendor,
        }
        if conn.vendor == "postgresql":
            logger.warning(
                "Worker %s: database %r opens a new connection for every task "
                "because CONN_MAX_AGE is 0 and OPTIONS['pool'] is not set. "
                "Set CONN_MAX_AGE = 600, or set OPTIONS['pool'] and leave "
                "CONN_MAX_AGE at 0. See 'Retaining worker connections' in "
                "the production guide.",
                self.worker_id,
                self._db_alias,
                extra=extra,
            )
            return
        logger.info(
            "Worker %s: database %r opens a new execution connection per "
            "attempt with CONN_MAX_AGE = 0 on PostgreSQL or MySQL. "
            "To retain connections, set CONN_MAX_AGE above 0 and "
            "CONN_HEALTH_CHECKS = True in worker settings. "
            "Tasks must restore session state they change; a server-ended "
            "idle session can cost a querying task an extra attempt. "
            "PostgreSQL's Django pool is another option and requires "
            "CONN_MAX_AGE = 0.",
            self.worker_id,
            self._db_alias,
            extra=extra,
        )

    def _warn_if_the_connection_pool_cannot_drain(self) -> None:
        """
        Say so at startup when Django's PostgreSQL connection pool for this
        worker's database has no drain(), which psycopg_pool has from 3.3.

        Such a pool is swept as 1.7.0 swept it, by testing each idle
        connection, _sweep_pool: the recovery after a restart is kept, and
        so is the wait on a connection that stays open and is never
        answered, which holds the loop and any stop with it. A warning
        rather than a refusal, as for a pool that is too small: such a
        worker ran before and runs as it did. Read from the installed
        psycopg_pool, never from the pool, so nothing is opened; where
        psycopg_pool is missing, Django says so itself when it first
        connects.
        """
        if (
            _pool_options(self._db_alias) is None
            or connections[self._db_alias].vendor != "postgresql"
        ):
            return
        try:
            from psycopg_pool import ConnectionPool
        except ImportError:
            return
        if hasattr(ConnectionPool, "drain"):
            return
        logger.warning(
            "Worker %s: " + POOL_CANNOT_DRAIN,
            self.worker_id,
            self._db_alias,
            _psycopg_pool_version(),
            extra={
                "event": "connection_pool_cannot_drain",
                "worker_id": self.worker_id,
                "database": self._db_alias,
            },
        )
        # Said, so the first sweep that finds the pool does not say it again.
        _cannot_drain.add(self._db_alias)

    def run_once(self) -> bool:
        """
        Claim and execute a single task inline. Returns True if one ran.

        Unless the caller's connection to the worker's database is inside an
        atomic block before the claim, renewal is attempted for the duration,
        as for a task on the worker's thread pool. A renewal thread is started
        for this call and stopped before it returns. A task that outlives
        LOCK_TIMEOUT keeps its lease only while renewal reaches the database
        on time. With Django's PostgreSQL pool, renewal needs a connection;
        1.4.0 opens one outside the pool with a bounded deadline and a short
        pooled fallback. Sizing LOCK_TIMEOUT alone does not prevent a reclaim.

        Inside a caller's atomic block on the worker's database, no renewal
        thread is started. The claim and outcome are written in the caller's
        transaction. That transaction protects the uncommitted claim from
        reclaim. Renewal from another connection adds no protection and can
        wait on the caller's lock on SQLite and MySQL. So no renewal names
        the row either: not one another call on this Worker started, and not
        run()'s, which would otherwise wait on that lock on MySQL and renew
        none of the rows it is there for. _renewable.

        A connection to the worker's database out of autocommit with no
        atomic block open, or inside an atomic block opened with autocommit
        off, is refused before anything is claimed: TransactionManagementError,
        the caller's transaction left as it was. Commit or roll back and turn
        autocommit back on; wrap the call in transaction.atomic() with
        autocommit on to share a transaction. _refuse_a_manual_transaction
        says why, and why no other database is checked. An atomic block on a
        different database does not disable renewal.
        """
        _refuse_a_manual_transaction(self._db_alias, "run_once()", claiming=True)
        in_callers_atomic_block = connections[self._db_alias].in_atomic_block
        db_task = self._claim_inline()
        if db_task is None:
            return False
        if in_callers_atomic_block:
            # execute() keeps its signature, and learns this from the entry
            # added here, which it takes in the step that puts the pair in
            # flight. The key is this call's own, so the finally drops this
            # call's entry, if execute() did not take it, and no other.
            call = object()
            try:
                self._add_claimed_in_callers_atomic_block(call, db_task)
                self.execute(db_task, inline=True)
            finally:
                self._drop_claimed_in_callers_atomic_block(call)
            return True
        stop = Event()
        renewer = Thread(
            target=self._renewal_loop,
            args=(stop,),
            name="ox-renew-inline",
            daemon=True,
        )
        renewer.start()
        try:
            self.execute(db_task, inline=True)
        finally:
            stop.set()
            renewer.join(timeout=self.renew_interval + 5)
        return True

    def request_stop(self) -> None:
        """Stop claiming new tasks; in-flight tasks drain before run() exits."""
        self._stop.set()

    def _beat(self) -> None:
        # Called from the loop, the claims of a pass and the drain only, on
        # the thread that runs them. A heartbeat written from any other
        # thread, the renewer's or one of its own, would stay fresh while
        # the loop it vouches for is wedged.
        if self._heartbeat is None:
            return
        # An orphan no longer speaks for its slot. Its drain can last as
        # long as its longest task, and a supervisor started in place of
        # the dead one expects the same slot file from a child of its own;
        # an orphan that kept writing it would pass the check for a slot the
        # new fleet may have lost. Asked here, not only at the head of the
        # loop, because the drain comes after the loop has noticed.
        if self.parent_pid is not None and os.getppid() != self.parent_pid:
            return
        self._heartbeat.touch()

    @property
    def stopping(self) -> bool:
        return self._stop.is_set()

    def _limit_reached(self) -> bool:
        return self.max_tasks is not None and self._claimed >= self.max_tasks

    def _complete(self, event: str, message: str) -> None:
        # A stop already under way came from outside, and it is that stop
        # the log should record rather than a completion that did not decide
        # anything.
        if self._stop.is_set():
            return
        logger.info(
            message,
            self.worker_id,
            self._claimed,
            extra={
                "event": event,
                "worker_id": self.worker_id,
                "claimed": self._claimed,
            },
        )
        self.request_stop()

    def _close_connections_in_thread(self, barrier: Barrier) -> None:
        # The barrier makes every pool thread take exactly one of these
        # tasks; without it one idle thread could consume several and leave
        # another thread's connection open. It cannot deadlock (one close
        # task is submitted per pool slot, and blocked submissions spawn
        # threads up to max_workers); the timeout is pure defense, and a
        # broken barrier still falls through to the close.
        with suppress(BrokenBarrierError):
            barrier.wait(timeout=10)
        connections.close_all()

    def _execute_in_thread(self, db_task: OxTask) -> None:
        # The instance was claimed on the main thread's connection; it is a
        # plain in-memory object here, and its saves use this thread's own
        # connection.
        #
        # Everything that runs here is inside the boundary, the connection
        # setup and cleanup included, and the boundary is BaseException. The
        # pool stores whatever escapes on this call's future, and nothing
        # reads it, so it would be lost without a word. No KeyboardInterrupt
        # reaches a pool thread, and there is no caller here for a SystemExit
        # or a cancellation to reach, so logging it is all there is to do.
        try:
            close_old_connections()
            # The attempt this pool dispatches is not refused for a
            # connection out of autocommit, _run_attempt: a pool thread holds
            # no caller's transaction, and what a task left on its
            # connections is the task's own, as in 1.10.0.
            self._attempt_local.dispatched = (db_task.pk, db_task.lease_epoch)
            self.execute(db_task)
        except BaseException:
            logger.exception(
                "Unhandled error executing task id=%s",
                db_task.pk,
                extra=self._log_extra("worker_error", db_task),
            )
        finally:
            self._attempt_local.dispatched = None
            try:
                close_old_connections()
            except BaseException:
                logger.exception(
                    "Unhandled error closing connections after task id=%s",
                    db_task.pk,
                    extra=self._log_extra("worker_error", db_task),
                )

    def run(self) -> None:
        """Poll for tasks until request_stop(), then drain in-flight tasks."""
        self._in_own_process()
        logger.info(
            "Worker %s starting: queues=%s concurrency=%d poll=%.1fs schedules=%d",
            self.worker_id,
            self.queues or "(all)",
            self.concurrency,
            self.poll_interval,
            len(self.schedules),
            extra={
                "event": "worker_started",
                "worker_id": self.worker_id,
                "queues": self.queues,
                "concurrency": self.concurrency,
            },
        )
        self._warn_if_the_connection_pool_is_short()
        self._warn_if_the_connection_pool_cannot_drain()
        self._hint_if_every_task_reconnects()
        in_flight: set[Future[None]] = set()
        last_reap = 0.0
        last_dispatch = 0.0
        # Set when a dispatch pass starts and cleared only when one is
        # traversed to its end, not per poll pass. Dispatch runs once per
        # schedule_interval, at least a second by default, so under a
        # shorter poll the passes after an abandoned one do not dispatch at
        # all, and --batch must not end on one of them while a due tick may
        # never have been looked at.
        #
        # A completed pass is not a pass in which every schedule enqueued.
        # A schedule that failed on its own was attempted, reported and
        # left for the next pass, and a schedule the database refuses on
        # every attempt would otherwise hold a batch open until the job
        # runner's timeout. So it clears this, and --batch can end with
        # such a schedule still failing: the exit means the batch finished,
        # and the failures are the ERROR events that say otherwise. Set
        # before the pass rather than in a handler, so an exception of any
        # class that escapes the pass leaves it owed.
        dispatch_owed = False
        executor = ThreadPoolExecutor(
            max_workers=self.concurrency, thread_name_prefix="ox"
        )
        # Renewal is a separate thread rather than a step in the poll loop
        # because it has to outlive the loop: a drain can take as long as
        # the slowest in-flight task, and a lease that expires while its
        # task is finishing cleanly is the exact false reclaim this exists
        # to prevent. It is stopped after the drain, not before it.
        renew_stop = Event()
        renewer = Thread(
            target=self._renewal_loop,
            args=(renew_stop,),
            name="ox-renew",
            daemon=True,
        )
        renewer.start()
        # The connections the loop holds or opens for the worker's database,
        # pass by pass, for the handler of a pass that fails. _Seen.
        seen = _Seen(self._db_alias)
        seen.watch()
        try:
            while not self._stop.is_set():
                # First, before any statement, and on every pass including
                # the ones whose statements fail: the file says the loop is
                # turning, not that the database answered. A pass wedged in
                # a statement that never returns never comes back here, and
                # that is what makes the file go stale.
                self._beat()
                if self.parent_pid is not None and os.getppid() != self.parent_pid:
                    logger.warning(
                        "Worker %s lost its supervisor (pid %d); draining",
                        self.worker_id,
                        self.parent_pid,
                        extra={
                            "event": "worker_orphaned",
                            "worker_id": self.worker_id,
                            "parent_pid": self.parent_pid,
                        },
                    )
                    self.request_stop()
                    break
                # Every connection this pass holds or opens is kept, from
                # the one it begins on, so that a pass which fails can ask
                # the driver about one that Django has since replaced or a
                # cleanup part way through has closed. _Seen.
                seen.begin()
                try:
                    if time.monotonic() - last_reap >= self.reap_interval:
                        self.reap()
                        last_reap = time.monotonic()
                    # Not gated on a schedule list read at start-up: a source
                    # whose answer changes would never be asked again after
                    # starting empty. dispatch_schedules() asks the source and
                    # returns immediately when it has nothing, which for the
                    # default settings source is one list check.
                    if time.monotonic() - last_dispatch >= self.schedule_interval:
                        dispatch_owed = True
                        try:
                            self.dispatch_schedules()
                        except Error as exc:
                            # The pass was abandoned: a shared read failed,
                            # or a schedule's failure left the connection
                            # unusable (dispatch_schedules says which is
                            # which). The cause is the database rather than
                            # a schedule. A pass lost this way is
                            # recoverable at the next one, and the claim
                            # below still runs this pass. A connection that
                            # is no longer usable is dropped first, so the
                            # claim reconnects rather than failing on it too
                            # and costing the whole poll pass. Reported in
                            # full at the start of an outage and in summary
                            # while it lasts. django.db.Error rather than
                            # DatabaseError, for the reason the handler of
                            # the poll pass gives: a connection closed under
                            # the pass raises InterfaceError, which is the
                            # database's as much as any.
                            self._dispatch_report.pass_failed(exc)
                            close_old_connections()
                        except Exception as exc:
                            # Not the database's, and not handled anywhere
                            # in the pass: a fault in code, one of this
                            # package's readers or a project's schedule
                            # source, that every schedule's own boundary
                            # missed. It costs this pass and no more. Out of
                            # run() it would cost the process, and a
                            # restart repairs nothing a pass reads: the
                            # supervisor would restart it into the same
                            # fault until its restart cap stopped every
                            # worker, the tasks already queued included. So
                            # the dispatch stays owed, it is tried again a
                            # schedule_interval later rather than at once,
                            # and the claim below still runs. Only this
                            # call: a fault anywhere else in the loop is
                            # not caught here, and an exception that is not
                            # an Exception (KeyboardInterrupt, SystemExit)
                            # keeps its meaning.
                            self._dispatch_report.pass_failed(exc, unexpected=True)
                        else:
                            dispatch_owed = False
                            self._dispatch_report.pass_completed()
                        last_dispatch = time.monotonic()
                    # Before any claim of this pass, and so before --batch or
                    # --max-tasks can decide the worker is done: a claim that
                    # raised may have left a row RUNNING under this worker's
                    # id that nothing will run. A look that fails raises into
                    # the handler below like any failed pass, still pending,
                    # and this pass claims nothing. _recover_claims says when
                    # it looks and what it releases. One that meets a claim
                    # of this Worker's made on another thread stays pending,
                    # and this pass claims as usual.
                    self._recover_claims()
                    in_flight = {f for f in in_flight if not f.done()}
                    # Read before claiming, not after: a task still running
                    # when the claim finds nothing can enqueue work and
                    # finish before a later look, which would then see an
                    # idle worker and an empty queue that is not empty.
                    idle = not in_flight
                    claimed_any = False
                    found_nothing = False
                    while (
                        len(in_flight) < self.concurrency
                        and not self._stop.is_set()
                        and not self._limit_reached()
                    ):
                        # Before each claim as well as at the head of the
                        # pass: with a backlog one pass makes up to
                        # --concurrency claims, each a round trip or more,
                        # and on a database that answers slowly that pass
                        # would otherwise age the file by all of them while
                        # the loop is plainly advancing. A claim that never
                        # returns still stops the updates.
                        self._beat()
                        self._claim_contended = False
                        db_task = self._claim()
                        if db_task is None:
                            # A claim that lost every race found a busy
                            # queue rather than an empty one, so --batch
                            # polls again instead of ending on it.
                            found_nothing = not self._claim_contended
                            break
                        claimed_any = True
                        self._claimed += 1
                        in_flight.add(executor.submit(self._execute_in_thread, db_task))
                except Error:
                    # django.db.Error rather than DatabaseError: InterfaceError
                    # sits beside DatabaseError under Error, and a connection
                    # dropped underneath the worker is the likeliest failure
                    # here.
                    #
                    # The envelope this package publishes says the database may
                    # go away and come back, and every loop here honours it:
                    # the renewal thread rides it out, an attempt rides it
                    # out, and so does this one. Letting the error out of
                    # run() would hand the supervisor a death per blip, and
                    # five in a minute stop it for good.
                    #
                    # Reap, dispatch and claim are all retried on the next pass
                    # by construction: nothing here holds state that a missed
                    # pass loses. Dropping the connection is what makes the
                    # next pass reconnect rather than reuse a broken one.
                    #
                    # Whether the pass lost a connection is asked first, of
                    # the driver and without a statement, of every connection
                    # the pass held or opened: the drop below hands them
                    # back, and another thread may have one by the time
                    # anything else could ask. _Seen.
                    lost = seen.lost()
                    logger.warning(
                        "Worker %s could not reach the database this pass; "
                        "retrying in %.1fs",
                        self.worker_id,
                        self.poll_interval,
                        exc_info=True,
                        extra={
                            "event": "worker_poll_failed",
                            "worker_id": self.worker_id,
                            # "pending" when a claim raised, now or on an
                            # earlier pass, and has not been looked for.
                            "claim_recovery": self._claim_recovery(),
                        },
                    )
                    # close_old_connections rather than close_all: it drops
                    # exactly the connections Django knows are unusable or past
                    # their age, which is what makes the next pass reconnect,
                    # and it is what the attempt path already does. close_all
                    # would also tear down a connection the caller owns.
                    close_old_connections()
                    # With Django's pool, a restart leaves every connection it
                    # holds idle as dead as the one this pass failed on, and
                    # without CONN_HEALTH_CHECKS it hands them out unchecked:
                    # one to each pass, so the loop claimed and dispatched
                    # nothing for a poll interval per dead connection. With
                    # them, a checkout tests each in turn, waiting longer
                    # after each, and could time out before it found a live
                    # one. One sweep on the failed pass discards them all,
                    # though the next pass can still fail: the database may
                    # still be down, or a connection drop after the sweep.
                    # Only a pass that lost a connection has the pool
                    # discard them. One that failed with its connection
                    # still answering, on a missing table, a lock timeout
                    # or a deadlock, or that could not get a connection,
                    # says nothing about the pool's idle ones, and the
                    # sweep discards them untested: every such pass would
                    # open the pool's connections again. A pool that cannot
                    # discard, psycopg_pool before 3.3, is tested on every
                    # failed pass as it always was. _sweep_pool.
                    # It replays nothing: reap, dispatch and claim wait for
                    # the next pass as before. A claim that raised may still
                    # have committed. It is not claimed again: the next pass
                    # reads, before it claims, whether a row is RUNNING under
                    # this worker's id that no claim returned, and releases
                    # it; past LOCK_TIMEOUT its row waits out its lease as it
                    # always did. _recover_claims.
                    _sweep_pool(connections[self._db_alias], lost=lost)
                    self._stop.wait(self.poll_interval)
                    continue
                if self._limit_reached():
                    self._complete(
                        "worker_max_tasks_reached",
                        "Worker %s reached its task limit after %d claim(s); stopping",
                    )
                    continue
                if (
                    self.batch
                    and idle
                    and found_nothing
                    and not claimed_any
                    and not dispatch_owed
                ):
                    self._complete(
                        "worker_batch_empty",
                        "Worker %s found nothing to claim after %d claim(s); stopping",
                    )
                    continue
                if not claimed_any:
                    if in_flight:
                        # A slot may free up long before the poll interval
                        # elapses; wake as soon as any in-flight task settles
                        # so throughput is not bounded by poll_interval.
                        wait(
                            in_flight,
                            timeout=self.poll_interval,
                            return_when=FIRST_COMPLETED,
                        )
                    else:
                        self._stop.wait(self.poll_interval)
        finally:
            seen.unwatch()
            # A claim that raised on the last pass is looked for once more
            # before the worker goes, with a failure logged and not raised,
            # on PostgreSQL given up after OWN_CONNECTION_DEADLINE and on
            # MySQL with each wait bounded, _recover_claims_by: whatever is
            # left is the reaper's.
            self._recover_claims_once()
            pending = sum(1 for f in in_flight if not f.done())
            if pending:
                logger.info(
                    "Worker %s draining %d in-flight task(s)",
                    self.worker_id,
                    pending,
                    extra={
                        "event": "worker_draining",
                        "worker_id": self.worker_id,
                        "pending": pending,
                    },
                )
            self._drain(in_flight, renew_stop)
            renew_stop.set()
            renewer.join(timeout=self.renew_interval + 5)
            if self._recycling:
                # A stuck thread never takes a close task, so the barrier
                # below would only time out; the process is about to exit
                # and the connections go with it.
                executor.shutdown(wait=False, cancel_futures=True)
            else:
                # Pool threads hold thread-local DB connections that survive
                # the drain (close_old_connections() only closes expired
                # ones); close each deterministically before the pool exits.
                barrier = Barrier(self.concurrency)
                for _ in range(self.concurrency):
                    executor.submit(self._close_connections_in_thread, barrier)
                executor.shutdown(wait=True)
            connections.close_all()
            logger.info(
                "Worker %s stopped",
                self.worker_id,
                extra={"event": "worker_stopped", "worker_id": self.worker_id},
            )

    def _drain(
        self, in_flight: set[Future[None]], renew_stop: Event | None = None
    ) -> None:
        """
        Wait for the in-flight tasks, except the stuck ones while recycling:
        a thread the backstop gave up on may never finish, and the point of
        the recycle is to stop waiting for it.

        While recycling, the wait is also bounded. Abandoning the stuck thread
        is not enough on its own: the worker still waits for its healthy
        siblings, and a sibling on a queue with no timeout has no obligation
        to finish. The bound is what makes the recycle certain, on a process
        that has already decided it cannot be trusted to run work.

        The budget defaults to `lock_timeout`, which is a generous allowance
        rather than a free one, and the arithmetic adds rather than
        overlaps. These leases are still being renewed
        while the drain waits, so no reaper is entitled to the rows during the
        budget: the wait and the lease do not overlap, they add. Worst case
        from the backstop firing to another worker picking the row up is
        `recycle_drain_budget + lock_timeout`, which is ten minutes at the
        defaults.

        Renewal is stopped here, at the moment the budget expires, rather than
        left to the process exit, so the lease clock starts from a point this
        method controls and an embedded caller behaves like the management
        command.

        The cost is real and deliberate: a task cut short this way is recorded
        as a lost lease and retried, and one on its last attempt becomes LOST
        instead of the success it was heading for. That is the price of a
        recycle that is certain.
        """
        give_up_at: float | None = None
        while True:
            # A drain can outlast any age a probe allows, and a worker that
            # is draining is doing what it was asked to, so each wait here
            # counts as a pass of the loop.
            self._beat()
            pending = {future for future in in_flight if not future.done()}
            if not pending:
                return
            # Re-read the flag every pass: the backstop can fire part way
            # through an ordinary drain.
            if self._recycling:
                healthy = len(pending) - self._stuck_alive()
                if healthy <= 0:
                    return
                now = time.monotonic()
                if give_up_at is None:
                    give_up_at = now + self.recycle_drain_budget
                elif now >= give_up_at:
                    # Stop refreshing the leases before abandoning the rows,
                    # so they begin ageing out now rather than whenever this
                    # process happens to exit.
                    if renew_stop is not None:
                        renew_stop.set()
                    logger.warning(
                        "Worker %s stopped waiting on %d in-flight task(s) "
                        "after %gs of recycling; their leases will expire and "
                        "the reaper will requeue them",
                        self.worker_id,
                        healthy,
                        self.recycle_drain_budget,
                        extra={
                            "event": "worker_drain_abandoned",
                            "worker_id": self.worker_id,
                            "pending": healthy,
                        },
                    )
                    return
            wait(pending, timeout=RECYCLE_DRAIN_POLL, return_when=FIRST_COMPLETED)


def worker_class(backend_alias: str = DEFAULT_TASK_BACKEND_ALIAS) -> type[Worker]:
    """
    The Worker class for a backend, from its OPTIONS["WORKER_CLASS"].

    Resolved from settings rather than chosen by the management command,
    because the supervisor starts every child as `ox_worker`. A worker
    selected any other way would be the configured worker at --processes 1
    and the default one in every child above it.
    """
    backend = task_backends[backend_alias]
    path = backend.options.get("WORKER_CLASS")
    if not path:
        return Worker
    cls = import_string(path)
    if not (isinstance(cls, type) and issubclass(cls, Worker)):
        raise ImproperlyConfigured(
            f"WORKER_CLASS {path!r} on backend {backend_alias!r} is not a "
            "django_ox.worker.Worker subclass."
        )
    return cls
