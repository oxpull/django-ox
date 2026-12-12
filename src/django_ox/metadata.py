"""
Task metadata: a dict of JSON values stored on the task's row, set when it is
enqueued and saved by the attempt that runs it.

``OxTaskResult`` and ``OxTaskContext`` are the Tasks framework's TaskResult and
TaskContext with metadata added. Both are frozen and slotted like the ones
they extend, which is why metadata cannot be added to those instances
directly. Every result django-ox builds is an OxTaskResult, and every context
it hands a ``takes_context`` task is an OxTaskContext.

The names follow django-tasks 0.11 and the pull request for Django ticket
37400: ``result.metadata``, ``context.metadata``,
``context.save_metadata()`` and ``context.asave_metadata()``. This surface is
provisional and makes no promise of compatibility with whatever Django core
ships.

A value is held to stricter rules than upstream's. They refuse what a
supported database rejects or stores as a different value: a key that is not
a string, a number that is not finite, an integer below ``-2**63`` or above
``2**64 - 1``, a NUL character, a lone surrogate, and nesting deeper than
MAX_DEPTH. clean_metadata() is the single place those rules live; enqueue, an
explicit save and the worker's save at the end of an attempt all go through it.

The rules do not promise that a value reads back in the form it was saved
in. PostgreSQL returns a float of 1e16 or more as an integer and -0.0 as 0.0,
and PostgreSQL and MySQL return an object's keys in an order of their own.

OxTaskResult is a slotted dataclass subclass, so it calls its base's methods
explicitly: a zero-argument ``super()`` inside one fails on Python 3.12 and
3.13, as django_ox.tasks explains for PolicyTask.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import math
import os
import threading
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Generic, Protocol, cast

from asgiref.sync import sync_to_async
from django.core.exceptions import SynchronousOnlyOperation

from .compat import TASK_REFRESH_ATTRS, TaskContext, TaskResult, normalize_json

# The two classes are the public, provisional surface; everything else here
# is django-ox's own.
__all__ = ["OxTaskContext", "OxTaskResult"]

#: The default of OPTIONS["METADATA_MAX_BYTES"]: the most a task's metadata
#: may take as compact UTF-8 JSON.
DEFAULT_MAX_BYTES = 65536

#: The largest METADATA_MAX_BYTES accepts. MySQL's max_allowed_packet
#: defaults to 64 MiB and every save sends the whole value, so a limit near it
#: would fail at the database rather than here.
MAX_BYTES_LIMIT = 16 * 1024 * 1024

#: The deepest a value may nest, the top-level dict being 1. MySQL refuses a
#: JSON document nested more than 100 deep; this leaves room under that.
MAX_DEPTH = 32

#: The integers every supported database stores as they are. Outside them
#: MySQL's JSON type stores a double, which is not the number given, or
#: refuses the value.
MIN_INT = -(2**63)
MAX_INT = 2**64 - 1

#: The canonical text of empty metadata, which the row stores as NULL.
EMPTY_TEXT = "{}"

_NOT_BOUND = (
    "save_metadata() and asave_metadata() can only save from inside the "
    "attempt this context was given to. This context belongs to no attempt: "
    "it was built outside a task backend, or it is a copy. Use the context "
    "the backend passes to a takes_context task."
)

#: The attribute that marks a ValueError as a refusal for size alone.
_TOO_LARGE_MARK = "_metadata_too_large"

#: The refusals of a sync save on an event loop the attempt did not start on:
#: an async task's own loop, and a loop running inside a task, say one a
#: sync task started with asyncio.run().
_ON_AN_ASYNC_TASKS_LOOP = (
    "save_metadata() was called from an async task's event loop. "
    "Await context.asave_metadata() there instead."
)
_ON_A_LOOP_INSIDE_THE_TASK = (
    "save_metadata() was called on an event loop started inside the task. "
    "Await context.asave_metadata() there instead."
)


@dataclass(frozen=True, slots=True)
class CleanMetadata:
    """
    A value clean_metadata() accepted: a fresh copy of it, normalised as
    task arguments are, and its canonical JSON text. Two values with the
    same text store the same thing, which is what tells a save that would
    change nothing apart from one that would; True and 1 differ there.
    """

    value: dict[str, Any]
    text: str

    @property
    def empty(self) -> bool:
        return self.text == EMPTY_TEXT


def _where(path: Sequence[object]) -> str:
    return "metadata" + "".join(f"[{part!r}]" for part in path)


def _too_large(message: str) -> ValueError:
    """
    The refusal for a value that is valid but over the limit: a plain
    ValueError, so that what an attempt records and logs names no class of
    this module, carrying a mark is_too_large() reads.
    """
    refusal = ValueError(message)
    vars(refusal)[_TOO_LARGE_MARK] = True
    return refusal


def _too_many_nodes(max_bytes: int) -> ValueError:
    return _too_large(
        f"metadata is larger than the {max_bytes}-byte limit "
        "(OPTIONS['METADATA_MAX_BYTES']) as JSON."
    )


def _check_shape(value: dict[Any, Any], max_bytes: int) -> None:
    """
    Walk the value before normalize_json does, without recursion, refusing
    what no database stores alike: a key that is not a string at any depth,
    a float that is not finite, an integer outside MIN_INT to MAX_INT, a
    NUL character, text that is not valid UTF-8, and nesting deeper than
    MAX_DEPTH. normalize_json would recurse into a value nested thousands
    deep, or into one that contains itself, and raise RecursionError; the
    depth bound stops both here first.

    Every node costs at least one byte of the canonical text, so a
    container with more children than the limit has room for is refused as
    too large before the walk reaches any of them. The walk holds one
    iterator per level it is inside and nothing per node: a path is built
    only to name what is refused.
    """
    nodes = 1 + len(value)
    if nodes > max_bytes:
        raise _too_many_nodes(max_bytes)
    # One frame per container the walk is inside: its children as
    # (key or index, child) pairs, and whether the first of each pair is a
    # key. `path` holds the key or index that led into each frame but the
    # first, so it always names the container being walked.
    frames: list[tuple[Iterator[tuple[Any, Any]], bool]] = [(iter(value.items()), True)]
    path: list[object] = []
    while frames:
        children, keyed = frames[-1]
        for part, node in children:
            if keyed:
                if not isinstance(part, str):
                    raise TypeError(
                        f"metadata keys must be strings. {_where(path)} has the "
                        f"key {part!r}, which is {type(part).__name__}; it would "
                        "read back as a string, or not be stored at all."
                    )
                _check_text(part, path, part)
            if isinstance(node, str):
                _check_text(node, path, part)
            elif isinstance(node, bytes):
                if b"\x00" in node:
                    _refuse_nul((*path, part))
            elif isinstance(node, int):
                if not MIN_INT <= node <= MAX_INT:
                    _refuse_integer(node, (*path, part))
            elif isinstance(node, float):
                if not math.isfinite(node):
                    raise ValueError(
                        f"metadata must be JSON-serializable: "
                        f"{_where((*path, part))} is {node!r}, and only finite "
                        "numbers can be stored."
                    )
            elif isinstance(node, (Mapping, Sequence)):
                if len(frames) >= MAX_DEPTH:
                    raise ValueError(
                        f"metadata must be nested at most {MAX_DEPTH} levels "
                        f"deep, and {_where((*path, part))} is deeper."
                    )
                nodes += len(node)
                if nodes > max_bytes:
                    raise _too_many_nodes(max_bytes)
                path.append(part)
                if isinstance(node, Mapping):
                    frames.append((iter(node.items()), True))
                else:
                    frames.append((enumerate(node), False))
                # The child's own children come first; this container's
                # iterator carries on from here once they are done.
                break
        else:
            frames.pop()
            if path:
                path.pop()


def _check_text(text: str, path: Sequence[object], part: object) -> None:
    if "\x00" in text:
        _refuse_nul((*path, part))
    if text.isascii():
        return
    try:
        text.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ValueError(
            f"metadata must be valid UTF-8 text: {_where((*path, part))} holds "
            f"{text[exc.start : exc.end]!r}, a lone surrogate, which "
            "PostgreSQL and MySQL refuse."
        ) from None


def _refuse_nul(path: Sequence[object]) -> None:
    raise ValueError(
        f"metadata cannot hold a NUL character: {_where(path)} contains one, "
        "and PostgreSQL does not store it in JSON."
    )


def _refuse_integer(number: int, path: Sequence[object]) -> None:
    # Python refuses to write out an integer of more than a few thousand
    # digits, so one far outside the range is described by its size.
    bits = number.bit_length()
    shown = repr(number) if bits <= 256 else f"an integer of {bits} bits"
    raise ValueError(
        f"metadata integers must be from -2**63 to 2**64 - 1: {_where(path)} is "
        f"{shown}, outside the range MySQL keeps exactly. Store it as a string."
    )


def clean_metadata(value: object, *, max_bytes: int) -> CleanMetadata:
    """
    Check metadata and return a clean copy of it, or raise TypeError or
    ValueError saying what is wrong.

    The top level must be a dict. Values are normalised with the same
    normalize_json that task arguments go through, so a tuple becomes a list
    and bytes become text. Then, at every depth, keys must be strings,
    floats finite, integers from MIN_INT to MAX_INT, and text free of NUL
    characters and lone surrogates; the value may nest at most MAX_DEPTH
    deep, and its canonical JSON text, the compact form with sorted keys,
    must take at most ``max_bytes`` bytes of UTF-8.

    An empty dict is always clean, whatever the limit: it is stored as NULL
    and takes no bytes.
    """
    if not isinstance(value, dict):
        raise TypeError(f"metadata must be a dict. Got {type(value).__name__}.")
    if not value:
        return CleanMetadata(value={}, text=EMPTY_TEXT)
    _check_shape(value, max_bytes)
    try:
        normalized = normalize_json(value)
        text = json.dumps(
            normalized,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        )
    except (TypeError, ValueError) as exc:
        kind = TypeError if isinstance(exc, TypeError) else ValueError
        raise kind(f"metadata must be JSON-serializable: {exc}") from exc
    size = len(text) if text.isascii() else len(text.encode("utf-8"))
    if size > max_bytes:
        raise _too_large(
            f"metadata is {size} bytes as JSON, more than the {max_bytes}-byte "
            "limit (OPTIONS['METADATA_MAX_BYTES'])."
        )
    return CleanMetadata(value=cast("dict[str, Any]", normalized), text=text)


def is_too_large(exc: BaseException) -> bool:
    """Whether a clean_metadata() refusal was for size alone."""
    return getattr(exc, _TOO_LARGE_MARK, False) is True


def max_bytes_problem(value: object) -> str | None:
    """Why ``value`` is not a METADATA_MAX_BYTES, or None when it is one."""
    if (
        isinstance(value, int)
        and not isinstance(value, bool)
        and 1 <= value <= MAX_BYTES_LIMIT
    ):
        return None
    return (
        "OPTIONS['METADATA_MAX_BYTES'] must be a whole number of bytes from 1 "
        f"to {MAX_BYTES_LIMIT} that is not a bool, got {value!r}."
    )


def stored_metadata(value: object) -> dict[str, Any]:
    """
    What a stored metadata value reads as. NULL, and anything that is not a
    JSON object, which only a write around django-ox can leave in the
    column, read as empty.
    """
    return cast("dict[str, Any]", value) if isinstance(value, dict) else {}


def copy_normalized(value: dict[str, Any]) -> dict[str, Any]:
    """
    A copy of metadata that is already in the form normalize_json gives it,
    as a value read from the column or returned by clean_metadata() is:
    every dict and list rebuilt, every other value shared, since a JSON
    scalar is immutable. It does what normalize_json's walk does to such a
    value, without converting or checking each node on the way, and is
    several times faster for small and large values alike. Every result
    django-ox builds takes its own copy this way.
    """
    return {key: _copy_node(item) for key, item in value.items()}


def _copy_node(node: object) -> object:
    kind = type(node)
    if kind is dict:
        mapping = cast("dict[str, Any]", node)
        return {key: _copy_node(item) for key, item in mapping.items()}
    if kind is list:
        return [_copy_node(item) for item in cast("list[Any]", node)]
    return node


class MetadataHandle(Protocol):
    """
    What an OxTaskContext saves through: one attempt's link to wherever the
    backend keeps its metadata. Not public.

    ``prepare`` runs on the calling thread and does everything that needs no
    database: it refuses a closed or fenced attempt, cleans the value, and
    returns None when the value is what was last stored. ``write`` stores a
    prepared value, on the thread that owns the attempt's connection.
    ``closed`` is set once the attempt has ended.
    """

    closed: bool

    def prepare(self, metadata: object) -> CleanMetadata | None: ...

    def write(self, cleaned: CleanMetadata) -> None: ...


# The result each running attempt works on, by id(), with the attempt's
# handle. Each entry holds its result, which keeps the id from being reused
# while the entry is here, and is dropped once its attempt has ended: when
# the next attempt binds, or when the result is next refreshed.
_attempts: dict[int, tuple[object, MetadataHandle]] = {}
_attempts_lock = threading.Lock()
_attempts_pid = os.getpid()


def _attempts_guard() -> threading.Lock:
    """
    The lock over ``_attempts`` for this process. A fork copies the lock as
    it was, so a thread of the parent that held it leaves it held for good
    in the child, and the parent's entries are not the child's attempts. A
    child takes a new lock and an empty registry, as a Worker takes new
    locks; comparing pids covers a fork that runs no at-fork hooks.
    """
    global _attempts_lock, _attempts_pid
    pid = os.getpid()
    if _attempts_pid != pid:
        _attempts_lock = threading.Lock()
        _attempts.clear()
        _attempts_pid = pid
    return _attempts_lock


def _ended(handle: MetadataHandle) -> bool:
    # A handle that never finished being built counts as ended.
    return bool(getattr(handle, "closed", True))


def _running_loop() -> asyncio.AbstractEventLoop | None:
    """The event loop running on this thread, or None."""
    try:
        return asyncio.get_running_loop()
    except RuntimeError:
        return None


def _in_its_attempt(result: object) -> bool:
    """Whether ``result`` is the one a running attempt's context reads."""
    _attempts_guard()
    entry = _attempts.get(id(result))
    if entry is None or entry[0] is not result:
        return False
    if _ended(entry[1]):
        with _attempts_guard():
            if _attempts.get(id(result)) is entry:
                del _attempts[id(result)]
        return False
    return True


# TaskResult and TaskContext are generic in django-stubs, with two parameters,
# and the backport's TaskResult is generic in one. Subscripted with two at
# runtime it raises on Django 5.2, and Django 6.x's are plain dataclasses that
# cannot be subscripted at all. The type checker reads the first branch; at
# runtime the base answers the subscript with the class itself, and the
# class's own parameters go to typing.Generic, as PolicyTask's do.
#
# OxTaskContext's parameters have defaults, so that a task can annotate its
# first parameter with the bare name under a strict type checker. The syntax
# for a default needs Python 3.13, and typing_extensions is not a dependency,
# so only the type checker is shown the defaults.
if TYPE_CHECKING:
    from typing_extensions import ParamSpec, TypeVar

    _ContextP = ParamSpec("_ContextP", default=...)
    _ContextR = TypeVar("_ContextR", default=Any)
    _ResultBase = TaskResult
    _ContextBase = TaskContext
else:
    from typing import ParamSpec, TypeVar

    _ContextP = ParamSpec("_ContextP")
    _ContextR = TypeVar("_ContextR")

    class _ResultBase:
        def __class_getitem__(cls, params: object) -> type[TaskResult]:
            return TaskResult

    class _ContextBase:
        def __class_getitem__(cls, params: object) -> type[TaskContext]:
            return TaskContext


# django-stubs declares TaskResult and TaskContext without frozen=True; at
# runtime both are frozen, as these are.
@dataclass(frozen=True, slots=True, kw_only=True)
class OxTaskResult[**P, R](_ResultBase[P, R]):  # type: ignore[misc]
    """
    A TaskResult with the task's metadata.

    ``metadata`` is a copy this result owns. Changing it changes nothing
    stored, and refresh() replaces it with what the row holds now, in the
    normal form normalize_json gives it. On django_ox.testing.DummyBackend,
    get_result() hands back the result the backend keeps, as the stock one
    does, so that result's ``metadata`` is the backend's own.

    The one exception is the result a running attempt's context reads,
    ``context.task_result``, while that attempt runs. Its ``metadata`` is the
    dict the task is changing, and refresh() leaves it alone: replacing the
    dict would drop every change the task has not saved yet. While the
    attempt holds its lease it is the row's only writer, so the row holds
    nothing the dict lacks. Once the lease is lost, the reaper or an operator
    has taken the row from the attempt and another attempt may have written
    it: refresh() still leaves the dict alone, and everything else it reloads,
    the status and the worker ids among them, is the row's.
    """

    metadata: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        TaskResult.__post_init__(self)
        object.__setattr__(self, "metadata", normalize_json(self.metadata))

    def _refresh_from(
        self, refreshed: TaskResult[Any, Any], *, from_the_row: bool
    ) -> None:
        for attr in TASK_REFRESH_ATTRS:
            if attr != "metadata":
                object.__setattr__(self, attr, getattr(refreshed, attr))
        if _in_its_attempt(self):
            return
        stored = stored_metadata(getattr(refreshed, "metadata", None))
        # A result OxBackend has just built from the row holds the column's
        # value in normal form, and nothing else holds it, so a copy is all
        # it needs. Any other result is normalized: the stock DummyBackend
        # hands back the very result it keeps, whose dict a task_enqueued
        # receiver or a test can have changed, tuples and bytes included.
        copied = copy_normalized(stored) if from_the_row else normalize_json(stored)
        object.__setattr__(self, "metadata", copied)

    def refresh(self) -> None:
        """
        Reload this result from the backend, metadata included, with one
        get_result(). Core's refresh() copies a fixed list of attributes,
        which metadata is not in.
        """
        backend = self.task.get_backend()
        OxTaskResult._refresh_from(
            self,
            backend.get_result(self.id),
            from_the_row=_builds_from_the_row(backend, "get_result"),
        )

    async def arefresh(self) -> None:
        """The async variant of refresh()."""
        backend = self.task.get_backend()
        refreshed = await backend.aget_result(self.id)
        OxTaskResult._refresh_from(
            self,
            refreshed,
            from_the_row=_builds_from_the_row(backend, "aget_result", "get_result"),
        )


def _builds_from_the_row(backend: object, *methods: str) -> bool:
    """
    Whether each of ``methods`` on ``backend`` is OxBackend's own: a result
    it returns was built from the row just now, by task_result_from_db().
    A subclass that overrides one may return a result something else holds.
    """
    # Imported here: django_ox.backend imports this module.
    from .backend import OxBackend

    return isinstance(backend, OxBackend) and all(
        getattr(type(backend), method) is getattr(OxBackend, method)
        for method in methods
    )


@dataclass(frozen=True, kw_only=True)
class OxTaskContext(  # type: ignore[misc]
    _ContextBase[_ContextP, _ContextR],
    Generic[_ContextP, _ContextR],  # noqa: UP046 - the defaults, see above
):
    """
    A TaskContext that can read and save the task's metadata.

    ``metadata`` is the same dict as ``task_result.metadata``. Change it in
    place; the worker saves it when the attempt ends, and save_metadata()
    saves it sooner. Only the attempt this context was given to can save,
    and only while it runs and holds its lease.

    A copy of a context, by copy, deepcopy, pickle or dataclasses.replace(),
    carries the result and belongs to no attempt: it reads metadata and
    cannot save it.
    """

    # The attempt's handle, in a slot of its own instead of a dataclass
    # field. A field would be copied with the context, and the handle holds
    # the worker: copy.deepcopy(), dataclasses.asdict() and pickle would
    # then try to copy that, and fail on its locks. As it is, they see the
    # one field TaskContext has, and a copy starts without a handle. The
    # second slot is the event loop that was running on the thread the
    # attempt was bound on, or None, which is what a sync save is held to.
    __slots__ = ("_attempt", "_loop")

    if TYPE_CHECKING:
        # The result every context django-ox builds holds is an OxTaskResult,
        # so a type checker reads task_result.metadata and refresh() as the
        # code runs them. Built, a context still takes the framework's
        # TaskResult, as the stock one does: the worker hands it one so typed.
        task_result: OxTaskResult[_ContextP, _ContextR]

        def __init__(self, *, task_result: TaskResult[Any, Any]) -> None: ...

    @property
    def _handle(self) -> MetadataHandle | None:
        return cast("MetadataHandle | None", getattr(self, "_attempt", None))

    @property
    def metadata(self) -> dict[str, Any]:
        return self.task_result.metadata

    def save_metadata(self) -> None:
        """
        Store ``metadata`` now, replacing what the row holds, in one UPDATE
        of that column alone. A value equal to what was last stored sends no
        statement.

        Raises TypeError or ValueError for a value clean_metadata() refuses;
        RuntimeError when this context belongs to no running attempt, or
        when called inside a transaction the task itself opened on the
        worker's database; SynchronousOnlyOperation when called on an event
        loop the attempt did not start on, an async task's own or one
        started inside the task, where asave_metadata() is the one to await;
        django_ox.exceptions.TaskLeaseLost when the attempt no longer holds
        its lease, so nothing it records will be kept; and whatever the
        database raises.
        """
        handle = self._bound()
        loop = _running_loop()
        if loop is not None and loop is not getattr(self, "_loop", None):
            # One answer wherever the task runs. A worker's connection
            # refuses this call on an event loop's thread, with a message
            # that names no remedy, and a backend that keeps metadata in
            # memory would have let it through. A loop that was already
            # running where the attempt was bound is the caller's, as when
            # ImmediateBackend runs a sync task from inside one; a save there
            # is the caller's call to make.
            raise SynchronousOnlyOperation(
                _ON_AN_ASYNC_TASKS_LOOP
                if inspect.iscoroutinefunction(self.task_result.task.func)
                else _ON_A_LOOP_INSIDE_THE_TASK
            )
        cleaned = handle.prepare(self.metadata)
        if cleaned is not None:
            handle.write(cleaned)

    async def asave_metadata(self) -> None:
        """
        The async variant of save_metadata(). The value is checked on the
        calling thread. The write is handed to asgiref's thread-sensitive
        sync_to_async(): in an async task the worker runs, that is the
        attempt's own thread and its database connection. From an event
        loop the task started itself, with asyncio.run() in a sync task,
        it is the thread asgiref shares across the process.
        """
        handle = self._bound()
        cleaned = handle.prepare(self.metadata)
        if cleaned is not None:
            await sync_to_async(handle.write, thread_sensitive=True)(cleaned)

    def _bound(self) -> MetadataHandle:
        handle = self._handle
        if handle is None:
            raise RuntimeError(_NOT_BOUND)
        return handle


def bind_context(
    task_result: TaskResult[Any, Any], handle: MetadataHandle
) -> OxTaskContext[Any, Any]:
    """
    The context for one attempt, saving through ``handle``. Until the
    handle closes, ``task_result`` is that attempt's working result, whose
    metadata refresh() leaves alone. Called on the thread the attempt
    starts on, which records the event loop running there, if any.
    """
    context: OxTaskContext[Any, Any] = OxTaskContext(task_result=task_result)
    object.__setattr__(context, "_attempt", handle)
    object.__setattr__(context, "_loop", _running_loop())
    with _attempts_guard():
        for key in [key for key, (_, bound) in _attempts.items() if _ended(bound)]:
            del _attempts[key]
        _attempts[id(task_result)] = (task_result, handle)
    return context
