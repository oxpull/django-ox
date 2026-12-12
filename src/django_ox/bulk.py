"""
Enqueue many calls of one task in bulk INSERTs, in one transaction.

``enqueue_many(task, calls)`` is the bulk form of ``task.enqueue()``. It
takes one ``django.tasks`` task and a list of ``(args, kwargs)`` pairs,
writes one row per pair with ``bulk_create`` on the connection ``OxTask``
routes to, and
returns the result list in the order the calls were given. Each row
is serialised exactly as ``enqueue()`` serialises it, so the worker path
does not know the difference.

The shape follows ``django.tasks`` itself: ``Task.enqueue(*args, **kwargs)``
hands the backend ``(task, args, kwargs)``, and that triple is what one
element of ``calls`` spells out. Queue, priority and ``run_after`` are
properties of the task, not of a call, so they are set once with
``task.using(...)`` and apply to every row; a mix of queues is two calls.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from typing import Any, overload

from .backend import INSERT_CHUNK_SIZE, OxBackend
from .compat import InvalidTask, Task, TaskResult
from .metadata import OxTaskResult
from .tasks import PolicyTask

__all__ = ["INSERT_CHUNK_SIZE", "enqueue_many"]

# INSERT_CHUNK_SIZE, re-exported from the backend, is the most rows one
# INSERT statement carries. SQLite caps the number of bound variables per
# statement, and a row binds one variable per column, so the chunk keeps
# each statement well under that cap; Django lowers it further on a SQLite
# built with a small SQLITE_MAX_VARIABLE_NUMBER. A task that carries large
# metadata gets fewer rows per INSERT, so that a statement stays inside
# MySQL's default max_allowed_packet; OxBackend.enqueue_many says how many.
# Every chunk runs inside one transaction, so the call still commits or
# rolls back whole.


# Every result is an OxTaskResult, whatever the task. A PolicyTask's are typed
# as such, so a caller reads their metadata without a cast; any other task's
# keep 1.10.0's list[TaskResult]. A list is invariant, so no one return type
# does both: a PolicyTask's results no longer check against a
# list[TaskResult] annotation, and a Sequence[TaskResult] one takes them. Only
# a task typed as PolicyTask is affected, which 1.10.0's types gave only to an
# explicit annotation or a PolicyTask built directly.
@overload
def enqueue_many[**P, R](
    task: PolicyTask[P, R],
    calls: Iterable[tuple[Sequence[Any], Mapping[str, Any]]],
) -> list[OxTaskResult[P, R]]: ...
@overload
def enqueue_many[**P, R](
    task: Task[P, R],
    calls: Iterable[tuple[Sequence[Any], Mapping[str, Any]]],
) -> list[TaskResult[P, R]]: ...
def enqueue_many[**P, R](
    task: Task[P, R],
    calls: Iterable[tuple[Sequence[Any], Mapping[str, Any]]],
) -> list[TaskResult[P, R]] | list[OxTaskResult[P, R]]:
    """
    Enqueue ``task`` once per ``(args, kwargs)`` pair in ``calls``.

    Returns one result per pair, in input order: an ``OxTaskResult``, each
    holding its own copy of the task's metadata. The rows are written with
    at most ``INSERT_CHUNK_SIZE`` rows per INSERT, fewer when the task
    carries large metadata, inside a single ``transaction.atomic()`` block,
    so the call is all-or-nothing on its own and joins the caller's
    transaction when there is one: inside ``atomic()`` the tasks become
    visible to workers only when that transaction commits, the same as
    ``enqueue()``.

    The task is validated, and every call serialised to JSON, before the
    first row is written. A task that is not a ``django.tasks`` task, one
    bound to a backend other than ``OxBackend``, a queue the backend does
    not accept, or an argument that will not serialise all raise
    ``InvalidTask`` (or ``TypeError`` from the serialiser) with nothing
    inserted.

    An empty ``calls`` returns an empty list and touches the database only
    to open and close the transaction.
    """
    if not isinstance(task, Task):
        raise InvalidTask(
            f"enqueue_many() needs a django.tasks Task, got {type(task).__name__}."
        )
    backend = task.get_backend()
    if not isinstance(backend, OxBackend):
        raise InvalidTask(
            f"Task {task.module_path!r} is bound to backend {task.backend!r}, "
            "which is not django_ox.backend.OxBackend; enqueue_many() writes "
            "task rows and only OxBackend reads them."
        )
    return backend.enqueue_many(task, calls)
