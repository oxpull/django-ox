"""
Per-task retry and timeout policy: PolicyTask, the task class OxBackend builds.

``OxBackend.task_class`` is ``PolicyTask``, so on Django 6.1 and on 5.2 with
the django-tasks 0.12 backport, where ``@task`` forwards keyword arguments to
the backend's task class, a task can carry three fields of its own::

    @task(max_attempts=5, backoff=on_failure, timeout=30)
    def sync_account(account_id): ...

Every field defaults to None, which means inherit: the backend's
``MAX_ATTEMPTS``, the worker's exponential backoff, and the queue's
``TASK_TIMEOUTS`` entry or ``TASK_TIMEOUT``. A bare ``@task`` therefore builds
a PolicyTask that behaves exactly as a plain Task did. Django 6.0's ``task()``
takes no extra keyword arguments at all, so there the kwargs raise its own
TypeError at import; the class is still what a bare ``@task`` builds.

The fields live in two places on purpose. ``max_attempts`` is written onto the
row at enqueue, into the column the worker and the reaper already decide on,
so the stored value is the budget from then on: an admin retry, a row enqueued
before a deploy, and a row enqueued by an older release all keep theirs.
``backoff`` and ``timeout`` are not stored anywhere. The worker re-imports the
task for every attempt and uses what the code it is running declares, so a
deploy that changes them changes rows already queued.

This surface is provisional. It follows the names and the two-argument
callback of Django's open new-features proposals #142 and #144, and makes no
promise of compatibility with whatever Django core eventually ships.

A fourth field, ``metadata``, is not policy: it is the dict the row starts
with, set per call with ``.using(metadata=...)`` and stored by the INSERT
that enqueues the task. It is spelled as in the pull request for Django
ticket 37400, and is provisional on the same terms; django_ox.metadata has
the rest of the feature.

``task`` is the Tasks framework's own decorator, the same object, typed for
the class below. To a type checker it returns a PolicyTask, takes the four
fields above, and hands a ``takes_context`` function an OxTaskContext. The
framework's stubs describe its own Task, which has none of that.

The class is a frozen, slotted, keyword-only dataclass like Django's own Task,
and it calls ``Task.__post_init__(self)`` explicitly: a zero-argument
``super()`` inside a slotted dataclass subclass fails on Python 3.12 and 3.13,
because ``slots=True`` builds a new class that the implicit ``__class__`` cell
does not name.
"""

from __future__ import annotations

import copy
import dataclasses
import inspect
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import (
    TYPE_CHECKING,
    Any,
    Concatenate,
    Literal,
    Protocol,
    TypeGuard,
    cast,
    overload,
)

from .compat import InvalidTask, Task, TaskResult, normalize_json
from .compat import task as _framework_task
from .metadata import (
    EMPTY_TEXT,
    CleanMetadata,
    OxTaskContext,
    OxTaskResult,
    clean_metadata,
)
from .timeouts import MAX_SECONDS

__all__ = [
    "MAX_ATTEMPTS_LIMIT",
    "BackoffCallback",
    "PolicyTask",
    "clean_task_metadata",
    "task",
    "task_metadata",
    "validate_policy",
]

#: The largest attempt budget a row can hold. The column is a
#: PositiveSmallIntegerField, a signed 16-bit smallint on PostgreSQL, so this
#: is the largest value every supported database stores in it.
MAX_ATTEMPTS_LIMIT = 32767

#: What ``backoff`` is called with and may return. It receives the exception
#: the attempt raised and a TaskResult describing the attempt as failed, and
#: returns the delay before the next attempt (whole seconds, or a timedelta),
#: or None to stop retrying and record the task as FAILED now.
type BackoffCallback = Callable[
    [BaseException, TaskResult[Any, Any]], int | timedelta | None
]

# django.tasks.Task is generic in django-stubs and in the backport, and a plain
# dataclass at runtime on Django 6.x, where subscripting it raises. The type
# checker reads the first branch; the runtime gets a base that answers the
# subscript with the class itself and leaves the class's own generic
# parameters to the implicit typing.Generic base.
if TYPE_CHECKING or hasattr(Task, "__class_getitem__"):
    _TaskBase = Task
else:

    class _TaskBase:
        def __class_getitem__(cls, params: object) -> type[Task]:
            return Task


def _whole_number(value: object) -> TypeGuard[int]:
    # bool is an int subclass, and True as one attempt or one second is a
    # mistake rather than a value.
    return isinstance(value, int) and not isinstance(value, bool)


def max_attempts_problem(value: object, where: str, *, also: str = "") -> str | None:
    """
    Why ``value`` is not an attempt budget, or None when it is one.

    The task field's rule: a whole number from 1 to MAX_ATTEMPTS_LIMIT.
    Strings, floats and bools are refused rather than coerced, because
    coercion turns "3" into 3, 3.7 into 3 and True into 1 without a word. The
    field is new, so nothing depends on the coercion. The backend's
    MAX_ATTEMPTS option is older, and 1.4.0 coerced it: there the same values
    are deprecated rather than refused (see django_ox.backend). ``also``
    names what else the caller accepts, for the message.
    """
    if _whole_number(value) and 1 <= value <= MAX_ATTEMPTS_LIMIT:
        return None
    return (
        f"{where} must be a whole number from 1 to {MAX_ATTEMPTS_LIMIT}{also}, "
        f"got {value!r}."
    )


def _is_async(func: object) -> bool:
    """
    Whether calling ``func`` produces something to await rather than an answer.

    Identifiable cases only: a coroutine function, an async generator
    function, a partial of either (inspect unwraps partials), and an instance
    whose ``__call__`` is one. A class is not asked about its ``__call__``,
    because calling a class constructs an instance. A callable that returns
    an awaitable without being declared async is caught when it is called.
    """
    if inspect.iscoroutinefunction(func) or inspect.isasyncgenfunction(func):
        return True
    if inspect.isclass(func):
        return False
    call = getattr(func, "__call__", None)  # noqa: B004
    return inspect.iscoroutinefunction(call) or inspect.isasyncgenfunction(call)


def policy_problems(
    *, max_attempts: object, backoff: object, timeout: object
) -> list[str]:
    """
    Every way the three policy fields are invalid, one sentence each; empty
    when they are valid. None is always valid, and means inherit.
    """
    problems: list[str] = []
    if max_attempts is not None:
        problem = max_attempts_problem(
            max_attempts,
            "max_attempts",
            also=", or None to use the backend's MAX_ATTEMPTS",
        )
        if problem is not None:
            problems.append(problem)
    if backoff is not None:
        if not callable(backoff):
            problems.append(
                "backoff must be a callable taking (exception, task_result), "
                f"or None to use the worker's exponential backoff, got {backoff!r}."
            )
        elif _is_async(backoff):
            problems.append(
                f"backoff must be a synchronous callable, got {backoff!r}. The "
                "worker calls it on the attempt's own thread and does not "
                "await what it returns."
            )
    if timeout is not None and not (
        _whole_number(timeout) and 0 < timeout <= MAX_SECONDS
    ):
        problems.append(
            "timeout must be a whole number of seconds greater than zero and "
            f"at most {MAX_SECONDS:.0f} (a thousand years), or None to use the "
            f"queue's timeout, got {timeout!r}."
        )
    return problems


def task_policy(
    task: Task[..., Any],
) -> tuple[int | None, BackoffCallback | None, int | None]:
    """
    ``(max_attempts, backoff, timeout)`` as the task declares them.

    A task that is not a PolicyTask declares nothing and inherits all three.
    That covers a task declared on another backend and rebound onto an
    OxBackend with ``.using(backend=...)``, which keeps its own class, and a
    Task subclass from another library: attributes of the same names on
    those are that library's, not this policy, and are not read.
    """
    if isinstance(task, PolicyTask):
        return task.max_attempts, task.backoff, task.timeout
    return None, None, None


def task_metadata(task: Task[..., Any]) -> object:
    """
    The metadata ``task`` carries for the row it enqueues, unvalidated.

    Only a PolicyTask carries any, as only a PolicyTask declares policy: a
    task rebound onto an OxBackend from another backend keeps its own class,
    and an attribute of that name on another library's Task subclass is
    that library's.
    """
    if isinstance(task, PolicyTask):
        return task.metadata
    return {}


def clean_task_metadata(task: Task[..., Any], max_bytes: int) -> CleanMetadata:
    """
    ``task``'s metadata through clean_metadata(), or InvalidTask saying why
    it cannot be stored. Shared by OxBackend and the test backends in
    django_ox.testing, so each refuses exactly the same values.

    A task that carries none, which is nearly every task, has nothing to
    clean and is answered at once.
    """
    metadata = task_metadata(task)
    if isinstance(metadata, dict) and not metadata:
        return CleanMetadata(value={}, text=EMPTY_TEXT)
    try:
        return clean_metadata(metadata, max_bytes=max_bytes)
    except (TypeError, ValueError) as exc:
        raise InvalidTask(str(exc)) from exc


def _own(metadata: object) -> object:
    """
    A copy of the dict handed to using(), so that the frozen task it makes
    does not change when the caller's dict does.

    A valid value can still refuse deepcopy: a mapping proxy nested inside
    is one, which normalize_json accepts and deepcopy cannot pickle. Such a
    value is copied by normalize_json, which rebuilds every dict and list as
    clean_metadata() would. Only a value neither can copy is passed on as it
    is, and validation refuses it by name before any task holds it.
    """
    if not isinstance(metadata, dict):
        return metadata
    try:
        return copy.deepcopy(metadata)
    except Exception:
        try:
            return normalize_json(metadata)
        except Exception:
            return metadata


def validate_policy(task: Task[..., Any]) -> None:
    """
    Raise InvalidTask naming every invalid policy field of ``task``.

    Shared by PolicyTask's own construction, OxBackend.validate_task and the
    test backends in django_ox.testing, so each refuses exactly the same
    values. A task that is not a PolicyTask has nothing to validate.
    """
    max_attempts, backoff, timeout = task_policy(task)
    problems = policy_problems(
        max_attempts=max_attempts, backoff=backoff, timeout=timeout
    )
    if problems:
        raise InvalidTask(" ".join(problems))


@dataclass(frozen=True, slots=True, kw_only=True)
class PolicyTask[**P, R](_TaskBase[P, R]):
    """
    A django.tasks Task with a retry budget, a retry decision and a timeout.

    ``max_attempts`` is the number of claims the task may take, the first
    included, from 1 to 32767. ``backoff`` is called after a failed attempt
    that has attempts left, and returns the delay before the next one, or
    None to fail the task now; see BackoffCallback. ``timeout`` is the whole
    number of seconds one attempt may run. None, the default for all three,
    inherits the backend's or the worker's setting.

    The fields are validated when the task is built, which for ``@task`` is
    at import. ``Task.using()`` cannot change them, and although
    ``dataclasses.replace()`` can, only ``max_attempts`` reaches the row: a
    backoff or timeout set that way is not what the worker runs.

    ``metadata`` is the dict a row enqueued from this task starts with. It
    takes no part in the hash, so a task with metadata hashes like the one
    it was made from and compares unequal to it. A task that carries
    metadata is refused when its backend does not set
    ``supports_metadata``: when it is built, and again by enqueue() and
    aenqueue(). A call to that backend's own enqueue() is not refused.
    """

    max_attempts: int | None = None
    backoff: BackoffCallback | None = None
    timeout: int | None = None
    metadata: dict[str, Any] = field(default_factory=dict, hash=False)

    def __post_init__(self) -> None:
        validate_policy(self)
        # Explicit, not super(): see the module docstring.
        Task.__post_init__(self)
        self._refuse_metadata_the_backend_drops()

    def _refuse_metadata_the_backend_drops(self) -> None:
        """
        Refuse metadata on a backend that keeps none, which would enqueue
        the task and drop it without a word. OxBackend and the test backends
        validate the dict themselves; any other backend is refused here, as
        validate_task refuses it in the pull request for ticket 37400.
        """
        if isinstance(self.metadata, dict) and not self.metadata:
            return
        if getattr(self.get_backend(), "supports_metadata", False):
            return
        if not isinstance(self.metadata, dict):
            raise InvalidTask(
                f"metadata must be a dict. Got {type(self.metadata).__name__}."
            )
        raise InvalidTask("Backend does not support metadata.")

    # Typed for the backends that build a PolicyTask: OxBackend, OxpullBackend
    # and the two in django_ox.testing. A PolicyTask rebound onto another
    # backend with .using(backend=...) gets that backend's own result.
    def enqueue(self, *args: P.args, **kwargs: P.kwargs) -> OxTaskResult[P, R]:
        """
        Task.enqueue(), refusing metadata on a backend that keeps none.

        The task was held to its backend when it was built, but the alias it
        names can point at another backend by the time it is enqueued, as it
        does under override_settings() in a test. The refusal comes before
        the backend is called, so nothing is stored and no signal is sent.
        """
        self._refuse_metadata_the_backend_drops()
        # Explicit, not super(): see the module docstring.
        return cast("OxTaskResult[P, R]", Task.enqueue(self, *args, **kwargs))

    async def aenqueue(self, *args: P.args, **kwargs: P.kwargs) -> OxTaskResult[P, R]:
        """The async variant of enqueue(), with the same refusal."""
        self._refuse_metadata_the_backend_drops()
        return cast("OxTaskResult[P, R]", await Task.aenqueue(self, *args, **kwargs))

    if TYPE_CHECKING:

        def get_result(self, result_id: str) -> OxTaskResult[P, R]: ...
        async def aget_result(self, result_id: str) -> OxTaskResult[P, R]: ...

    def using(
        self,
        *,
        priority: int | None = None,
        queue_name: str | None = None,
        run_after: datetime | None = None,
        backend: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> PolicyTask[P, R]:
        """
        Task.using(), and ``metadata``: None keeps the task's, an empty dict
        clears it, and a dict replaces it whole, never merged. The new task
        keeps a copy of the dict, so a later change to the caller's does not
        reach it.

        One replace(), which is all Task.using() itself is: the new task is
        validated once, with every change applied. Routing it first and
        replacing the metadata second would hold the old metadata to the
        new backend's limit on the way.
        """
        changes: dict[str, Any] = {
            name: value
            for name, value in (
                ("priority", priority),
                ("queue_name", queue_name),
                ("run_after", run_after),
                ("backend", backend),
            )
            if value is not None
        }
        if metadata is not None:
            changes["metadata"] = _own(metadata)
        return dataclasses.replace(self, **changes)


class _TaskDecorator(Protocol):
    """
    The framework's ``task`` as OxBackend's task class types it: it builds a
    PolicyTask, takes the policy fields and ``metadata``, and a
    ``takes_context`` function is given an OxTaskContext.

    Every call shape the framework's decorator takes is here, as django-stubs
    types them: the function given directly, by position or as
    ``function=``, with or without the keywords, and the keywords alone,
    which return the decorator.
    """

    @overload
    def __call__[**P, R](
        self,
        function: Callable[Concatenate[OxTaskContext[Any, Any], P], R],
        *,
        priority: int = ...,
        queue_name: str = ...,
        backend: str = ...,
        takes_context: Literal[True],
        max_attempts: int | None = None,
        backoff: BackoffCallback | None = None,
        timeout: int | None = None,
        metadata: dict[str, Any] = ...,
    ) -> PolicyTask[P, R]: ...
    @overload
    def __call__[**P, R](
        self,
        function: Callable[P, R],
        *,
        priority: int = ...,
        queue_name: str = ...,
        backend: str = ...,
        takes_context: Literal[False] = False,
        max_attempts: int | None = None,
        backoff: BackoffCallback | None = None,
        timeout: int | None = None,
        metadata: dict[str, Any] = ...,
    ) -> PolicyTask[P, R]: ...
    @overload
    def __call__[**P, R](
        self,
        *,
        priority: int = ...,
        queue_name: str = ...,
        backend: str = ...,
        takes_context: Literal[False] = False,
        max_attempts: int | None = None,
        backoff: BackoffCallback | None = None,
        timeout: int | None = None,
        metadata: dict[str, Any] = ...,
    ) -> Callable[[Callable[P, R]], PolicyTask[P, R]]: ...
    @overload
    def __call__[**P, R](
        self,
        *,
        priority: int = ...,
        queue_name: str = ...,
        backend: str = ...,
        takes_context: Literal[True],
        max_attempts: int | None = None,
        backoff: BackoffCallback | None = None,
        timeout: int | None = None,
        metadata: dict[str, Any] = ...,
    ) -> Callable[
        [Callable[Concatenate[OxTaskContext[Any, Any], P], R]], PolicyTask[P, R]
    ]: ...


#: The Tasks framework's own ``task`` decorator, the same object at runtime,
#: typed for the backends that build a PolicyTask. Django 6.0's takes none of
#: the four PolicyTask keywords, whatever these types say.
task = cast("_TaskDecorator", _framework_task)


if TYPE_CHECKING:
    # Read by the type checker with the rest of the package and never run:
    # one task declared through ``task``, held to the types a project's own
    # code relies on. An ignore below that stops being needed fails the
    # check as surely as a new error does.
    from collections.abc import Sequence
    from typing import assert_type

    from .bulk import enqueue_many

    @task(takes_context=True, max_attempts=3, timeout=60)
    def _typed_sample(context: OxTaskContext, row_ids: list[int]) -> int:
        assert_type(context.metadata, dict[str, Any])
        # The same dict, read through the result the context holds.
        assert_type(context.task_result.metadata, dict[str, Any])
        context.task_result.refresh()
        context.save_metadata()
        return len(row_ids)

    @task
    def _typed_plain(name: str) -> str:
        return name

    def _typed_given(count: int) -> int:
        return count

    def _typed_given_context(context: OxTaskContext, count: int) -> int:
        return count + context.attempt

    # The call shapes that take the function itself.
    assert_type(task(_typed_given, priority=1).enqueue(1).return_value, int)
    assert_type(task(function=_typed_given).enqueue(2).return_value, int)
    assert_type(task(_typed_given, takes_context=False).enqueue(3).return_value, int)
    assert_type(
        task(_typed_given_context, takes_context=True).enqueue(4).return_value, int
    )

    async def _typed_use() -> None:
        traced = _typed_sample.using(metadata={"source": "upload"})
        assert_type(traced.metadata, dict[str, Any])
        result = traced.enqueue([1, 2, 3])
        assert_type(result.metadata, dict[str, Any])
        assert_type(result.return_value, int)
        assert_type(_typed_sample.get_result(result.id).metadata, dict[str, Any])
        assert_type((await traced.aenqueue([4])).metadata, dict[str, Any])
        assert_type(_typed_plain.enqueue("a").return_value, str)
        for queued in enqueue_many(traced, [(([5],), {})]):
            assert_type(queued.metadata, dict[str, Any])
        # The price of typed metadata there: a list is invariant, so a
        # list[TaskResult] annotation no longer takes them, and a Sequence does.
        _taken: Sequence[TaskResult[..., int]] = enqueue_many(traced, [])
        _refused: list[TaskResult[..., int]] = enqueue_many(traced, [])  # type: ignore[assignment]
        # The types still refuse what the task does not take.
        _typed_sample.enqueue("not a list")  # type: ignore[arg-type]
        _typed_sample.using(metadata=["not a dict"])  # type: ignore[arg-type]
        _typed_plain.enqueue()  # type: ignore[call-arg]
