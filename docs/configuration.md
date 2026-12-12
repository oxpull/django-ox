# Configuration

Everything django-ox reads lives in the standard `TASKS` setting, plus
three management commands. A full entry with every option spelled out:

```python
TASKS = {
    "default": {
        "BACKEND": "django_ox.backend.OxBackend",
        "QUEUES": ["default", "emails"],
        "OPTIONS": {
            "MAX_ATTEMPTS": 3,
            "LOCK_TIMEOUT": 300,
            "BACKOFF_INITIAL": 5,
            "BACKOFF_MAX": 600,
            "TASK_TIMEOUT": None,
            "TASK_TIMEOUTS": {},
            "TASK_TIMEOUT_GRACE": 30,
            "SCHEDULES": {},  # see the Recurring tasks page
        },
    }
}
```

## The smallest working entry

Every option has a default. This is enough to run tasks:

```python
TASKS = {
    "default": {
        "BACKEND": "django_ox.backend.OxBackend",
    }
}
```

That gives you the `default` queue, three attempts, and a five second first
retry. Add options when you have a reason to.

## Backend entry

| Key | Default | Meaning |
| --- | --- | --- |
| `BACKEND` | required | `"django_ox.backend.OxBackend"`. |
| `QUEUES` | `["default"]` | Queue names tasks may be enqueued to. An empty list (`[]`) allows any queue name. Read by Django's Tasks framework itself. |
| `OPTIONS` | `{}` | Backend options, below. |

## OPTIONS

| Key | Default | Meaning |
| --- | --- | --- |
| `MAX_ATTEMPTS` | `3` | Default claim budget for tasks that declare no `max_attempts`. Use an integer from 1 to 32767, not a bool. Previously accepted conversions, zero and larger values supported by the write database remain accepted with `django_ox.W004`; see System checks below. The task's value, or this default, is stored at enqueue and decides the budget from then on. Claims include the first and are counted before the function is reached. See [Attempts count claims](production.md#attempts-count-claims). |
| `LOCK_TIMEOUT` | `300` | Seconds a RUNNING task's lock may go unrefreshed before the reaper takes the task back. |
| `BACKOFF_INITIAL` | `5` | Initial delay in seconds for the worker's exponential backoff. Used when no task callback decides, including callback errors and task import failures. Validated at worker startup as well as by system checks. |
| `BACKOFF_MAX` | `600` | Ceiling on the worker's exponential retry delay, in seconds. It does not cap a valid delay returned by a task's backoff callback. Validated at worker startup as well as by system checks. |
| `TASK_TIMEOUT` | `None` | Default execution timeout in seconds per attempt. `None` means no limit. A task's `timeout` takes precedence, then its queue's `TASK_TIMEOUTS` entry. At the deadline the worker raises `django_ox.exceptions.TaskTimeout` inside a sync task on its own thread; an async task is cancelled. A recorded timeout follows the task's retry policy. A sync task on a thread a coverage tool or debugger is watching is left alone, and `TASK_TIMEOUT_GRACE` is the whole enforcement for it. See [Task timeouts](production.md#task-timeouts). |
| `TASK_TIMEOUTS` | `{}` | Per-queue timeouts, `{"queue name": seconds}`. A queue in the mapping uses its own value instead of `TASK_TIMEOUT`; `None` exempts tasks that declare no `timeout`. An explicit task timeout still applies on that queue. Every key must be a queue named in `QUEUES`, unless `QUEUES` is `[]`. `Task.using()` overrides priority, queue name, run-after time, backend and metadata. It cannot set a timeout. |
| `TASK_TIMEOUT_GRACE` | `30` | Seconds a timed-out attempt gets to stop. A thread still running after that is treated as stuck, which usually means it is in a call that never returns to Python, where the exception cannot land: the worker records the attempt as failed, stops claiming, drains its other tasks and exits with code 75 so its supervisor restarts it. A task that catches `TaskTimeout` has the same deadline to return or raise, and so does a task on a watched thread, where nothing was raised at all. This grace period is worker-wide, including for task-declared timeouts. |
| `METADATA_MAX_BYTES` | `65536` | The most bytes a task's [metadata](#task-metadata) may take as compact UTF-8 JSON. Use an integer from 1 to 16777216, not a bool. Applied at enqueue and to every value an attempt changes. Empty metadata is never held to it. An invalid value is `django_ox.E012`, and it stops every enqueue and worker startup. This option is provisional. |
| `WORKER_CLASS` | unset | Dotted path of a `django_ox.worker.Worker` subclass for `ox_worker` to run, on every process it starts. See [Stability](stability.md). |
| `SCHEDULES` | `{}` | Recurring task definitions. Documented on the [Recurring tasks](recurring-tasks.md) page. |
| `SCHEDULE_SOURCE` | settings | Dotted path to the class a worker asks for its active schedules. Set it to `django_ox.stored.DatabaseScheduleSource` to read them from the database. See [Schedules in the database](stored-schedules.md). |
| `SCHEDULE_RECONCILE_INTERVAL` | `60.0` | Seconds between full reads of the stored schedules, whether or not anything is known to have changed. The backstop for a row written without `django_ox.stored`. |
| `SCHEDULABLE_TASKS` | `{}` | Tasks a stored schedule may name, as `{key: dotted path}` or `{key: {"task": ..., "form": ..., "permission": ...}}`. The alternative to the `@schedulable` decorator. |

By default, a worker refreshes leases at an interval of
`max(LOCK_TIMEOUT / 3, 0.1)` seconds while executing tasks. `LOCK_TIMEOUT`
limits how long a worker can be unresponsive, not how long a task can run.
The `Worker` constructor's `renew_interval` argument overrides this interval.

Renewal ticks are scheduled from the start of the previous tick. After an
overrun, the next tick starts immediately and becomes the new anchor.
Ticks do not overlap or catch up missed slots. This intentionally changes
pooled and unpooled workers from a full-interval wait after each tick.

With Django's PostgreSQL pool, private renewal connection attempts use a
deadline of `min(5 seconds, renew_interval)`, shortened by a smaller positive
database `OPTIONS["connect_timeout"]`. Pool fallback waits at most 100 ms.

One private-connect deadline covers all hosts. Synchronous DNS can exceed
it. The deadline does not cover Django's post-connect setup queries or
renewal statements. It is not a deadline for the whole tick. See
[Database connections and PostgreSQL pooling](production.md#database-connections-and-postgresql-pooling)
for capacity requirements and timeout limits.

An idle pooled tick calls `renew_leases()` once without first opening a
private connection. The stock method returns 0 and opens no connection.
Custom `WORKER_CLASS` overrides retain their idle calls. An override that
queries can acquire a connection under the tick's connect deadline.

The worker's exponential retry delay after attempt *n* fails is
`BACKOFF_INITIAL * 2 ** (n - 1)`, capped at `BACKOFF_MAX`. With the
defaults: 5 s, 10 s, 20 s, 40 s, and so on up to 600 s. There is no
jitter.

This backoff applies when a task has no callback, its callback raises or
returns an invalid value, or its task cannot be imported. The stuck-thread
path also uses it without calling user code. A valid callback delay is not
capped by `BACKOFF_MAX`. The reaper requeues immediately when the stored
budget allows; it does not call callbacks.

## Per-task policy

On Django 6.1 or Django 5.2 with django-tasks 0.12+, a task declared
under an `OxBackend` alias can set its retry budget, backoff callback and
attempt timeout:

```python
from django.tasks import task


def retry_connection_errors(exception, task_result):
    if isinstance(exception, ConnectionError):
        return min(5 * 2 ** (task_result.attempts - 1), 300)
    return None


@task(max_attempts=5, backoff=retry_connection_errors, timeout=60)
def sync_customer(customer_id): ...
```

On Django 5.2, import `task` from `django_tasks` instead.
The backend builds a `django_ox.tasks.PolicyTask`, a frozen subclass of
the framework's `Task`. `PolicyTask` and the callback type alias
`BackoffCallback` are also available from `django_ox`.

These types and the three policy fields are provisional. They follow
Django new-features proposals #142 and #144, but do not promise
compatibility with whatever Django core eventually ships. See
[API stability](stability.md).

### Fields and validation

| Field | Accepted declaration | Meaning of `None` |
| --- | --- | --- |
| `max_attempts` | A non-bool integer from 1 to 32767, counting claims including the first | Use the backend's `MAX_ATTEMPTS`, defaulting to 3 |
| `backoff` | A synchronous callable taking `(exception, task_result)` | Use the worker's exponential backoff |
| `timeout` | A non-bool integer number of seconds, greater than zero and at most 31557600000 | Use the queue timeout, then the worker default |

Strings, floats and bools are not accepted for either integer field.
The compatibility handling for backend `MAX_ATTEMPTS` does not apply
to the new per-task field.

A declared timeout cannot disable an inherited limit: `None` inherits,
and zero is invalid. A declared timeout takes precedence even on a queue
whose `TASK_TIMEOUTS` entry is `None`.

Validation runs when the task is built, normally at module import, and
again when django-ox validates it, including enqueue and worker rebuild.
`.using()` and `dataclasses.replace()` also revalidate the task.
Invalid declarations raise the framework's `InvalidTask`
(`InvalidTaskError` on the backport). Multiple problems are joined into
one message.

These are the messages for representative invalid values:

```text
max_attempts must be a whole number from 1 to 32767, or None to use the backend's MAX_ATTEMPTS, got 0.
```

```text
backoff must be a callable taking (exception, task_result), or None to use the worker's exponential backoff, got 5.
```

```text
backoff must be a synchronous callable, got <function a at 0x...>. The worker calls it on the attempt's own thread and does not await what it returns.
```

```text
timeout must be a whole number of seconds greater than zero and at most 31557600000 (a thousand years), or None to use the queue's timeout, got 1.5.
```

The function representation in the synchronous-callable error varies.
Async functions, async generator functions, partials of either, and
instances with an async `__call__` are rejected. Passing a class does not
cause its call implementation to be inspected. Validation is not a
guarantee that a callable accepts the required arguments or returns a
valid delay; those failures use the
[callback fallback](production.md#backoff-callbacks).

### Precedence and persistence

| Policy | Precedence | When resolved |
| --- | --- | --- |
| Attempt budget | Task `max_attempts`, then backend `MAX_ATTEMPTS`, then 3 | At enqueue, stored on the row |
| Retry delay | Task `backoff`, then worker exponential backoff | After an eligible failed attempt |
| Attempt timeout | Task `timeout`, then `TASK_TIMEOUTS` for the row's queue, then worker `TASK_TIMEOUT` | For each attempt |

Worker constructor overrides supply the corresponding worker defaults.
An invalid backend `MAX_ATTEMPTS` configuration still prevents enqueue
and worker startup, even if a task declares its own valid budget.

The stored budget governs both workers and the reaper. Changing a task's
declaration does not change the budget of rows already queued.
An operator retry is a separate override: it grants one more claim by
setting the budget to `attempts + 1`, unless the claim count has already
reached 32767.

Backoff and timeout are read from the module-level task in the code the
worker runs. Deploying a new declaration therefore changes those policies
for queued rows, including rows enqueued before the feature was installed.

Each retry receives a fresh full timeout. `TASK_TIMEOUT_GRACE` remains
worker-wide, and `--lock-timeout` still controls leases rather than
execution deadlines. A task timeout longer than the lease relies on
lease renewal.

The row's `max_attempts` is fixed at enqueue unless an operator action
changes it. Workers and the reaper use that stored value. `result.task`
preserves the declared class and policy fields, with routing reconstructed
from the row. Its `max_attempts`, when present, is the declaration rather
than the stored budget. Re-enqueueing uses that declaration or, when it is
`None`, the backend's current value. `TaskResult.attempts` is the number of
claims already taken.

Legacy rows with a stored budget of zero remain readable, and workers
continue to use that stored budget. Task validation uses the declaration
when reading a legacy row, so otherwise-valid `using()` and
`dataclasses.replace()` calls remain supported.

`result.task.backoff` and `result.task.timeout` also describe the
live declaration loaded when the task is rebuilt, not a historical record
of an earlier attempt's policy.

### Task copies and backend changes

`Task.using()` accepts its standard options: `priority`, `queue_name`,
`run_after` and `backend`. On a `PolicyTask` it also accepts
[`metadata`](#task-metadata). It preserves the task's class and policy,
but cannot set the policy fields.

`dataclasses.replace()` can set policy fields on a `PolicyTask` and
revalidates them. Only a replaced `max_attempts` is persisted at enqueue.
Replacing `backoff` or `timeout` on a local task copy does not change what
the worker runs: the worker imports the module-level declaration.

Only a `PolicyTask` supplies policy fields. A plain framework `Task`, or
a task subclass from another library, rebound to django-ox with
`.using(backend=...)` inherits all three policies. Same-named attributes
on that object do not become django-ox policy declarations.

### Framework and typing compatibility

Django 6.0 supports django-ox but does not forward these decorator
keywords. For example, `@task(max_attempts=5)` fails at module import
with:

```text
TypeError: task() got an unexpected keyword argument 'max_attempts'
```

Changing the backend does not make Django 6.0 accept the keyword.
Bare `@task` still works under `OxBackend`, with all three policy fields
set to `None`.

On supported framework versions, use `OxBackend` or the policy-aware
[test backends](patterns.md#test-without-a-worker) when importing
declaring modules. Stock framework test backends do not accept these
declarations.

django-stubs 6.1.2 does not include the forwarded keywords in its `task`
overloads. On Django 6.1 with django-stubs 6.1.2, mypy does not recognise
the forwarded policy keywords. The following suppression also covers strict
mypy's `untyped-decorator` error:

```python
@task(max_attempts=5, timeout=60)  # type: ignore[call-overload, untyped-decorator]
def sync_customer(customer_id: int) -> None: ...
```

The suppression makes the decorated task's static type `Any`, so calls such
as `enqueue()` lose argument checking. It does not enable policy
declarations on Django 6.0 or on an unsupported backend. Django 5.2 with
django-tasks 0.12+ needs no ignore; adding one can fail checks for unused
ignores.

Import `task` from `django_ox` instead and mypy needs no ignore, and the
task keeps its argument types. `django_ox.task` is the framework's own
decorator with types for `PolicyTask`; see
[Django versions and typing](#django-versions-and-typing). It's the same
object at runtime, so Django 6.0 still rejects the keywords.

## Task metadata

Task metadata is a dict of JSON values stored on a task's row. Use it for
progress a browser can poll, or for a trace id that stays with the task.
The producer can set it at enqueue, and the running task reads, changes
and saves it. Only the attempt that holds the task's lease can save, so a
reclaimed attempt can't overwrite its successor. Any code holding the
result reads it back.

```python
from django.tasks import task


@task(takes_context=True)
def import_rows(context, row_ids):
    context.metadata["total"] = len(row_ids)
    for done, row_id in enumerate(row_ids, start=1):
        import_row(row_id)
        context.metadata["done"] = done
        if done % 100 == 0:
            context.save_metadata()
```

```python
result = import_rows.using(metadata={"source": "upload"}).enqueue(row_ids)

result.refresh()
result.metadata  # {"source": "upload", "total": 250, "done": 200}
```

On Django 5.2, import `task` from `django_tasks` instead. The column comes
with migration `0009_metadata`; see
[Rolling out task metadata](production.md#rolling-out-task-metadata).
[Show progress for a long task](patterns.md#show-progress-for-a-long-task)
is a full recipe, and it covers what a retry does to the count.

Task metadata is provisional. It follows the names in the pull request
for Django ticket 37400 and in django-tasks 0.11. It makes no promise of
compatibility with whatever Django core eventually ships. See
[API stability](stability.md#provisional-task-metadata).

### Where metadata is set and read

The producer sets metadata with `using()`. Three other surfaces read or
save it:

| Surface | Runs in | Behaviour |
| --- | --- | --- |
| `task.using(metadata={...})` | The producer | Sets the dict the row starts with. The INSERT that enqueues the task stores it. |
| `context.metadata` | A task declared with `takes_context=True` | The row's dict as the attempt found it. Change it in place. The worker stores it when the attempt ends. |
| `context.save_metadata()` | The same task | Stores the dict now and replaces what the row holds. In an `async def` task, use `await context.asave_metadata()`. |
| `result.metadata` | Any code holding a result | A copy of the row's dict from when the result was built. `refresh()` and `arefresh()` read it again. |

With `using(metadata=...)`, `None` is the default and keeps the task's
metadata. An empty dict clears it. Any other dict replaces it whole, and
nothing is merged. `using()` copies the dict, so a later change to yours
doesn't reach the task. A task's own metadata is empty unless
`@task(metadata={...})` declared a default;
[Django versions and typing](#django-versions-and-typing) has that
keyword. `enqueue()`, `aenqueue()` and `django_ox.bulk.enqueue_many()`
store it, and `enqueue_many()` gives every row the same dict and every
result its own copy.

Every result django-ox builds is a `django_ox.OxTaskResult`, and every
context it passes to a task is a `django_ox.OxTaskContext`. They subclass
the framework's `TaskResult` and `TaskContext` and add metadata.
`OxBackend.supports_metadata` is `True`. That is the flag the pull
request for ticket 37400 gives a backend that stores metadata.

Inside a task, `context.metadata` is the same dict as
`context.task_result.metadata`. Change it in place: assigning to
`context.metadata` raises `dataclasses.FrozenInstanceError`. A retry
starts from the last value stored, whichever attempt stored it.

The optional `oxpull` app stores metadata the same way. A batch member
and a workflow node keep the metadata they were added with, a WAITING
node included. A unique task's deduplicated enqueue returns the pending
task's result, and the new call's metadata is dropped. A batch or workflow
callback is stored as its dotted path, so `create()` refuses a
`using(metadata=...)` copy, as it refuses any `using()` override. On Django
6.1, declare a callback's metadata with `@task(metadata={...})`. On Django
6.0 and 6.1 alike, a module-level name bound to the copy keeps it:
`notify = notify.using(metadata={...})`.

### When the column is written

Three events write the `metadata` column, and nothing else does:

| Event | Write |
| --- | --- |
| Enqueue | The INSERT stores the task's metadata. Empty metadata is stored as NULL and reads as `{}`. |
| `save_metadata()` or `asave_metadata()` | One UPDATE of the `metadata` column alone. A value equal to the last one stored sends no statement. |
| The attempt ends in success, retry, final failure or timeout | One such UPDATE just before the outcome write. Only for a task that takes context and left its dict changed. |
| The worker gives up on a stuck thread after `TASK_TIMEOUT_GRACE` | None. That thread may still be changing the dict. |
| The reaper reclaims the task | None. The row keeps the last value stored. |
| Retry or discard, through `django_ox.actions`, `ox_retry`, `ox_discard` or the admin | None. The row keeps its metadata. |
| `ox_prune` deletes the row | The metadata goes with it. |

A task without context, or one that leaves its metadata unchanged, adds
no statement to its attempt. The attempt sends as many statements as in
django-ox 1.10.0, and its claim fetches the new column once, with the row
it claims. [What a save costs](production.md#what-a-save-costs) names the
reads that changed.

Inside a caller's transaction each of these UPDATEs runs in a savepoint.
A caller's transaction is an `atomic()` block around `run_once()`, or
`run_tasks()` in a `TestCase`. A savepoint the task opens there itself, with
`transaction.savepoint_create()` (`savepoint()` before Django 6.1), can
undo a save without the attempt seeing it. So an attempt that saved
there, and then left its dict as it saved it, reads the column once when
it ends. It saves again if the row lost the value.

A thread the task starts can save through the same context. The save runs
on that thread's own connection. If the thread has none open, the save
opens one and closes it again. Once such a thread has saved, every later
save in the attempt is sent, changed or not. So is the worker's save at
the end. Join those threads before the task returns. The attempt's last
save is the worker's own, just before it writes the outcome. Once it
begins, a save the context is asked for raises `RuntimeError` and sends
nothing, even one a thread prepared earlier. A thread's save already on
its way to the database can still land after it. A sync task can also
start its own event loop and await `asave_metadata()` there. That save
runs the same way, on the thread asgiref shares across the process.

The write at the end of an attempt never decides the outcome. If the dict
breaks a rule below, the worker logs `task_metadata_unsaved` at ERROR and
the row keeps the last value stored. If the UPDATE raises, the worker logs
the same event with the reason `write_failed`. The row may or may not hold
the new value then. An UPDATE that finds its connection lost gets one more
try on a new connection before anything is logged. In every case the
worker writes the outcome next, as the task body earned it.

### Values and the size limit

The same rules apply at enqueue, on every save and when an attempt ends:

- The top level is a `dict`.
- Values are normalized as task arguments are: a tuple becomes a list and
  bytes become text. A value JSON can't hold, such as a set, is refused.
- Every key is a string, at every depth.
- Every float is finite. NaN and infinity are refused.
- Every integer is from `-2**63` to `2**64 - 1`. Store a larger number,
  such as a 128-bit trace id, as a string.
- No key or string holds a NUL character or a lone surrogate.
- Dicts and lists nest at most 32 deep, counting the top-level dict as 1.
- The value takes at most `METADATA_MAX_BYTES` bytes, 65536 by default.
  Its size is the UTF-8 length of its compact JSON text.

A value an attempt leaves exactly as it found it is never checked again.
It isn't sent or reported either, whatever limit this worker has. Empty
metadata is never held to the limit, so a limit below 6 admits only empty
metadata.

The rules go further than the check task arguments get. They refuse
nested non-string keys, NaN, infinity, integers below `-2**63` or above
`2**64 - 1`, NUL characters and lone surrogates. A supported database
rejects each of those or returns it changed.

The rules don't promise that a value reads back in the form it was saved.
PostgreSQL returns a float of magnitude 1e16 or more as an integer, and
`-0.0` as `0.0`. PostgreSQL and MySQL return an object's keys in their
own order. SQLite stores non-ASCII text escaped, so a value can take up to
three times its counted size in the row. The rules don't cover everything
a database can refuse either. For such a value `save_metadata()` raises
the database's own error.

A save that breaks a rule raises `TypeError` or `ValueError` and stores
nothing. `using(metadata=...)`, `@task(metadata={...})` and enqueue raise
the framework's `InvalidTask` (`InvalidTaskError` on the backport) with
the same message. These are the messages for representative invalid
values:

```text
metadata must be a dict. Got list.
```

```text
metadata keys must be strings. metadata['a'] has the key 1, which is int; it would read back as a string, or not be stored at all.
```

```text
metadata is 70008 bytes as JSON, more than the 65536-byte limit (OPTIONS['METADATA_MAX_BYTES']).
```

```text
metadata integers must be from -2**63 to 2**64 - 1: metadata['trace_id'] is 18446744073709551616, outside the range MySQL keeps exactly. Store it as a string.
```

Keys that start with `_ox` are reserved for django-ox. The reservation
is a convention, and nothing enforces it. The pull request for ticket
37400 reserves every key that starts with an underscore. It keeps
`_django` for Django and lets a backend choose its own underscore prefix.
django-ox stores and returns such a key like any other. Don't start your
own keys with an underscore.

### What is refused

After enqueue, only the attempt that holds the task's lease writes
metadata. Each write replaces the whole value, so a second writer would
overwrite the first without an error.

| Refused | Result |
| --- | --- |
| A save from outside a running attempt | No backend method saves by result id. A context built by hand, a copy of a context, or one kept after its attempt ended raises `RuntimeError`. The attempt ends with the worker's own last save, just before the outcome write. |
| A save inside a transaction the task opened on the worker's database | `RuntimeError`. Save after the `transaction.atomic()` block. |
| `save_metadata()` called on an event loop: an `async def` task's own, or one the task started with `asyncio.run()` | Django's `SynchronousOnlyOperation`. Await `context.asave_metadata()` there. |
| A save from a thread the task started, or `asave_metadata()` on a loop it started, when the caller's transaction holds the claim | `RuntimeError`. Those saves write on another thread's connection, which can't see the uncommitted claim. |
| A save after the attempt lost its lease | `django_ox.exceptions.TaskLeaseLost`. Nothing is stored. |
| A `metadata` key in a `SCHEDULES` entry | `django_ox.E002`. A stored schedule has no metadata field either. |

**The task's own transaction.** A save there would stay invisible until
the transaction commits. It would also hold a lock on the task's row.
Lease renewal covers every task the worker is running in one statement,
and that statement would wait on the lock. A save with nothing new to
store returns before this check, so the refusal shows only once the dict
has changed. Once a thread the task started has saved, every save is
sent. One inside the task's own transaction is then refused even when
unchanged. The worker's own save at the end of the attempt still runs.

**A lost lease.** `TaskLeaseLost` means the reaper, an operator or the
stuck-thread path took the task from this attempt. The attempt's outcome
won't be recorded either, and the task may be running again elsewhere. Let
the exception propagate. The first refused save logs
`task_metadata_lease_lost`. Later saves in that attempt raise again and
send no statement.

**Schedules.** A schedule entry can't set metadata. A default declared
with `@task(metadata={...})` still reaches the rows a schedule enqueues.

### Results and signals

`result.metadata` is a copy that result owns. Changing it stores nothing,
and `refresh()` replaces it with the row's value. NULL, and any stored
value that isn't a JSON object, read as `{}`.

Two results don't own their copy. One is `context.task_result` while its
attempt runs. Its `metadata` is the dict the task is changing, and
`refresh()` there reloads everything else and leaves that dict alone. Once
the attempt has lost its lease, `refresh()` there reloads whatever the
reaper or a later attempt wrote.

The other is a result from `django_ox.testing.DummyBackend`. That
backend's `get_result()` hands back the result it keeps, as the
framework's does, so that result's `metadata` is the backend's own. A
result's `refresh()` there takes a normalized copy of it, and raises
`TypeError` for a value the rules refuse, such as a set.

`result.task.metadata` isn't the row's metadata. It's what the task was
declared or enqueued with, and no save changes it. Read `result.metadata`.

Don't change `task_result.metadata` in a signal receiver. `task_started`
passes the result that a `takes_context` task's context reads. A change
made there becomes the task's metadata and is stored when the attempt
ends. `task_finished` receivers and backoff callbacks see the metadata the
attempt stored.

### Django versions and typing

Everything except the decorator keyword works on every supported Django
version:

| Surface | Django 5.2 with django-tasks 0.12+ | Django 6.0 | Django 6.1 |
| --- | --- | --- | --- |
| `using(metadata=...)`, `context.metadata`, both save methods, `result.metadata` | supported | supported | supported |
| `@task(metadata={...})` | supported | not supported | supported |

`@task(metadata={...})` declares a default for every enqueue of that
task. `using(metadata=...)` replaces the default whole and never merges
into it. Django 6.0 doesn't forward the keyword, and the module fails at
import with:

```text
TypeError: task() got an unexpected keyword argument 'metadata'
```

Only a `PolicyTask`, the class `OxBackend` builds, carries metadata. A
plain framework `Task` rebound with `.using(backend=...)` enqueues with
none, and its `using()` raises `TypeError` for the `metadata` keyword. A
`PolicyTask` that carries metadata can't move to a backend that keeps
none: `using(backend=...)` raises `InvalidTask`
(`Backend does not support metadata.`). A copy made with
`using(metadata=...)` hashes like the task it came from and compares
unequal to it.

`django_ox.task` gives a type checker the metadata surface. It's the
framework's own `task` decorator, the same object, so importing it works
on every supported Django version. Its types say that it builds a
`PolicyTask`, takes `metadata` and the policy keywords, and gives a
`takes_context` function an `OxTaskContext`. They cover every call shape
the framework's decorator takes: `@task`, `@task(...)`,
`task(function, ...)` and `task(function=...)`. That task's `enqueue()`,
`aenqueue()`, `get_result()` and `aget_result()` are typed as returning
`OxTaskResult`, and `django_ox.bulk.enqueue_many()` of it as returning a
list of them. `context.task_result` is typed as an `OxTaskResult` too.
This passes mypy's strict mode with no ignore and no cast:

```python
from django_ox import OxTaskContext, task


@task(takes_context=True)
def import_rows(context: OxTaskContext, row_ids: list[int]) -> None:
    context.metadata["total"] = len(row_ids)
    context.save_metadata()


result = import_rows.using(metadata={"source": "upload"}).enqueue([1, 2, 3])
progress = result.metadata
```

The types describe django-ox's own backends and change nothing at runtime.
Django 6.0's decorator still raises `TypeError` for `metadata` and the
policy keywords. A task declared for another backend is typed as a
`PolicyTask` and built as that backend's own class.

Five cases type differently from what runs:

- An `async def` task's `result.return_value` is typed as a coroutine, as
  django-stubs types it. At runtime it's the awaited value.
- `takes_context` set from a `bool` variable, not a literal, matches no
  overload, as with django-stubs.
- On Django 5.2 the types are django-stubs' `django.tasks` classes, not
  the backport's. An `OxTaskResult` isn't assignable to
  `django_tasks.TaskResult`, and a function annotated with
  `django_tasks.TaskContext` is an `arg-type` error under
  `@task(takes_context=True)`.
- `result.task.metadata` is an `attr-defined` error, since a result's task
  can be a framework `Task` rebound from another backend. Narrow it with
  `isinstance(result.task, PolicyTask)`, or read `result.metadata`.
- `django_ox.bulk.enqueue_many()` of a `PolicyTask` is typed as a list of
  `OxTaskResult`. A list is invariant, so annotate what it returns as a
  `Sequence` of `TaskResult`. A `list` of `TaskResult` is an `assignment`
  error.

The framework's own `task` is typed by django-stubs 6.1.2 and by the
backport for classes that have no metadata. With it, mypy needs three
things:

- `# type: ignore[arg-type]` on the decorator line, for an `OxTaskContext`
  parameter.
- `# type: ignore[call-arg]` on `using(metadata=...)`.
- A cast to `OxTaskResult[Any, Any]` before reading `metadata`. Strict
  mode refuses a bare `OxTaskResult`.

## ox_worker

```
python manage.py ox_worker [options]
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `--backend` | `default` | Backend alias from the `TASKS` setting. |
| `--queues` | all configured queues | Comma-separated queue names this worker processes. |
| `--concurrency` | `1` | Tasks executed concurrently, as a thread pool inside each worker process. |
| `--processes` | `1` | Worker processes to run. At `1` the command is the worker. Above `1` it supervises that many copies of itself, each a full worker with its own connections, lease renewal, reaper and `--concurrency` thread pool, so `--processes 2 --concurrency 4` runs eight tasks at once. See [Threads and processes](production.md#threads-and-processes). |
| `--interval` | `1.0` | Polling interval in seconds when idle. When tasks are in flight the worker wakes as soon as one finishes, so this does not bound throughput. |
| `--lock-timeout` | backend `LOCK_TIMEOUT`, or 300 | Seconds a RUNNING task's lock may go unrefreshed before the task is reclaimed. |
| `--database` | the alias `OxTask` writes to | Database alias to run against. Each `--processes` child is given the same one, so one router answering differently in two processes can't split a fleet across two databases. It is not checked against the router; see [Read replicas](#read-replicas). |
| `--heartbeat-file PATH` | off | Update a local file's modification time at the head of every poll and drain pass, before database work. Above one process, the supervisor writes `PATH.supervisor` and slot i writes `PATH.i`; `PATH` itself is not written. The directory must already exist, be writable and be private to the container. Failed updates warn once per writer and path and are retried without stopping the worker. See [heartbeat liveness](monitoring.md#local-heartbeat-files). |
| `--batch` | off | Exit once a poll pass succeeds, sees no task it can claim, and began with no task of its own in flight, then drain and exit 0. Tasks it can't claim at that moment stay READY for a later worker. These include future `run_after` tasks, backed-off retries, locked rows and tasks its claim filter excludes. A poll pass that hits a database error does not count. After an abandoned dispatch pass, no poll pass counts until a dispatch pass completes. Schedule-scoped failures do not prevent completion: exit 0 means the batch finished, not that every schedule enqueued. Rejected with `--processes` above 1. See [Running as a job](production.md#running-as-a-job). |
| `--max-tasks N` | none | Exit after claiming N task attempts, then drain and exit 0. Every claim counts, a failed attempt and a retry's repeat claim included, and concurrency never claims past N. Without `--batch` the worker keeps polling an empty queue until it reaches N or is stopped. N must be an integer of at least 1. Rejected with `--processes` above 1. |

The command also honors Django's standard `-v/--verbosity`: at the default
verbosity it logs worker lifecycle and warnings to stderr, and `-v 2`
enables debug logging. `-v 0` attaches no log handler. With `--processes`
above 1 every flag is passed on to each worker process unchanged, including
`--settings` and `--pythonpath`, and each worker process is started the way
the supervisor was (`manage.py` by absolute path, or `python -m django`), so
the command works from any working directory. For `--heartbeat-file`, each
child derives its own slot filename from the forwarded base path.

Use an absolute heartbeat path. Relative paths resolve against the worker's
working directory, which may differ from the probe's. An empty path exits 1
with `--heartbeat-file needs a path.` The flag combines with every other
worker flag, including `--batch` and `--max-tasks`; updates stop when the
worker exits.

These intervals are derived rather than flagged:

- The reaper runs every `min(30, max(lock_timeout / 2, 1))` seconds.
- Lease renewal runs every `max(lock_timeout / 3, 0.1)` seconds, on its own
  thread, and keeps running until the last in-flight task has drained.
- Schedule dispatch runs every `max(1, min(interval, 30))` seconds, about once
  a second at the default polling interval. It runs whether or not any schedule
  is configured, because a source that reads the database can gain one at any
  time; a pass with no schedules configured at all returns on a list check,
  before any query.
- With `--heartbeat-file`, the worker updates its file at the head of each poll and drain pass: about once per `--interval` when idle, and every 0.25 seconds while draining. The supervisor updates its own file every supervision pass, about every 0.1 seconds, and during shutdown.

### Routing a queue to its own worker

Declare every queue on the backend, then give each worker a subset. Slow work
stops blocking fast work without a second backend or a second database.

```python
TASKS = {
    "default": {
        "BACKEND": "django_ox.backend.OxBackend",
        "QUEUES": ["default", "emails", "exports"],
    }
}
```

```
python manage.py ox_worker --queues default,emails --concurrency 4
python manage.py ox_worker --queues exports --concurrency 1 --lock-timeout 3600
```

The exports worker runs one task at a time and tolerates hour-long jobs. The
other worker keeps short work moving at four at a time. A queue with no worker
assigned to it accumulates tasks and never runs them, so make sure every queue
in `QUEUES` is covered by some worker.

### Tasks that run longer than the lock timeout

A long task is not by itself a problem. A worker schedules lock renewal for
the tasks it is running every `LOCK_TIMEOUT / 3` seconds. An hour-long task
keeps its lease while renewals succeed. Renewal needs a database connection,
so a live worker that cannot get one can still lose the lease; see
[PostgreSQL pooling](production.md#database-connections-and-postgresql-pooling).

What `LOCK_TIMEOUT` bounds is how long a worker may stop refreshing before its
work is handed to somebody else. Set it above the longest pause you are
willing to tolerate from a worker: a long garbage-collection pause, a
throttled container, a slow database, a host that swapped. If a queue runs on
hardware that stalls, give it its own worker with its own timeout rather than
raising the global value and delaying recovery for everything else:

```
python manage.py ox_worker --queues exports --lock-timeout 7200
```

If you embed the worker programmatically, `django_ox.worker.Worker`
accepts keyword overrides: `reap_interval`, `renew_interval` and
`schedule_interval` replace the derived intervals; `backoff_initial`,
`backoff_max`, `task_timeout` and `task_timeout_grace` replace
`BACKOFF_INITIAL`, `BACKOFF_MAX`, `TASK_TIMEOUT` and `TASK_TIMEOUT_GRACE`
in `OPTIONS`, respectively. These overrides are available through the
constructor.

`backoff_initial` and `backoff_max` set the worker's fallback backoff;
a task callback takes precedence. Constructor values must be finite
numbers from 0 to 31557600000 seconds, not strings or bools. Zero is
allowed here, unlike in `OPTIONS`. Validation runs at worker construction,
and an `OPTIONS` value replaced by an override is not read.

`task_timeout` replaces only the backend-wide `TASK_TIMEOUT`. A task's
`timeout` still wins, followed by its queue's `TASK_TIMEOUTS` entry.

`Worker` also accepts the keyword-only argument `heartbeat_file`, defaulting
to `None`. `ox_worker` passes it to `WORKER_CLASS` only when
`--heartbeat-file` is enabled. With multiple processes, each child receives
its own slot path. Existing fixed-signature constructors remain compatible
without the flag.

With `--heartbeat-file`, the constructor must accept `heartbeat_file`
explicitly or through `**kwargs`, and pass it to `Worker.__init__()`.
A constructor whose signature cannot accept the keyword is refused before
construction with exit code 1 and a one-line `CommandError`, without a
traceback. With multiple processes, the supervisor performs this check
before starting any children.

A constructor that accepts the keyword but does not pass it on is refused
after construction, before the worker loop runs, with exit code 1 and a
one-line `CommandError`. With multiple processes, this check runs in each
child. The supervisor restarts those children as for other crashes, and
the missing slot files keep the heartbeat probe failing.

Heartbeat updates belong to the base worker's poll and drain loops.
A custom worker that replaces `run()` without calling the base loop does
not get those updates merely by accepting `heartbeat_file`.

## ox_prune

Finished task rows stay in the table until pruned; the queue table doubles
as the result store, and django-ox does not guess at your retention
needs. Run `ox_prune` on your own schedule (cron, a systemd timer, or the
`django_ox.maintenance.prune` task in `SCHEDULES`; the
[Production](production.md#pruning-on-a-timer) page shows the systemd unit
and the schedule entry):

```
python manage.py ox_prune --older-than 7d
```

The `django_ox.maintenance.prune` task takes `older_than`,
`include_failed`, `queue`, `dry_run` and `batch_size`, the keyword forms
of the flags of the same name. `include_failed` and `dry_run` must be
`True` or `False`; anything else raises `TypeError` before any row is
deleted. The task runs on the `default` queue when `TASKS["default"]`
accepts that name, and otherwise on the first queue in its `QUEUES`. A
`queue_name` on the schedule entry overrides that, and a queue the
schedule's backend does not accept is `django_ox.E002`.

| Flag | Default | Meaning |
| --- | --- | --- |
| `--queue` | all queues | Delete only this queue's task rows, so queues with different retention needs can be pruned separately. Same name and meaning as `ox_health --queue`. Old schedule ticks are still pruned for every schedule. |
| `--older-than` | `7d` | Minimum time since the task finished. Accepts `7d`, `24h`, `90m`, `45s`, or a plain number of seconds. |
| `--include-failed` | off | Also delete FAILED and LOST rows. By default they are kept, because they hold the per-attempt tracebacks and can be retried. |
| `--batch-size` | `1000` | Rows per DELETE statement, so pruning a large table never takes a long lock or builds a giant IN clause. Must be at least 1. |
| `--dry-run` | off | Report how many rows would be deleted without deleting any. |
| `--format` | `text` | `json` prints one object on stdout; warnings stay on stderr. Ordinary keys: `queue`, `cutoff`, `statuses`, `task_rows`, `tick_rows`, `dry_run`, `unreadable_tick_rows`, `anchor_tick_rows`, `unreadable_ticks`. `queue` is `null` without `--queue`; `cutoff` is ISO 8601; `statuses` is a list. `unreadable_ticks` lists at most 100 `{pk, schedule_name, reason}` entries; counts cover all encountered unreadable rows, not a census. Purge keys: `purge_unreadable_ticks`, `schedule_keys`, `tick_pks`, `tick_rows`, `unreadable_ticks`, `kept_ticks`, `missing_tick_pks`, `dry_run`. Database errors during deletion still print committed-batch results before non-zero exit. |
| `--database` | the alias `OxTask` writes to | Database alias to prune. The rows it reads and the rows it deletes are on that one alias. |
| `--purge-unreadable-ticks` | off | Remove unreadable ticks targeted by `--schedule-key` or `--tick-pk`; a target is required. No schedule or task rows are removed. MySQL key matching follows the tick table's collation. Cannot combine with `--queue`, `--older-than` or `--include-failed`; `--batch-size`, `--database`, `--format` and `--dry-run` remain available. Stop affected dispatchers first. Preview with `--dry-run`, which lists rows without deleting them. |
| `--schedule-key KEY` | none | With `--purge-unreadable-ticks`, select unreadable ticks by settings schedule name or `db:<pk>` for a stored schedule. Repeatable. MySQL uses the tick table's collation, possibly matching case, accent or trailing-space variants. Inspect `--dry-run`, or target individual rows with `--tick-pk`. PostgreSQL and SQLite match exactly. |
| `--tick-pk PK` | none | With `--purge-unreadable-ticks`, target one tick by primary key. Repeatable. Use this when the schedule key cannot be read, including SQLite bytes. Readable rows are kept and reported. Missing or out-of-range keys report `No tick row N.` without preventing removal of other targets. |

Only SUCCESSFUL and DISCARDED task rows past the `finished_at` cutoff are deleted, plus FAILED and LOST rows with `--include-failed`. READY, WAITING and RUNNING rows are never touched. Ordinary tick pruning uses the same cutoff but preserves every unreadable tick and each schedule's newest readable tick, whatever its age. A tick that becomes newest during pruning is also preserved.

This rule also preserves history for schedules removed from settings. Such rows are harmless; removing their history by hand is possible but can affect recovery. Preserved unreadable ticks produce warnings without failing ordinary pruning or `--dry-run`; database failures still exit non-zero. Warnings identify the first 100 encountered rows by primary key, key and reason. Counts describe encountered rows, not a complete census. See [Recurring tasks](recurring-tasks.md#missed-ticks).

To remove unreadable ticks, stop the workers that dispatch the affected schedules. Preview with `ox_prune --purge-unreadable-ticks --schedule-key KEY --dry-run`, or use `--tick-pk PK` if the key cannot be read. Check the listed rows and the tasks those ticks recorded. Run the same command without `--dry-run`, then restart the workers. Removing history can repeat a tick or cause re-anchoring that skips the next tick. Tick deletion uses the command's own `DELETE` and sends no delete signals.

`--queue` narrows the task rows, not the tick log. A run for one queue
prunes every schedule's old ticks at its own cutoff, so when queues are
pruned separately, the shortest `--older-than` decides how much tick
history stays.

`ox_prune` deletes task rows one batch at a time, and each batch commits by
itself. It checks each batch again under a lock before it deletes it, and it
takes those locks in primary key order. A batch that hits a deadlock or a
serialization failure runs again in a new transaction, three attempts in all.
If it still fails, `ox_prune` stops and exits non-zero. The batches it deleted
before that stay deleted. Run it again and it deletes the rest. Called inside
a transaction of your own, it doesn't retry, and the error reaches you.

Without a delete receiver, rows are deleted without their metadata being
read. A `pre_delete` or `post_delete` receiver for task rows, or for every
model, makes each batch load whole first, metadata included. With batches
of 1,000 rows, each holding 63 KB of structured metadata, the command's
Python heap peaked at about 330 MB. Each value held a list of 880 small
dicts. With `--batch-size 100` it peaked at 33 MB, so lower the batch size
when rows carry large metadata.

## ox_health

Use database checks for dependency monitoring and fleet alerting, and
`--heartbeat-file` for local controlling-loop liveness. The command exits 0
when every enabled check passes, non-zero with a one-line reason otherwise.
With no flags it verifies only that the database answers.

```
python manage.py ox_health --max-backlog 1000 --max-age 600
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `--queue` | all queues | Restrict the database checks to one queue. |
| `--format` | `text` | `json` prints one object on stdout instead of the `OK:` line, on success and failure. In database mode its fields are `ok`, `queue`, `backlog`, `oldest_age_seconds`, `last_claim_age_seconds`, `unknown_task_paths` and `problems`. `queue` is `null` when no `--queue` is given. `unknown_task_paths` is `null` unless `--task-paths` ran; then it lists each failing path as `{"task_path": ..., "rows": N, "error": "ModuleNotFoundError"}`. The figures are `null` when there is nothing to measure or the check could not run, as with an unreachable database or an invalid threshold. File mode uses the [heartbeat JSON object](monitoring.md#file-mode-json). The exit status is unchanged. |
| `--max-backlog` | off | Fail when more than this many READY tasks are eligible to run. Tasks deferred to a future `run_after` do not count. |
| `--max-age` | off | Fail when a READY task has been eligible to run for longer than this. Accepts `7d`, `24h`, `90m`, `45s`, or a plain number of seconds. |
| `--worker-timeout` | off | Fail when no worker has claimed a task within this long, or no claim was ever recorded. Accepts `7d`, `24h`, `90m`, `45s`, or a plain number of seconds. Measures fleet claim activity, not per-worker liveness. |
| `--task-paths` | off | Fail when a READY or WAITING row's `task_path` no longer imports to a django.tasks Task, the rule a worker applies before running it. Reports each failing path with its row count and exception class, and exits 1. RUNNING and finished rows are not checked. One grouped query, then one import per distinct path; importing runs the task modules' import side effects, as worker startup does. Under MySQL's case-insensitive collations, paths that differ only in letter case are grouped as one and checked under one spelling, so after a rename that changes only letter case, rows left under the old spelling can go unreported while rows under the new one are queued. The `OK:` line then ends with `task_paths=N`, the number of distinct paths checked. See [renaming a task](production.md#renaming-a-task). |
| `--database` | the alias `OxTask` writes to | Database alias to check. The figures come from that alias, so the check reports the queue your workers are running. |
| `--heartbeat-file PATH` | off | Check the local file set written by `ox_worker --heartbeat-file PATH`, instead of the database. Reads metadata only, runs no system or migration checks, opens no database connection and constructs no task backend. Cannot be combined with `--database`, `--queue`, `--max-backlog`, `--max-age`, `--worker-timeout` or `--task-paths`. |
| `--max-heartbeat-age SECONDS` | `60` | Maximum heartbeat age, inclusive. Accepts `7d`, `24h`, `90m`, `45s`, or a plain number of seconds, including fractions. Must be finite and strictly positive. Requires `--heartbeat-file`. |
| `--processes N` | `1` | Expected worker process count; must match the worker's `--processes`. At 1, check `PATH`. Above 1, require `PATH.supervisor` and every slot file from `PATH.0` through `PATH.(N-1)` to pass. Must be an integer of at least 1. Requires `--heartbeat-file`. |

File mode does not need `--skip-checks`. The command makes no database
calls, but project startup, including `AppConfig.ready()`, must also avoid
database access for a probe to survive a database outage. Database mode
keeps its alias-scoped checks and `--skip-checks` behavior.

An empty heartbeat path, a refused flag combination, a zero or negative
plain number of seconds for the maximum age, or a process count below 1
exits 1. A signed duration with a suffix, such as
`--max-heartbeat-age=-5s`, is an argparse error and exits 2 instead.
Non-finite or malformed durations and non-integer process counts are
argparse errors and exit 2. See
[heartbeat option validation](monitoring.md#options-and-refusals) for the
option rules.

The exit-1 refusal diagnostics are:

| Condition | Diagnostic |
| --- | --- |
| Empty heartbeat path | `CommandError: --heartbeat-file needs a path.` |
| Zero or negative plain number of seconds | `CommandError: --max-heartbeat-age must be a positive number of seconds.` |
| Process count below 1 | `CommandError: --processes must be at least 1.` |
| `--max-heartbeat-age` without `--heartbeat-file` | `CommandError: --max-heartbeat-age needs --heartbeat-file.` |
| `--processes` without `--heartbeat-file` | `CommandError: --processes needs --heartbeat-file.` |

Combining file mode with database or queue flags reports, for example:

```
CommandError: --heartbeat-file checks files, not the database, so it cannot be combined with --queue, --worker-timeout; run those checks as a separate ox_health.
```

The message lists every conflicting flag given, comma-separated, in this
order: `--database`, `--queue`, `--max-backlog`, `--max-age`,
`--worker-timeout`, `--task-paths`.

Check semantics, probe examples, and guidance on which check fits which
alert are on the
[Monitoring](monitoring.md#health-checks-ox_health) page.

## ox_retry

`ox_retry` is provisional, as [API stability](stability.md#public-api)
lists. It retries one or more failed or lost tasks by primary key:

```
python manage.py ox_retry 550e8400-e29b-41d4-a716-446655440000
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `--queue` | all queues | Restrict retry to tasks on this queue. Tasks on other queues are skipped. |
| `--dry-run` | off | Report how many tasks are eligible without retrying any. |
| `--format` | `text` | Output format. `json` prints execution counts (`changed`, `skipped`) or preview counts (`eligible`, `skipped`, `dry_run: true`) on stdout. |

Accepts one or more positional task IDs separated by whitespace. Execution delegates directly to `django_ox.actions.retry_many`, preserving attempts, advancing `lease_epoch`, and resetting task state to READY on the database alias `OxTask` writes to.

A LOST task's last worker can still be alive somewhere. The higher lease number stops that worker writing anything over the retry. It does not stop the body that worker is running, so retrying such a task can run its body a second time. Make the body idempotent, as for any at-least-once task. See [Retrying and discarding](monitoring.md#retrying-and-discarding).

## ox_discard

`ox_discard` is provisional, as [API stability](stability.md#public-api)
lists. It discards one or more tasks without running them:

```
python manage.py ox_discard 550e8400-e29b-41d4-a716-446655440000
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `--queue` | all queues | Restrict discard to tasks on this queue. Tasks on other queues are skipped. |
| `--dry-run` | off | Report how many tasks are eligible without discarding any. |
| `--format` | `text` | Output format. `json` prints execution counts (`changed`, `skipped`) or preview counts (`eligible`, `skipped`, `dry_run: true`) on stdout. |

Accepts one or more positional task IDs separated by whitespace. Execution delegates directly to `django_ox.actions.discard_many`, closing READY, WAITING, FAILED, or LOST tasks without sending task signals.

## `oxpull` options

The optional `oxpull` app requires Django 6.0+. Add it to `INSTALLED_APPS`, run migrations, and use `oxpull.backend.OxpullBackend` for each alias that needs its features.

These settings belong in the alias's `OPTIONS`:

| Key | Default | Meaning |
| --- | --- | --- |
| `UNIQUE_TASKS` | `[]` | A list or tuple of dotted task-path strings. Each entry has the same effect as decorating that task with `@unique`. Uniqueness is scoped to the backend alias. |
| `RATE_LIMITS` | `{}` | A dictionary of named admission limits. Each name identifies a shared window across every backend that configures it. See the validation rules below. |
| `RATE_REFRESH_INTERVAL` | `0.25` | Seconds between a worker's refresh reads of the rate-limit window rows and its concurrency-limit counts. Accepts a finite, non-negative `int` or `float`, but not a boolean. |
| `CONCURRENCY_LIMITS` | `{}` | A dictionary of named concurrency limits. Each caps how many covered tasks are RUNNING at once. The name is a settings key and is never stored. See the validation rules below. This option is provisional. |
| `WORKFLOWS` | `False` | Enables workflows. Accepts only `True` or `False`. This option is provisional. |

A `RATE_LIMITS` name must be non-empty and at most 128 characters. Two names that differ only by case are refused.

Each limit's value is a dictionary containing only `limit`, `per`, `tasks` and `queues`:

- `limit` is a whole number of admissions per window, at least 0. A boolean is not accepted.
- `per` is a whole number of seconds, at least 1, or a `timedelta` of at least one second. Sub-second periods are refused.
- `tasks` is a list of dotted task-path strings.
- `queues` is a list of queue names accepted by the backend.
- At least one of `tasks` and `queues` is required.

A `CONCURRENCY_LIMITS` name must be non-empty. It is a settings key and is never stored, so two names that differ only by case are two limits, and there is no length cap.

Each limit's value is a dictionary containing only `max`, `tasks` and `queues`:

- `max` is a whole number of RUNNING tasks, at least 0. A boolean or a float is not accepted.
- `tasks` is a list of dotted task-path strings.
- `queues` is a list of queue names accepted by the backend.
- At least one of `tasks` and `queues` is required.

`OxpullWorker` refuses a malformed `CONCURRENCY_LIMITS` when it is constructed, so one stops `ox_worker --skip-checks` as well. A `tasks` entry that is not a task (`oxpull.E010`) and limits on an alias whose worker is not `OxpullWorker` (`oxpull.E011`) are caught only by the system checks: under `--skip-checks` the first starts a worker whose limit covers nothing under that path, and the second starts a worker that applies no limit.

Rate limits, concurrency limits and workflows require `OPTIONS["WORKER_CLASS"] = "oxpull.worker.OxpullWorker"`. Rate limits also require `RATE_LIMITS`; concurrency limits also require `CONCURRENCY_LIMITS`; workflows also require `WORKFLOWS = True`.

Batches and workflows need their respective reconciler schedules. Each reconciler must have a working scheduling path and an accepted queue. Creating a batch without its reconciler schedule is refused; creating or sealing a workflow without its reconciler schedule is also refused.

The `django_ox` and `oxpull` tables must share one database. A split router raises `ImproperlyConfigured` when the backend is constructed.

See [Optional features](features/index.md) for feature-specific setup.

## System checks

`manage.py check` validates the setup:

### `oxpull` checks

The optional app provides these 19 checks:

- **`oxpull.E001`**: `oxpull` is not in `INSTALLED_APPS`. Add the app and run migrations.
- **`oxpull.E002`**: A configured unique-task entry cannot be imported or is not a `Task`. Correct the dotted task path.
- **`oxpull.E003`**: The backend alias is absent from `TASKS`. Construct the backend through the `TASKS` setting.
- **`oxpull.E004`**: The router splits `django_ox` and `oxpull` after backend construction. Route their tables to one database. A split present at construction raises `ImproperlyConfigured` before this check can run.
- **`oxpull.E005`**: `RATE_LIMITS` or `RATE_REFRESH_INTERVAL` is invalid, or a configured rate-limit task entry is not a `Task`. Correct the option or task path.
- **`oxpull.E006`**: Rate limits are configured without a worker that applies them, or `WORKER_CLASS` cannot be resolved. Configure a resolving worker class that applies the rate-limit gate, normally `oxpull.worker.OxpullWorker`.
- **`oxpull.E007`**: `WORKFLOWS` is not a boolean, or workflows are enabled without a resolving worker class that applies the workflow gate. Use `True` or `False` and configure `oxpull.worker.OxpullWorker` when enabling workflows.
- **`oxpull.E008`**: A reconciler is exposed through `SCHEDULABLE_TASKS`, but no backend reading schedule rows accepts its queue and no `SCHEDULES` entry names it. Add a `SCHEDULES` entry for the reconciler, or read schedule rows on a django-ox backend whose `QUEUES` include its queue.
- **`oxpull.E009`**: On MySQL, the relevant table collations do not match. Correct the collation mismatch reported by the database check.
- **`oxpull.E010`**: `CONCURRENCY_LIMITS` is malformed, or a configured concurrency-limit task entry is not a `Task`. Correct the option or task path.
- **`oxpull.E011`**: Concurrency limits are configured, but the alias's worker is not `oxpull.worker.OxpullWorker` or a subclass, or `WORKER_CLASS` is not a worker. Without that worker every limit would be ignored silently. Configure `oxpull.worker.OxpullWorker`.
- **`oxpull.W001`**: A scheduled task is also unique. It can coalesce with a pending manual enqueue, and the tick may record against that task. Remove `@unique` or the `UNIQUE_TASKS` entry from the scheduled task if that behavior is not intended. Schedules already deduplicate once per tick.
- **`oxpull.W002`**: The batch reconciler has no configured schedule. Configure its schedule before creating batches.
- **`oxpull.W003`**: Workflows are enabled without a workflow reconciler schedule. Configure the schedule; `workflows.create()` and `Workflow.seal()` refuse until one exists.
- **`oxpull.W004`**: Backends configure different admission limits under the same limit name. Align their definitions.
- **`oxpull.W005`**: Backends configure different periods under the same limit name. Align their definitions.
- **`oxpull.W006`**: Rate-limit names differ only by case or accents. Use names that remain distinct under the database's comparison rules.
- **`oxpull.W007`**: WAITING workflow nodes exist, but no backend in `TASKS` declares `OPTIONS["WORKFLOWS"]`. Restore the workflow configuration or follow the documented shutdown procedure.
- **`oxpull.W008`**: Concurrency limits on two backends cover the same task path or the same queue and are not declared alike: the `max` differs, or the `tasks` or `queues` do. Reported once for the installation. Each backend's workers count the rows their own limit covers and stop at their own `max`. With the same coverage they allow up to the larger `max`; with coverage that differs, the rows one limit covers can reach the sum of both. Declare the limit with the same `max`, `tasks` and `queues` on both backends, or only on the backend whose queues carry those tasks.

### django_ox checks

- `django_ox.E001`: `django_ox` is missing from `INSTALLED_APPS`. The app
  itself registers these checks with Django, so a project that also lacks
  any other import of `django.tasks` gets no `E001` from `manage.py check`;
  the reliable symptom is `Unknown command: 'ox_worker'`, because the
  command ships with the app.
- `django_ox.E002`: a `SCHEDULES` entry is invalid (task path does not
  import, cron expression does not parse or can never fire, arguments not
  JSON-serializable, bad queue name or priority). JSON serialization does
  not establish database acceptance. For example, `float("inf")` passes
  this check but is rejected at enqueue by PostgreSQL, MySQL and SQLite.
- `django_ox.E003`: the same schedule name is defined on more than one
  backend; schedule names must be unique across backends.
- `django_ox.E004`: `TASK_TIMEOUT`, a `TASK_TIMEOUTS` value or
  `TASK_TIMEOUT_GRACE` is not a positive, finite number of seconds, at most
  a thousand years (the first two may also be `None`, which means no limit;
  `float("inf")` does not), or `TASK_TIMEOUTS` is not a mapping keyed by
  queue name. Every bad value is reported in one run.
- `django_ox.E005`: a `TASK_TIMEOUTS` key names a queue that is not in
  `QUEUES`, so the entry would never apply.
- `django_ox.E006`: `SCHEDULE_SOURCE` does not name a class that can be
  built and answers `schedules()`. Without this a worker would start,
  dispatch nothing and report nothing.
- `django_ox.E007`: a `SCHEDULABLE_TASKS` entry is invalid (task or form
  path does not import, the form is not an `ArgsForm`, unknown keys, or a
  key already registered for a different task).
- `django_ox.E009` / `django_ox.W002`: two configured schedule names differ
  only by case. The tick log decides identity with its column's collation, so
  on a case-insensitive one, MySQL's default among them, the two share a key:
  their ticks collide and one schedule stops running. Refused on MySQL,
  reported as a warning elsewhere, because the same settings deployed against
  MySQL would starve one of the two.
- `django_ox.W001`: `USE_TZ` is off and `TIME_ZONE` puts the clock back once
  a year. Tick times are stored against the wall clock, so the repeated hour
  has one label for two instants: an interval schedule loses about half its
  runs for the length of it, and a cron schedule inside it fires once rather
  than twice. Set `USE_TZ = True`, or a zone with no transition.
- `django_ox.E008`: a database router sends the django-ox models to more
  than one database. A task row and its schedule tick row are written in one
  transaction, which is what makes a due tick enqueue once, so they have to
  live on the same database. Route the `django_ox` app to a single one; it
  need not be the default.
- `django_ox.E010`: `LOCK_TIMEOUT`, `BACKOFF_INITIAL` and `BACKOFF_MAX` must
  each be a positive, finite number of seconds, at most 31557600000
  seconds, a thousand years. Strings and bools are rejected.
- `django_ox.E011`: `MAX_ATTEMPTS` cannot be converted by `int()`, converts
  to a negative budget, or exceeds the write database's storage ceiling.
  These values could not be used successfully under the supported database
  settings. The ceilings are 32767 on PostgreSQL, 65535 on MySQL in strict
  mode, and 9223372036854775807 on SQLite.
- `django_ox.E012`: `METADATA_MAX_BYTES` is not an integer from 1 to
  16777216, or is a bool. Every enqueue on that backend and worker startup
  raise `ImproperlyConfigured` with the same message. Remove the option to
  use the default of 65536. This check is provisional, with
  [task metadata](#task-metadata).
- `django_ox.W003`: `BACKOFF_INITIAL` and `BACKOFF_MAX` are both set to valid
  numbers and the initial delay is above the cap. Every retry using the
  worker's exponential backoff then waits `BACKOFF_MAX`, so the configured
  first delay never takes effect. The configuration still runs; lower the
  initial delay or raise the cap.
- `django_ox.W004`: `MAX_ATTEMPTS` uses a deprecated value that remains
  accepted: a numeric string, float or bool converted by `int()`, zero, or
  a value above 32767 that the write database can store. Set it to an
  integer from 1 to 32767 that is not a bool. Strict enforcement is no
  earlier than the next major release.

For `MAX_ATTEMPTS`, compatibility conversions retain their existing
behaviour. For example, `"3"` and `3.7` give a budget of 3. A budget of 0
gives each task one attempt: a success is SUCCESSFUL and a failure is FAILED.
Above 32767, the ceiling comes from the database your router uses to write
`OxTask`. Other database vendors have no known ceiling for this check, so
values above 32767 produce `W004`, not `E011`. The MySQL ceiling assumes the
strict mode Django recommends; non-strict mode can clamp values instead.

`W004` is a system-check warning, not a runtime `DeprecationWarning`.
`manage.py check` succeeds with the warning, and `ox_worker` prints it and
starts. A process that skips checks gets no warning.

Backend construction stores the configured `MAX_ATTEMPTS` value. Validation
runs during system checks and on every read of `OxBackend.max_attempts`.
Reading `OxBackend.max_attempts`, enqueueing any task on that backend, or
constructing a worker raises `ImproperlyConfigured` for an `E011` value. A
task's own budget does not bypass an invalid backend default.

At startup, the worker validates schedules, the schedule source,
`TASK_TIMEOUT`, `TASK_TIMEOUTS`, `TASK_TIMEOUT_GRACE`, `MAX_ATTEMPTS` and
the effective `BACKOFF_INITIAL` and `BACKOFF_MAX` values, including with
`ox_worker --skip-checks`. Invalid values in this set stop startup.
`METADATA_MAX_BYTES` is validated there too.
`LOCK_TIMEOUT` validation runs through the `django_ox.E010` system check.
Database acceptance of a schedule's arguments is determined at dispatch.
A schedule-scoped failure is logged as `schedule_dispatch_error`, and the
worker continues to later schedules if rollback succeeds and the same
connection remains usable.

Invalid per-task policy fields raise the framework's `InvalidTask`
(`InvalidTaskError` on the backport) when the task is built, normally at
import. They are not system-check messages. Valid task overrides and valid
test-backend configurations add no system-check warning. Invalid task
metadata raises the same exception when the task is built or enqueued.

## Read replicas

Under a router that sends reads to a replica, django-ox reads its own rows
on the alias it writes them to. That covers `django_ox.stats`, the metrics
renderings and the endpoint, `django_ox.actions`, `get_result()`,
`enqueue()` and `enqueue_many()`, the worker, the reaper, the stored
schedules, and both admins. A replica is behind by design, and each of
those reads is a read of something just written.

The admin has no way out of that. Every page reads the primary, and no
setting changes it, because the admin writes back what it read. A change
form submits every field, including the ones nobody edited, so a form
built from a replica overwrites newer values on the primary. Nothing
raises and nothing is logged. Expect the admin's read load on the database
your workers use.

What you can point at a replica is what you ask for by name. `stats`,
`collect()`, both metrics renderings and the metrics view take `using`:

```python
path("ox/metrics", metrics, {"using": "replica"})  # scrape a replica
```

A replica that is behind reports the queue as it was, which is the trade.
Your own queries are untouched: a router you wrote still sends your reads
of the task table where you send them.

### Two things django-ox cannot pin for you

**Your own `ModelAdmin` with a foreign key to `OxTask` or `OxSchedule`.**
Django builds that field from `db_for_read` twice: once for the choices
the select offers, and again when the model validates what was posted. On
a lagging replica the select offers no row the replica has not seen.
Pinning the form field alone does not help: the second check still reads
the replica. If your project has such a field, have your router
answer the write alias for django-ox's models. django-ox reads its own
rows there anyway, so nothing else moves.

**`ox_worker --database`.** The flag is not checked against the router. A
worker pointed at another alias takes its tasks from that alias, while
the admin, `stats` and `ox_health` without the flag read the router's
alias. Schedule dispatch uses two aliases. The worker records each tick
on its own alias, and the task is enqueued on the alias the router sends
django-ox's writes to. When the two are one alias, tick and task commit
in one transaction. When the worker's alias is a different database, the
task commits and its tick does not. The worker then enqueues every due
settings schedule again on each dispatch pass, about once a second at
the default polling interval, and the task body runs each time. Run such
a worker under settings that give its backend no `SCHEDULES`, and keep
stored schedules off its database, or have the router, in that worker's
process, send django-ox's writes to the worker's alias. On PostgreSQL
and MySQL, a worker on a second alias for the router's own database
fires settings schedules once per tick, with the task and its tick
committed separately. Stored schedules fail to dispatch there.
`django_ox.E008` constrains routers, not this flag. Leave it unset
unless you mean it.
