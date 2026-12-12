# For AI assistants

Run Django background tasks in the database your project already uses:
transactional enqueue, retries, dead-worker recovery, recurring schedules
and monitoring, without a separate broker.

Exact steps for setting up django-ox in an existing Django project, the
facts to get right while doing it, and how to prove it works.

## Set up django-ox in this project

Requires Python 3.12+ and Django 5.2+. The optional `oxpull` app requires Django 6.0+. Check before installing:

```
python -c "import django, sys; print(django.__version__, sys.version.split()[0])"
```

Django 6.0 and later ship the Tasks framework in core. On Django 5.2 LTS it
comes from the `django-tasks` backport, so install the `backport` extra there.

Install:

```
pip install django-ox
```

or, with uv:

```
uv add django-ox
```

On Django 5.2 LTS:

```
pip install "django-ox[backport]"
```

or, with uv:

```
uv add "django-ox[backport]"
```

Edit `settings.py`:

```python
INSTALLED_APPS = [
    # ...
    "django_ox",
]

TASKS = {
    "default": {
        "BACKEND": "django_ox.backend.OxBackend",
    }
}
```

Create the table:

```
python manage.py migrate django_ox
```

Verify. The expected output is the second line:

```
python manage.py ox_health
OK: backlog=0 oldest_age=none last_claim_age=none
```

`manage.py check` reports schedule and backend policy errors through `django_ox.E002` to `E005`, `E010` and `E011`, and warnings through `django_ox.W003` and `django_ox.W004`, before deployment. Database acceptance of schedule arguments is determined at dispatch. Alert on `schedule_dispatch_error`, `schedule_dispatch_failed` and `schedule_tick_unreadable`. For stored schedules, also alert on `schedule_row_skipped`, `schedule_source_unavailable` and `schedule_boundary_heal_failed`. Review `django_ox.W003` and `django_ox.W004` warnings too; `W004` asks for a non-bool integer from 1 to 32767 while retaining compatible legacy values.

Invalid per-task fields raise `InvalidTask` (`InvalidTaskError` on the
backport) when the task is built, normally at import. They do not appear
as system-check messages.

Start a worker in its own process, next to the web server, under the same
supervisor:

```
python manage.py ox_worker
```

Settings with every option named, for when the defaults need changing:

```python
TASKS = {
    "default": {
        "BACKEND": "django_ox.backend.OxBackend",
        "QUEUES": ["default"],  # [] allows any queue name
        "OPTIONS": {
            "MAX_ATTEMPTS": 3,  # claims per task before FAILED
            "LOCK_TIMEOUT": 300,  # seconds a worker may stop renewing its lease
            "BACKOFF_INITIAL": 5,  # first retry delay, seconds; doubles each attempt
            "BACKOFF_MAX": 600,  # retry delay ceiling, seconds
            "TASK_TIMEOUT": None,  # seconds one attempt may run; None means no backend-wide limit; queue and task timeouts still apply
            "TASK_TIMEOUTS": {},  # per-queue values, {"queue": seconds}
            "TASK_TIMEOUT_GRACE": 30,  # seconds a timed-out thread gets to stop
            "SCHEDULES": {},  # recurring tasks, see Recurring tasks
        },
    }
}
```

## Enable the optional app

The `oxpull` app is included in django-ox and requires Django 6.0+. Add `"oxpull"` to `INSTALLED_APPS`, run migrations, and set the relevant alias's `BACKEND` to `"oxpull.backend.OxpullBackend"`.

Unique tasks use `@unique` or `OPTIONS["UNIQUE_TASKS"]`. Batches require a reconciler schedule.

For rate limits or workflows, set that alias's `OPTIONS["WORKER_CLASS"]` to `"oxpull.worker.OxpullWorker"`. Rate limits also need `OPTIONS["RATE_LIMITS"]`. Workflows also need `OPTIONS["WORKFLOWS"] = True` and a reconciler schedule.

Follow the [feature setup](features/index.md) and the relevant feature page. Do not treat the backend or worker setting alone as complete configuration.

## Upgrade to 1.9.0

django-ox now includes the optional `oxpull` app under BSD-3-Clause:
unique tasks, batches, rate limiting and provisional workflows, all
free and open source. No separate `oxpull` installation is needed.

Before rolling out the upgrade:

- **Check the optional app's Django requirement.** It requires Django
  6.0+. Enabling it or importing its runtime entry points on Django 5.2
  raises `ImproperlyConfigured`. django-ox still supports Django 5.2
  through `django-tasks`; projects not enabling the app do not load it.
  Follow the [feature setup](features/index.md), including worker,
  option and reconciler requirements.
- **Existing django-ox users need no database migration for this
  upgrade.** The optional app includes its five migrations.
- **Handle earlier `oxpull` installations before upgrading django-ox.**
  Stop affected processes and back up the database. Uninstall the
  earlier distribution, upgrade django-ox, run migrations and restart.
  Do not uninstall the earlier distribution after installing django-ox
  1.9.0 as standalone cleanup: its uninstall record can delete files
  now supplied by django-ox. If installed in the wrong order, remove
  any remaining earlier distribution and force-reinstall django-ox.
  Follow the [complete sequence and repair commands][earlier-installs].
- **Apply the Low-severity schedule permission fix.** Versions 1.2.0
  through 1.8.0 are affected by [GHSA-mw49-53pm-wrvf][permission-advisory].
  Access requires an application exposing `update_schedule` with
  `user=`, or authenticated staff with schedule admin model permissions.
  These paths do not give ordinary anonymous users schedule access.
- **Upgrade workers and application processes.** With `user=`,
  `update_schedule` authorizes the stored row under lock before changes,
  then the validated result before writing. Changes or deletion with
  unreadable or unregistered stored keys require an active superuser.
  The admin applies this rule to pages, actions and both delete routes.
  Review write API access and schedule model permissions.
- **Check stored values before deployment.** psycopg2 and mysqlclient
  users must run the boundary and tick-history checks in the
  [changelog's Compatibility section](changelog.md). PostgreSQL infinite
  timestamps and MySQL zero dates now cause skips with those drivers.
  Rolling back can run unchanged rows again; it does not repair them.
- **Review recovery and operational changes.** Catch
  `django_ox.exceptions.StoredValueUnreadable` for unreadable-row
  updates. Pausing does not repair stored values. Ordinary `ox_prune`
  keeps unreadable ticks; targeted purging needs a dry run and stopped
  workers dispatching the affected schedules. Follow the changelog's
  procedure before removing history.
- **Check logs after upgrading.** Resolve `schedule_row_skipped`,
  `schedule_tick_unreadable` and `schedule_dispatch_failed` conditions.
  Unexpected dispatch exceptions are retried on the next pass.
  `ox_worker --batch` does not exit while dispatch remains broken, so
  batch wrappers need their own time limit. Clean termination does not
  establish successful dispatch.

Read the [1.9.0 changelog](changelog.md) for the full compatibility notes.
Settings, import paths, task data, the optional app's label, table names,
five migrations and persisted task paths are unchanged.

[earlier-installs]: https://oxpull.com/django-ox/migrating/#earlier-oxpull-installs
[permission-advisory]: https://github.com/oxpull/django-ox/security/advisories/GHSA-mw49-53pm-wrvf

## Upgrade to 1.8.0

Create many stored schedules in one all-or-nothing call, or bring schedules
across from django-celery-beat's database scheduler tables with the rebuilt
importer.

Before rolling out the upgrade:

- **No new database migration is required for 1.8.0.** New installations
  still run the setup migration above.
- **Upgrade affected installations for GHSA-gq8r-4ccg-vxcr.** This medium
  severity advisory affects versions 1.2.0 through 1.7.0 and is fixed in
  1.8.0. Invalid stored schedule rows are now skipped and logged.
  Other schedules and queued tasks keep running.
- **For Django's PostgreSQL pool, use `psycopg_pool` 3.3.0 or later;
  3.3.3 is recommended.** Review the pool-drain fix's WARNING event
  `connection_pool_cannot_drain` in worker logs.
- **Re-check previously imported schedules.** If you applied output from
  the importer in 1.2.0 through 1.7.0, re-check crontabs restricting both
  day fields or using timezones other than Django's `TIME_ZONE`.
- **Review shared-Worker MySQL use.** 1.8.0 fixes lease renewal when one
  caller runs `run_once()` inside its own atomic block. The defect was in
  1.7.0 and could let other tasks lose their leases and run twice.
  PostgreSQL, plain `run_once()` calls outside atomic blocks, and separate
  Workers were unaffected.

Earlier security history also matters when upgrading an older pin:
the high severity advisory GHSA-27v7-5cxc-wf63 affects 1.2.0 through
1.4.x and was fixed in 1.5.0. The project found both advisories in its own
review and disclosed each within an hour of the release that fixed it.

Read the [1.8.0 changelog](changelog.md),
[GitHub release notes](https://github.com/oxpull/django-ox/releases/tag/v1.8.0),
[1.8.0 security advisory](https://github.com/oxpull/django-ox/security/advisories/GHSA-gq8r-4ccg-vxcr)
and [earlier security advisory](https://github.com/oxpull/django-ox/security/advisories/GHSA-27v7-5cxc-wf63).

## Facts to get right

- `QUEUES` sits beside `OPTIONS`. Inside `OPTIONS` it is ignored without
  warning; the symptom is `InvalidTask: Queue 'X' is not valid for backend.`
- Tasks use the Tasks-framework API. Import `task` from `django.tasks` on
  Django 6.0+, or `django_tasks` on 5.2 LTS, decorate with `@task`, and call
  `.enqueue(...)`. No django-ox import is needed for declarations.
  With `OxBackend`, Django 6.1 and Django 5.2 with django-tasks 0.12+ also
  accept provisional `max_attempts`, `backoff` and `timeout` keyword
  arguments. Django 6.0 rejects those arguments at import but supports
  bare `@task`.
  Stock framework test backends reject the extra fields on fresh import.
  Use `django_ox.testing.ImmediateBackend` or `DummyBackend` for backend
  substitution. Keep `OxBackend` and use the public, provisional
  `django_ox.testing.run_tasks()` helper to test queued execution.
- The worker imports a task by its dotted path, so the module must be
  importable in the worker process. The worker runs the same code as the
  producer. Nothing is registered and there is no autodiscovery. `async def`
  tasks run.
- Priority and deferral are Django API: `task.using(priority=N)` with N from
  -100 to 100, higher first, and `task.using(run_after=...)` with a timedelta
  or datetime.
- Tasks run only while `ox_worker` is running. It is a separate process.
- SIGTERM and SIGINT request a drain, followed by exit 0. A main loop
  hung in a database call cannot begin draining until that call returns.
  A second signal forces exit 130; a process that cannot act on signals
  needs SIGKILL.
- `enqueue()` is one INSERT on the database the router sends `OxTask` to,
  `default` unless you wrote a router. Two things make the commit joint. The
  first is a `transaction.atomic()` opened on that database, because a bare
  `atomic()` opens on `default`. The second is the caller's own rows written
  there too. With both, the task and those rows commit or roll back together,
  and the task is visible to workers only after commit. Do not add
  `transaction.on_commit()` around it. Rows written on another connection
  give two transactions.
- Many calls of one task go through `django_ox.bulk.enqueue_many(task,
  [(args, kwargs), ...])`: at most 1,000 rows per INSERT, one transaction,
  results in input order. Set queue, priority and `run_after` once with
  `.using(...)`.
- Execution is at-least-once. Write tasks to be safe to run twice: guard on
  state already in the database. Do not guard on a flag in memory.
- The task function runs outside any transaction. Open
  `transaction.atomic()` inside the task when it needs `select_for_update()`.
- An attempt is consumed at claim time, so a worker dying mid-run uses one.
  The stored row budget decides how many claims remain. A task's backoff
  callback can choose a delay or stop retries. Otherwise the worker's
  delay after attempt n is `BACKOFF_INITIAL * 2 ** (n - 1)`, capped at
  `BACKOFF_MAX`. Callback errors fall back to that formula; valid callback
  delays are not capped.
- The worker schedules lease renewal every `LOCK_TIMEOUT / 3` seconds;
  task length is not bounded by `LOCK_TIMEOUT` while renewals succeed.
  Renewal needs a database connection. If the worker cannot refresh its
  lease for `LOCK_TIMEOUT`, the reaper can hand the task to another worker
  even while it is alive.
- With Django's PostgreSQL pool, provide at least `concurrency + 1` pooled
  connections per worker process. Add a spare pooled connection if fallback
  must work under full load. Budget up to `max_size + 2` server connections
  per process and database alias in normal operation, including any added
  spare. The 2 covers one private renewal connection and one possible
  watchdog connection. A worker whose tasks never use timeouts needs only
  the first, for `max_size + 1` in normal operation. A worker stopping with
  recovery pending opens one more private connection for its stop-time
  recovery look. Budget up to `max_size + 3` during that look, or
  `max_size + 2` if its tasks never use timeouts. An absent timeout in
  `OPTIONS` does not establish that, because tasks can declare their own.
  Account for all processes, aliases, other clients and reserved slots.
- The worker polls; `--interval` (default 1.0 s) is the idle sleep, so a task
  starts within one interval of its commit. There is no LISTEN/NOTIFY.
- Each attempt's timeout comes from the task's `timeout`, then its queue's
  `TASK_TIMEOUTS` entry, then `TASK_TIMEOUT`. A task timeout applies even on
  a queue exempted with `None`; a task cannot disable an inherited limit.
  At the deadline `TaskTimeout` is raised inside a sync task on its own
  thread; an async task is cancelled. A recorded failure follows the task's
  retry policy. A thread that has not stopped `TASK_TIMEOUT_GRACE` seconds
  later is recorded as failed and the worker exits 75 so its supervisor
  restarts it. The stuck-thread path uses the worker's backoff without
  calling user callbacks. `django_ox.remaining()` reads the seconds left
  from inside a task, including for a task-declared timeout. A coverage
  tool or a debugger may be watching a thread (a `sys.settrace` hook, or a
  `sys.monitoring` tool with events enabled). On such a thread nothing is
  raised inside a sync task. The worker logs `timeouts_backstop_only`. A
  task that returns within `TASK_TIMEOUT_GRACE` is recorded as whatever it
  did. One still running then is recorded as failed and recycles the
  worker. An async task is cancelled at the deadline either way.
- Claiming is one `UPDATE ... SKIP LOCKED ... RETURNING` statement on
  PostgreSQL. On MySQL 8+ it is `SELECT ... FOR UPDATE SKIP LOCKED`. On
  SQLite and other databases without `SKIP LOCKED` it is an atomic
  compare-and-set UPDATE.
- `--concurrency N` is a thread pool in one process. `--processes N` runs N
  such workers under one supervisor. A worker process that dies is restarted
  after one second, doubling to 30 s. More than five deaths of one slot in a
  minute stops the supervisor with exit 1. CPU-bound work wants
  `--processes N --concurrency 1`.
- Recurring tasks go in `OPTIONS["SCHEDULES"]`, with `cron` or `every`. Each
  schedule takes exactly one of the two. Every worker dispatches them; there
  is no scheduler process to start. A tick that passes while every worker is
  down is enqueued once on recovery, and older missed ticks are skipped.
- Schedules can live in the database instead, editable in the admin. Set
  `OPTIONS["SCHEDULE_SOURCE"]` to `"django_ox.stored.DatabaseScheduleSource"`.
  A row names a key registered with `@schedulable`. Import paths are not
  accepted, so admin access does not become permission to run arbitrary
  code. The decorator takes effect only when its module is imported, and
  django-ox imports each installed app's `tasks` module. Write rows with
  `django_ox.stored.create_schedule`, `create_schedules` or
  `update_schedule`; `objects.create()` skips validation and leaves the
  activation boundary stale. Retiming a stored schedule reschedules it from
  the moment of the change, and re-enabling a paused one does not replay what
  it missed.
- `django_ox.stored.create_schedules(rows, *, user=None)` is public and stable
  in 1.8.0. It returns a list of `OxSchedule` objects, or `[]` for empty input.
  Names must be unique within the input. Creation is all-or-nothing.
  One `ValidationError` lists all validation failures by row index, name,
  field and message. A non-mapping row or unsupported key raises
  `TypeError` immediately.
  Permission refusals raise a separate `PermissionDenied`, naming every
  denied row. A database refusal at the check or write raises for one row.
  A concurrent name conflict raises `IntegrityError` and rolls back the
  entire call.
  See [Writing schedules from code](stored-schedules.md#writing-schedules-from-code).
- `ox_import_beat_schedules` reads django-celery-beat's database scheduler
  tables: `PeriodicTask`, `CrontabSchedule` and `IntervalSchedule`.
  It prints code for review and application. First shipped in 1.2.0 and
  rebuilt in 1.8.0, it now prints one all-or-nothing `create_schedules` call.
  It lists each row it cannot translate with a named reason. It reads
  crontabs with Celery's grammar. Use `--beat-timezone ZONE` to supply
  beat's timezone.
  Its `--database` flag selects the alias holding the django-celery-beat
  tables, defaulting to the alias `OxSchedule` reads from.
  If you applied importer output from 1.2.0 through 1.7.0, re-check crontabs
  restricting both day fields or using non-`TIME_ZONE` zones.
  See [Coming from django-celery-beat](stored-schedules.md#coming-from-django-celery-beat)
  and [Supplying beat's timezone](stored-schedules.md#supplying-beats-timezone).
- In 1.8.0, invalid stored schedule rows are skipped and logged so other
  schedules and queued tasks keep running. This fixes
  GHSA-gq8r-4ccg-vxcr, affecting 1.2.0 through 1.7.0.
- `ox_prune --older-than 7d` deletes finished rows; FAILED rows stay unless
  `--include-failed`. READY, WAITING and RUNNING rows are never deleted.
- `django_ox.maintenance.prune` is a stable task that runs `ox_prune` with
  `--format json` and returns its counts. Its keywords `older_than`,
  `include_failed`, `queue`, `dry_run` and `batch_size` map to the flags of
  the same name. `include_failed` and `dry_run` must be `True` or `False`;
  anything else raises `TypeError` before any row is deleted. Schedule it
  in `OPTIONS["SCHEDULES"]`. It runs on the `default` queue when
  `TASKS["default"]` accepts that name. Otherwise it runs on the first
  queue of a `QUEUES` list or tuple, and on the first name in sorted order
  for any other `QUEUES` value, such as a set. Set `queue_name` on the
  schedule entry to put it on a queue the workers' `--queues` serve; a
  queue the schedule's backend does not accept is `django_ox.E002`. It
  prunes the alias `OxTask` writes to; prune any other alias with
  `ox_prune --database` from cron. Give no schedules to a worker started
  with `--database` for a different database: it enqueues every due
  settings schedule again on each dispatch pass.
- For per-container loop-liveness, pair `ox_worker --heartbeat-file PATH`
  with `ox_health --heartbeat-file PATH --processes N`, matching the
  worker's process count. Use an absolute path in an existing, writable
  directory private to the container. Never share it between replicas.
- A passing file probe means the expected controlling loops have advanced
  recently. It does not establish task progress, successful claims or a
  live renewal thread. All task slots can be stuck while the loop stays
  fresh; task timeouts are separate.
- File mode makes no database calls and runs no system or migration checks.
  Project Django startup must also avoid database access. Allow startup
  time before the first file update and replacement backoff while slot
  files are missing. Size freshness above the poll interval plus expected
  loop latency and scheduling margin.
- Heartbeats are updated at each poll and drain pass head and before every
  claim attempt. A busy pass can make up to `--concurrency` claims, but
  updates occur between claims. Budget for reap and dispatch work plus one
  claim, the poll interval and scheduling margin. Do not budget concurrency
  multiplied by claim latency. With Django's PostgreSQL connection pool,
  a refused database can hold a pass for the pool's `timeout`, 30 seconds
  by default. Include that wait in the freshness budget.
- Do not use bare `ox_health` or `--worker-timeout` for per-container
  liveness restarts. Database checks report dependencies; queue thresholds
  belong in fleet alerting. django-ox sets no overall timeout on a poll
  pass. A configured `OPTIONS["connect_timeout"]` bounds connects; PyMySQL
  defaults to 10 seconds. PostgreSQL statements are unbounded by default.
  MySQL row-lock waits use `innodb_lock_wait_timeout`, 50 seconds by
  default, while PyMySQL's client read timeout is unbounded by default.
  SQLite's busy timeout, 5 seconds by default, bounds each lock wait. See
  [heartbeat liveness](monitoring.md#freshness-and-database-isolation) for
  freshness sizing and database-stall restart tradeoffs. Docker and Compose
  outside Swarm mark a container unhealthy when its healthcheck fails. Their
  restart policies act on process exit. A failed healthcheck does not
  restart the container.
- `path("ox/", include("django_ox.urls"))` mounts `GET /ox/metrics`, the
  queue stats as Prometheus gauges. It has no authentication of its own;
  wrap it with `login_required` or restrict it by network.
- Run `migrate` before rolling workers. Do not run it from the worker.
  Then run `ox_health --task-paths` before the workers roll. It fails when
  a READY or WAITING row's task path no longer imports to a Task.
- `django_ox.actions.retry(result_id)` requeues a FAILED or LOST task for
  one more attempt. `django_ox.actions.discard(result_id)` closes a READY,
  WAITING, FAILED or LOST task without running it. Neither touches a RUNNING task.
  With `django.contrib.admin` installed, the task table appears in the admin
  with the same two actions. The provisional commands `ox_retry TASK_ID...`
  and `ox_discard TASK_ID...` do the same from the command line, with
  `--queue`, `--dry-run` and `--format json`.
- `OxTask.Status.WAITING` is used by workflows in the optional `oxpull`
  app. Workers never claim a waiting task, `ox_prune` never deletes it,
  and `retry` skips it. It reads as READY through `django.tasks`.
  Workflows write and release this status.
- A particular running task cannot be interrupted on demand. Each attempt
  can have a task, queue or backend execution timeout. Every table lives
  on the database your router sends `OxTask` to.
- Task metadata is provisional and needs migration `0009_metadata`. A task
  declared with `takes_context=True` reads and changes `context.metadata`,
  a dict of JSON values. The worker stores it when the attempt ends, and
  `context.save_metadata()` stores it sooner. `result.metadata` reads it,
  and `task.using(metadata={...})` sets it at enqueue. Only the running
  attempt saves. No backend method saves by result id, so never write
  metadata from a view or from another task. Never call `save_metadata()`
  inside a `transaction.atomic()` block the task opened: a save that would
  write raises `RuntimeError` there. In an `async def` task, or on an event
  loop the task starts, await `context.asave_metadata()`; the sync call
  raises `SynchronousOnlyOperation`. Let `django_ox.exceptions.TaskLeaseLost`
  propagate. Keep integers from `-2**63` to `2**64 - 1`, and store a
  larger id, such as a 128-bit trace id, as a string. Decide completion
  from `result.status` or `is_finished`, never from progress numbers. A
  retried attempt starts from the last stored value and can repeat or
  rewind them. Keep secrets out of metadata. In tests, the framework's stock test backends have no
  `context.metadata`; use the `django_ox.testing` ones. See
  [Task metadata](configuration.md#task-metadata) and the
  [progress recipe](patterns.md#show-progress-for-a-long-task).
- In tests, use `django_ox.testing.ImmediateBackend` to run once at enqueue,
  or `django_ox.testing.DummyBackend` to record enqueues. Both accept and
  validate `PolicyTask` fields on supported Django versions. Neither
  retries, calls backoff callbacks or enforces timeouts. Immediate runs
  even if the enclosing transaction later rolls back, and rejects
  `run_after`. For queued execution, keep `OxBackend` or `OxpullBackend`
  and use the public, provisional `django_ox.testing.run_tasks()` helper.
  It runs due attempts through the configured worker class, including
  retries and backoff. For workflows and rate limits, pass `backend=`
  with the alias whose `OPTIONS["WORKER_CLASS"]` is
  `"oxpull.worker.OxpullWorker"`. Rows are selected by queue, regardless
  of which backend enqueued them. `TestCase` uses savepoints and commit
  callback emulation. Use `TransactionTestCase` to test worker autocommit
  behaviour. Exit caller callback-capture blocks before draining tasks
  they enqueue. Advance time between calls to test delayed retries.
  No timeouts, lease renewal, schedules or reconcilers run automatically.
  Test timeout enforcement and worker infrastructure against a real
  worker. See [Run queued tasks in tests](patterns.md#run-queued-tasks-in-tests)
  for transaction and callback differences.
  `django_ox.testing.assert_task_count()`, also public and provisional,
  asserts how many `OxTask` rows match a backend alias, queue and task
  path, and compares `args` and `kwargs` with the stored JSON values. See
  [Assert on the queue directly](patterns.md#assert-on-the-queue-directly).
- [Unique tasks, batches, rate limiting, concurrency limits and workflows](features/index.md)
  are included in django-ox through the optional `oxpull` app and require
  Django 6.0+. `OxpullBackend`, `OxpullWorker` and the documented
  unique-task, batch and rate-limit entry points are stable.
  Workflows and concurrency limits are provisional.
- `create_schedules` creates stored schedules. It, `django_ox.stats` and
  `ox_health` do not require the optional app.

## How to verify it works

Define a task in any installed app:

```python
# myapp/tasks.py
from django.tasks import task  # Django 6.0+; on 5.2: from django_tasks import task


@task
def add(a, b):
    return a + b
```

Enqueue one from `python manage.py shell`:

```python
>>> from myapp.tasks import add
>>> result = add.enqueue(1, 2)
>>> result.status
TaskResultStatus.READY
```

Start `python manage.py ox_worker` in another terminal. The worker logs
`Worker <id> starting: queues=['default'] concurrency=1 poll=1.0s schedules=0`
to stderr, then `Task id=<id> path=myapp.tasks.add succeeded in <n>ms`.
With `DEBUG = True`, Django's own `Task id=... state=RUNNING` and
`state=SUCCESSFUL` lines appear between them.

Back in the shell:

```python
>>> result.refresh()
>>> result.status
TaskResultStatus.SUCCESSFUL
>>> result.return_value
3
```

`python manage.py ox_health --worker-timeout 60` now exits 0 and reports a
recent `last_claim_age`. Stop the worker with Ctrl-C; it drains and exits 0.

## Compatibility

django-ox 1.10.0 supports Django 5.2 LTS through the `django-tasks` backport and Django 6.0 / 6.1 through core `django.tasks`. It requires Python 3.12+. CI covers Python 3.12-3.14, with PostgreSQL, MySQL 8 and SQLite.

The optional `oxpull` app is included in the distribution and requires Django 6.0+. Projects that do not enable it can continue using django-ox on Django 5.2.

For existing `oxpull` deployments, follow [Earlier `oxpull` installs](migrating.md#earlier-oxpull-installs).

Machine-readable copies: [llms.txt](llms.txt) contains facts and links;
[llms-full.txt](llms-full.txt) contains every page of this site in one file.
Use Context7 library id `/oxpull/django-ox` to look up the documentation.

## Links

- [Changelog](changelog.md): django-ox 1.10.0 and earlier releases.
- [1.10.0 release notes](https://github.com/oxpull/django-ox/releases/tag/v1.10.0).
- [1.9.1 release notes](https://github.com/oxpull/django-ox/releases/tag/v1.9.1).
- [1.9.0 release notes](https://github.com/oxpull/django-ox/releases/tag/v1.9.0).
- [Schedules in the database](stored-schedules.md):
  admin-editable schedules, `create_schedules` and the django-celery-beat
  database importer.
- [llms.txt](llms.txt): the facts above with links, in the llms.txt shape.
- [llms-full.txt](llms-full.txt): the whole site in one file.
- [Configuration](configuration.md), [Production](production.md),
  [Monitoring](monitoring.md), [Common patterns](patterns.md).
- [API stability](stability.md): public API and versioning.
- [Context7](https://context7.com/oxpull/django-ox):
  library id `/oxpull/django-ox`.
- [Source](https://github.com/oxpull/django-ox).
