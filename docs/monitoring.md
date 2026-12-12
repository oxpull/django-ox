# Monitoring

Monitor django-ox workers and queues in production through queue metrics,
health checks and liveness probes, Prometheus, and structured log events.
The queue and result store share one database table, so metrics come
directly from queries. There are four interfaces:

- **`django_ox.stats`**, plain functions returning queue metrics.
- **`manage.py ox_health`**, queue thresholds as an exit code for fleet
  alerting, or local heartbeat-file checks for controlling-loop liveness.
- **A Prometheus endpoint**, the same numbers as gauges, rendered by a view
  you mount where your scraper can reach it.
- **Structured log events** on the `django_ox` logger, with stable extra
  keys for JSON log handlers.

## Queue statistics

`django_ox.stats` is a small module of read-only functions. Each one is a single
ORM query over the task table. No extra state, no signals. Safe to call from a
request, a shell or a metrics collector, on every tested database.

```python
from datetime import timedelta

from django_ox import stats

stats.queue_stats()
# [QueueStats(queue_name="default", ready=3, running=1, failed=0, successful=214, lost=0, discarded=0),
#  QueueStats(queue_name="emails", ready=0, running=0, failed=2, successful=560, lost=0, discarded=0)]

stats.ready_count()  # tasks eligible to run right now
stats.oldest_ready_age()  # timedelta, or None when no READY task is eligible
stats.throughput(timedelta(minutes=5))  # terminal outcomes per minute
stats.failure_rate(timedelta(minutes=5))  # 0.0 to 1.0, or None
stats.last_claim_age()  # time since a worker last claimed
stats.waiting_counts()  # WAITING tasks per queue, such as {"default": 4}
```

| Function | Returns | Semantics |
| --- | --- | --- |
| `queue_stats()` | `list[QueueStats]` | Raw row counts per queue and status (`ready`, `running`, `failed`, `successful`, `lost`, `discarded`), one entry per queue with any rows. The `ready` column counts every READY row, including tasks deferred to a future `run_after`. `lost` counts tasks whose worker stopped reporting with no attempts left; see [the reaper](production.md#the-reaper). `discarded` counts tasks closed without running; see [Retrying and discarding](#retrying-and-discarding). A WAITING task is in no column. `waiting_counts()` counts those. A queue whose tasks are all WAITING gets an entry of zeros. |
| `ready_count()` | `int` | READY tasks eligible to run now, mirroring the worker's dequeue predicate: deferred tasks do not count until `run_after` passes. This is the backlog number. |
| `oldest_ready_age()` | `timedelta \| None` | Age of the oldest eligible READY task, measured from when it became eligible (`run_after` when set, `enqueued_at` otherwise), so a task deferred by a week does not read as a week of backlog. |
| `throughput(window)` | `float` | Tasks reaching a terminal state (SUCCESSFUL or FAILED) per minute over the trailing window (default 5 minutes). |
| `failure_rate(window)` | `float \| None` | Fraction of terminal outcomes in the window that FAILED, or `None` when nothing finished. Retries still pending are not outcomes and do not count. |
| `last_claim_age()` | `timedelta \| None` | Time since any worker last claimed a task, or `None` if none ever was. This is claim activity, not a heartbeat: idle workers over an empty queue record nothing. |
| `waiting_counts()` | `dict[str, int]` | WAITING tasks per queue, for each queue that has any. A waiting task is held back from every worker until something releases it. django-ox never puts a task there by itself, and it isn't backlog. |

Every function except `queue_stats()` and `waiting_counts()` accepts a `queue_name` keyword to
scope the metric to one queue.

Every one of them also accepts `using`, the database alias to read. Left
out, they read the alias `OxTask` is written to, never the one
`db_for_read` points at. On a project with no database router those are the
same connection. On one that sends reads to a replica they are not, and a
replica that is behind would answer for a queue nobody is running. The same
goes for `ox_health` and the Prometheus endpoint, which read these
functions.

**Alert on two numbers: backlog depth (`ready_count`) and backlog age
(`oldest_ready_age`).** Neither works alone. Depth looks fine while one poisoned
task starves the queue. Age looks fine during a flood of fresh work.

### Retained workflow rows

`oxpull.workflows.retained_rows()` returns `RetainedRows(workflows, nodes, edges)`: three plain counts from the `oxpull` database.

These counts cover workflows whose retirement has begun, identified by `metadata_retired_at`, and the node and edge rows still retained for them. Retained nodes include those whose task rows are FAILED or LOST and can still move through retry, and those whose outcomes were not recorded before their task rows were deleted. Edges into those nodes are retained too.

Counts that only grow can indicate task rows that `ox_prune --include-failed` has not removed, or workflows with a node still pending. `oxpull_prune` prints these counts at the end of every run.

This workflow API and its documented result are provisional.

## Health checks: ox_health

`ox_health` has two modes. With no flags, it checks only that the database
answers. Queue thresholds turn metrics into an exit code for fleet alerting.
With `--heartbeat-file`, it checks local file timestamps instead of the
database.

Zero means every enabled check passes. A failed check exits non-zero with a
one-line reason on stderr.

```
python manage.py ox_health --max-backlog 1000 --max-age 600
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `--queue` | all queues | Restrict the database checks to one queue. |
| `--format` | `text` | `json` prints one object on stdout instead of the `OK:` line, on success and failure. In database mode its fields are `ok`, `queue`, `backlog`, `oldest_age_seconds`, `last_claim_age_seconds`, `unknown_task_paths` and `problems`. `queue` is `null` when no `--queue` is given. `unknown_task_paths` is `null` unless `--task-paths` ran; then it lists each failing path as `{"task_path": ..., "rows": N, "error": "ModuleNotFoundError"}`. The figures are `null` when there is nothing to measure or the check could not run, as with an unreachable database or an invalid threshold. File mode uses the [heartbeat JSON object](#file-mode-json). The exit status is unchanged. |
| `--max-backlog` | off | Fail when more than this many READY tasks are eligible to run. Deferred tasks do not count. |
| `--max-age` | off | Fail when a READY task has been eligible to run for longer than this. Accepts `7d`, `24h`, `90m`, `45s`, or a plain number of seconds. |
| `--worker-timeout` | off | Fail when no worker has claimed a task within this long, or no claim was ever recorded. Accepts `7d`, `24h`, `90m`, `45s`, or a plain number of seconds. This measures queue-wide claim activity, not one worker's liveness. |
| `--task-paths` | off | Fail when a READY or WAITING row's `task_path` no longer imports to a django.tasks Task, the rule a worker applies before running it. Reports each failing path with its row count and exception class, and exits 1. RUNNING and finished rows are not checked. One grouped query, then one import per distinct path; importing runs the task modules' import side effects, as worker startup does. Under MySQL's case-insensitive collations, paths that differ only in letter case are grouped as one and checked under one spelling, so after a rename that changes only letter case, rows left under the old spelling can go unreported while rows under the new one are queued. The `OK:` line then ends with `task_paths=N`, the number of distinct paths checked. See [renaming a task](production.md#renaming-a-task). |
| `--database` | the alias `OxTask` writes to | Database alias to check. The figures come from that alias, so the check reports the queue your workers are running. |
| `--heartbeat-file PATH` | off | Check the local file set written by `ox_worker --heartbeat-file PATH`, instead of the database. Reads metadata only and runs no system or migration checks. |
| `--max-heartbeat-age SECONDS` | `60` | Maximum file age, inclusive. Accepts `7d`, `24h`, `90m`, `45s`, or a plain number of seconds, including fractions. Must be finite and strictly positive. Requires `--heartbeat-file`. |
| `--processes N` | `1` | Expected worker process count. Must match the worker's `--processes` and be at least 1. At 1, check `PATH`. Above 1, require `PATH.supervisor` and every slot file from `PATH.0` through `PATH.(N-1)` to pass. Requires `--heartbeat-file`. |

File mode cannot be combined with `--database`, `--queue`, `--max-backlog`,
`--max-age`, `--worker-timeout` or `--task-paths`. Run dependency and queue
checks as separate commands.

On success, database mode prints the measured values, which is useful in
cron mail:

```
OK: backlog=3 oldest_age=12s last_claim_age=2s
```

### Local heartbeat files

`ox_worker --heartbeat-file PATH` enables local loop-liveness evidence.
It is off by default. `ox_health --heartbeat-file PATH` checks that
evidence instead of the database.

A passing file probe means **the expected controlling loops have advanced
recently**. It does not mean that tasks are progressing or that the database
answers.

**A hung database can cause a restart storm.** A statement that never
returns stops the controlling loop and makes its heartbeat stale. If this
happens across the fleet, automatic liveness restarts can restart every
container. A single half-open connection looks the same to the worker.
No connect, statement or claim timeout is added. Omit this automatic
restart trigger if that tradeoff is unacceptable.

#### Updates and scope

The worker updates its file on the main thread at the head of each poll
pass, before database work, and at the head of each drain pass. Updates
resume when database work returns control to the loop.
On a pooled PostgreSQL alias with psycopg_pool 3.3.0 or later, a
`worker_poll_failed` pass that lost a connection has the pool discard its
idle connections without testing them, then enters the polling wait.
Discarding those connections runs no statement and waits for no server
reply. Other failed passes leave the pool alone. Include pool acquisition
in the freshness budget; there are no idle-connection tests in this
recovery sweep.

With psycopg_pool 3.2.x, every `worker_poll_failed` pass is still followed
by a synchronous test of each idle pooled connection on the main thread,
then the polling wait, before the next update. Include pool acquisition
and these tests in the freshness budget. A connection test that never
returns stalls updates just as a hung statement does.

Startup work before `Worker.run()` writes no heartbeat. This includes
Django setup and configured startup work such as reading stored schedules
through `DatabaseScheduleSource`. Allow time for startup before treating a
missing file as a liveness failure.

A stopped process or a controlling loop wedged in a call eventually fails
the probe. The probe does not detect:

- All task slots stuck while the controlling loop continues. Use
  [task timeouts](production.md#task-timeouts) for task execution limits.
- A dead lease-renewal thread.
- Failed claims or a lack of workflow progress.

Drain passes continue updating the file, but this does not bound shutdown.
A worker hung in a claim cannot return to the loop to begin draining after
the first stop signal. It may need a second signal or SIGKILL.

#### Expected files

Use the same absolute base path and process count for the worker and probe.

| Worker process count | Expected files |
| --- | --- |
| `1`, the default | `PATH` |
| `N > 1` | `PATH.supervisor`, then `PATH.0` through `PATH.(N-1)` |

Above one process, `PATH` itself is not written. Child names use stable
slot numbers, not PIDs. The supervisor updates only its own file, never a
child's file.

Every expected file must pass. The probe does not discover files by
listing the directory. Missing slots fail; extra files do not help.
A stopped supervisor therefore fails once its own file expires, even
while children continue updating theirs.

The supervisor makes a best-effort attempt to remove each child's file
before starting or replacing that child and when it observes the child
exit. A replacement slot is missing until its loop starts. Allow for the
restart delay, which starts at one second and doubles to 30 seconds on
repeated deaths, plus child startup.

If removal fails, `heartbeat_invalidate_failed` is logged once per slot
path. The old file can still pass until it ages out. The single-process
worker and supervisor do not remove their own files on exit. A leftover
single-process file can also pass until it ages out.

With `--processes N` where N is greater than 1, a slot whose supervisor has
died stops updating `PATH.i`, including during drain. The worker still
finishes its in-flight tasks, but its file ages without further updates.
An orphan therefore cannot keep a replacement worker's slot fresh by
continuing to write the same path.

#### Directory and file requirements

Provision a dedicated, writable directory before starting the worker.
It must be local and private to the container. Never share it between
replicas: a live writer can keep a dead worker's evidence fresh.
django-ox does not create the directory.

Use an absolute path because the worker and probe resolve relative paths
against their own working directories. Run the probe as the worker UID.

New files are created with mode `0600`, subject to the umask. Existing
files are not truncated and their permissions are not changed. Contents
are neither read nor written. The heartbeat's meaning is its modification
time; updates also change its access time. There are no locks, temporary
file-and-rename publication, or `fsync` calls.

Writers refuse symlinks and non-regular files without following them or
blocking on them. An update failure is never fatal to the worker or
supervisor. It logs `heartbeat_write_failed` once per writer and path and
retries on every later pass.

The probe reads metadata with `lstat`, not file contents. The file's read
permission bits do not determine whether the probe can check it; the
directory must be searchable by the probe user.

Use a pre-existing, dedicated directory on the container-local filesystem.
The worker needs directory permissions to create its heartbeat file; with
multiple processes, the supervisor also needs permission to remove slot
files. The probe needs permission to traverse the directory and inspect
each expected file's metadata, not to read its contents.

New files are created with mode `0600`, subject to the umask. An existing
heartbeat file must be a regular file owned by, or writable by, the
worker's effective UID. If opening it for writing is denied but it is a
regular file owned by that UID, the worker falls back to updating its
access and modification times without following symlinks. A restrictive
umask that removes owner-write permission, or an existing worker-owned
`0400` file, therefore does not stop updates. Existing file modes and
contents are left unchanged.

A non-regular file, including a read-only FIFO, is refused. A file owned
by another user that the worker cannot write is also refused. These
failures produce a `heartbeat_write_failed` warning.

A host bind mount under Docker Desktop can receive modification times
from the host's clock rather than the container's clock. Even a small
difference can make the probe report a file as being in the future. Keep
the heartbeat directory container-local rather than bind-mounted from
the host.

#### Freshness and database isolation

The worker updates its heartbeat on the controlling thread at the head of
each poll and drain pass, and before every claim attempt. A busy pass can
make up to `--concurrency` claims, each requiring one or more database
round trips, but the file is updated between claims. Freshness therefore
does not need to cover concurrency multiplied by claim latency. Allow for
reap and dispatch work plus one claim, the poll interval, and scheduling
margin. A claim that never returns still stops heartbeat updates.

An idle poll pass makes two heartbeat updates: one at the pass head and
one before its claim attempt. A busy pass makes one at the pass head plus
one per claim attempt.

Size `--max-heartbeat-age` above those expected gaps. With Django's
PostgreSQL connection pool, a refused database can hold a pass for the
pool's `timeout`, which defaults to 30 seconds, before the error returns
control to the loop.
The freshness budget must exceed the pool timeout, `--interval` and
scheduling margin, with further allowance for other reap, dispatch and
claim work. With psycopg_pool 3.2.x, it must also allow for idle-connection
testing after every failed pass; a test that never returns can exhaust
any finite budget.

A file passes only if it is regular and:

```text
0 <= probe wall clock - file modification time <= max heartbeat age
```

Both boundaries are inclusive. `--max-heartbeat-age` defaults to 60
seconds and must be finite and strictly positive. It accepts durations
such as `7d`, `24h`, `90m`, `45s`, or a plain number of seconds, including
fractions.

Freshness uses wall time, not a monotonic clock. A clock step changes the
measured ages. Any modification time ahead of the probe's clock fails
with a clock-skew diagnostic. Worker and probe are expected on the same
machine. Detection is not immediate: evidence can remain valid for the
configured age window after updates stop.

File mode is selected before command system checks. It runs no system
or migration checks, opens no database connection, runs no queries and
constructs no task backend. `--skip-checks` is not required.

This guarantee covers django-ox's command. Django startup still runs
before the command. A project's `AppConfig.ready()` or other startup
code can access the database first. A probe that must survive a database
outage requires database-free project startup.

#### Options and refusals

`--processes N` defaults to `1`, must be an integer of at least one, and
must match the worker's process count.

File mode refuses `--database`, `--queue`, `--max-backlog`, `--max-age`
and `--worker-timeout`, even when their values match database-mode
defaults. Run database checks as a separate invocation.

`--max-heartbeat-age` and `--processes` require `--heartbeat-file`.
An empty heartbeat path is refused.

For a path beginning with `-`, use the equals form,
`--heartbeat-file=-hb`, with both `ox_worker` and `ox_health`. These paths
also work with multiple processes. The supervisor forwards the base path
to each child as one argument, `--heartbeat-file=<base>`, alongside
`--processes 1` and the child's `--worker-index`. It likewise forwards
queue and lock-timeout values as `--queues=<value>` and
`--lock-timeout=<value>`.

#### Text output and exit codes

Text success has this form:

```text
OK: heartbeat_files=<count> oldest_heartbeat_age=<age>s max_heartbeat_age=<max>s
```

For example:

```text
OK: heartbeat_files=3 oldest_heartbeat_age=0.1s max_heartbeat_age=60s
```

A failed file contributes one problem in expected-file order. Problems
are joined with `; ` in the command's error line on stderr.

| Condition | Problem text |
| --- | --- |
| Missing file or directory | `heartbeat file <path> is missing` |
| Too old | `heartbeat file <path> is <age>s old, over --max-heartbeat-age <max>s` |
| Future modification time | `heartbeat file <path> was updated <s>s in the future; the clocks of the worker and the check disagree` |
| Symlink | `heartbeat file <path> is a symlink, not a regular file` |
| Directory | `heartbeat file <path> is a directory, not a regular file` |
| Other non-regular file | `heartbeat file <path> is a special file, not a regular file` |
| Metadata access error | `heartbeat file <path> cannot be read: <strerror>` |

The accepted age window is inclusive: `0 <= age <= max`. A file exactly
`--max-heartbeat-age` seconds old passes; any future modification time
fails. Display rounding does not affect this decision. If rounding an
over-age value to one decimal place would show it at or below the limit,
the message instead shows the first tenth above the limit. For example,
an age of 60.001 seconds with a 60-second limit is reported as
`60.1s old, over --max-heartbeat-age 60s`. A future offset below
0.05 seconds is reported as `<0.1s in the future`.

Exit codes are:

- `0`: every expected file passes.
- `1`: a file fails or the command refuses an option value or combination.
  Examples include an empty path, zero maximum age or a process count
  below one.
- `2`: an argument-parsing error. Examples include `nan`, `inf` or an
  invalid duration for `--max-heartbeat-age`, or a non-integer process
  count.

#### File-mode JSON

`--format json` prints this file-mode object on stdout.

```json
{
  "ok": true,
  "heartbeat_file": "/run/ox/hb",
  "processes": 2,
  "max_heartbeat_age_seconds": 60.0,
  "files": [
    {
      "path": "/run/ox/hb.supervisor",
      "ok": true,
      "age_seconds": 0.08,
      "problem": null
    },
    {
      "path": "/run/ox/hb.0",
      "ok": true,
      "age_seconds": 0.05,
      "problem": null
    },
    {
      "path": "/run/ox/hb.1",
      "ok": true,
      "age_seconds": 0.02,
      "problem": null
    }
  ],
  "problems": []
}
```

| Field | Meaning |
| --- | --- |
| `ok` | Whether the check passes. |
| `heartbeat_file` | The base path supplied to the command. |
| `processes` | The requested worker process count. |
| `max_heartbeat_age_seconds` | The maximum permitted age in seconds. |
| `files` | Reports in expected-file order, or `null` when options were refused before files were checked. |
| `files[].path` | The expected file's path. |
| `files[].ok` | Whether this file passes. |
| `files[].age_seconds` | Age as a float; negative for a future modification time, or `null` when there is no regular file to measure. |
| `files[].problem` | The file's problem string, or `null` when it passes. |
| `problems` | Problem strings; empty on success. |

`age_seconds` is the raw floating-point age, not the rounded value used
in text messages.

The object is printed on success, file-check failure and command-level
option refusal. Exit status is unchanged. Argument-parsing errors are
not guaranteed to produce JSON.

### Choosing checks and probe thresholds

- **`--max-backlog` and `--max-age` measure the whole queue.** Put them in
  fleet-level alerting, from cron or a monitoring agent. Do not put them in a
  per-worker liveness probe: a shared backlog would fail every worker's
  probe without shifting the backlog.
- **`--worker-timeout` measures fleet claim activity.** It can alert on a
  queue with steady traffic. An idle queue can fail it, and another worker's
  claims can make it pass while one worker is stopped.
- **For bursty queues, prefer `--max-age`.** It only fires when work exists
  and is not being picked up.
- **Use `--heartbeat-file` for local controlling-loop liveness.** It checks
  every expected worker loop and, with multiple processes, the supervisor.
  It does not check task progress or database availability.

Size the freshness budget for the database's worst expected stall; see
[freshness and database isolation](#freshness-and-database-isolation).
A configured `OPTIONS["connect_timeout"]` bounds connects; PyMySQL defaults
to 10 seconds. PostgreSQL statements are unbounded by default. MySQL
row-lock waits use `innodb_lock_wait_timeout`, 50 seconds by default, while
PyMySQL's client read timeout is unbounded by default. SQLite's busy timeout,
5 seconds by default, bounds each lock wait.
With Django's PostgreSQL pool, include its acquisition `timeout`,
30 seconds by default. With psycopg_pool 3.2.x, also include the time
spent testing idle connections after every failed pass.

Choose `--max-heartbeat-age` above the polling interval (`--interval`,
default 1 second), expected loop latency and a scheduling margin. The
default maximum age is 60 seconds.

Allow time for startup. Django setup and worker initialization write no
heartbeat; the first update happens when `Worker.run()` enters its loop.
Configured startup work, including loading database-backed schedules, can
delay that point.

With `--processes`, a replacement slot has a missing file until its loop
starts. Restart delays begin at 1 second and double to 30 seconds on repeated
deaths, plus child startup time. Set probe failure thresholds to accommodate
ordinary replacement.

### Kubernetes liveness

This worker-container fragment uses two processes, a 60-second maximum age,
a startup allowance of about five minutes, and six consecutive liveness
failures before restart. Adjust these values for startup time, loop latency
and replacement backoff.

Before starting the worker, provision `/run/ox` as a dedicated, writable
directory private to this container. Do not share it between replicas.
Run the probe as the worker's UID.

```yaml
command: ["python", "manage.py", "ox_worker"]
args:
  - "--processes"
  - "2"
  - "--heartbeat-file"
  - "/run/ox/heartbeat"
startupProbe:
  exec:
    command:
      - python
      - manage.py
      - ox_health
      - --heartbeat-file
      - /run/ox/heartbeat
      - --processes
      - "2"
      - --max-heartbeat-age
      - "60"
  periodSeconds: 5
  timeoutSeconds: 10
  failureThreshold: 60
livenessProbe:
  exec:
    command:
      - python
      - manage.py
      - ox_health
      - --heartbeat-file
      - /run/ox/heartbeat
      - --processes
      - "2"
      - --max-heartbeat-age
      - "60"
  periodSeconds: 10
  timeoutSeconds: 10
  failureThreshold: 6
```

The command's file mode makes no database calls, but `manage.py` still runs
Django startup. A project's `AppConfig.ready()` or other startup code can
access the database before the command runs. A probe that must survive a
database outage needs database-free project startup.

A separate readiness or dependency check may report database availability.
Do not use that result to trigger liveness restarts. Marking a worker pod
unready does not pause its task claims.

### Fleet alerting from cron

Queue thresholds report fleet conditions, not local worker-loop liveness.
Use these checks for alerting, not as per-container restart triggers.

From cron, for alerting on the queue itself:

```
*/5 * * * * cd /srv/myproject && .venv/bin/python manage.py ox_health \
    --max-backlog 1000 --max-age 600 || /usr/local/bin/page-someone
```

## Prometheus

`django_ox.metrics` renders the stats functions in the Prometheus text
format, from the standard library alone. Mount the view and point a scrape
job at it:

```python
# urls.py
from django.urls import include, path

urlpatterns = [
    path("ox/", include("django_ox.urls")),  # GET /ox/metrics
]
```

```yaml
# prometheus.yml
scrape_configs:
  - job_name: django_ox
    metrics_path: /ox/metrics
    static_configs:
      - targets: ["app.internal:8000"]
```

The response is `text/plain; version=0.0.4`. A scraper that sends
`Accept: application/openmetrics-text` gets the OpenMetrics form of the
same text, and `HEAD` is answered for load-balancer checks. Each scrape is
five aggregate queries over the task table, however many queues there are.

The scrape reads the alias `OxTask` is written to, which is the queue your
workers are running. To keep scrape traffic off that database, name another
alias where you mount the view:

```python
from django_ox.views import metrics

path("ox/metrics", metrics, {"using": "replica"})  # scrape a replica instead
```

A replica that is behind reports the queue as it was, which is the trade.
The alias comes from the URLconf rather than from the request, so whoever
scrapes cannot choose the database.

**The endpoint has no authentication of its own.** The numbers are not
secret, but the queue names and the shape of your traffic are yours to keep,
so put the route behind the project's policy before it goes near the public
side of a load balancer. Two one-line ways:

```python
from django.contrib.auth.decorators import login_required
from django_ox.views import metrics

path("ox/metrics", login_required(metrics))  # session auth, for a human
```

```python
from django.http import HttpResponseForbidden


def from_prometheus(view):
    def guard(request, *args, **kwargs):
        if request.META["REMOTE_ADDR"] not in {"10.0.0.12"}:
            return HttpResponseForbidden()
        return view(request, *args, **kwargs)

    return guard


path("ox/metrics", from_prometheus(metrics))  # the scraper's address only
```

A network policy that only admits the scraper to the path does the same
job without code.

Every metric is a gauge, with one sample per queue that has any row:

| Metric | Labels | Value |
| --- | --- | --- |
| `django_ox_tasks` | `queue`, `status` | Rows by status, one of `ready`, `running`, `failed`, `successful`, `lost`, `discarded`, `waiting`. The same numbers as `queue_stats()` and `waiting_counts()`, so `ready` includes deferred tasks. A sum over `status` includes waiting tasks, which aren't backlog. |
| `django_ox_ready_tasks` | `queue` | `ready_count()`: READY tasks eligible to run now. The backlog number. |
| `django_ox_oldest_ready_age_seconds` | `queue` | `oldest_ready_age()` in seconds. Absent when no READY task is eligible. |
| `django_ox_last_claim_age_seconds` | `queue` | `last_claim_age()` in seconds. Absent until a worker has claimed on that queue. |
| `django_ox_throughput_per_minute` | `queue` | `throughput()` over the default five-minute window. |
| `django_ox_failure_rate` | `queue` | `failure_rate()` over the same window, 0 to 1. Absent when nothing finished. |

There are no counters. The table is pruned, so a monotonic count of finished
tasks cannot be read from it; throughput and the failure rate are
trailing-window readings instead, and `rate()` in PromQL is not the tool
for them. Alert on `django_ox_ready_tasks` and
`django_ox_oldest_ready_age_seconds` the same way as on the functions.

The metric names and label names above are public API from the release that
ships them; see [API stability](stability.md). The help text is not.

### With an existing registry

A project that already runs `prometheus_client` (on its own or through
django-prometheus) can register the same numbers with its registry instead
of mounting a second endpoint. `prometheus_client` is not a dependency of
django-ox; `collector()` imports it when called and raises `ImportError`
when it is missing.

```python
from prometheus_client import REGISTRY

from django_ox import metrics

REGISTRY.register(metrics.collector())
```

### OpenTelemetry

django-ox does not ship an OpenTelemetry exporter. The stats functions fit
an observable gauge callback, so a project that already has an OTel meter
can read the queue through it in a few lines. This is the whole recipe;
nothing in django-ox imports `opentelemetry`.

```python
from opentelemetry import metrics as otel
from opentelemetry.metrics import Observation

from django_ox import stats


def observe_backlog(options):
    for row in stats.queue_stats():
        yield Observation(row.ready, {"queue": row.queue_name})


meter = otel.get_meter("django_ox")
meter.create_observable_gauge("django_ox.ready_tasks", callbacks=[observe_backlog])
```

The same shape reads `oldest_ready_age()` or `failure_rate()` per queue.

## Log events

The `django_ox` worker logs through the standard library logger named
`django_ox`. The `oxpull` worker uses `oxpull`; batch and workflow operations
also use `oxpull.batches` and `oxpull.workflows`. No logging dependency, no
imposed format. Configure handlers and formatters in `LOGGING` as usual.
The `django_ox.testing` backends also emit `task_policy_inert`, and
`ImmediateBackend` emits `task_metadata_unsaved`. The
`run_tasks()` helper emits worker events, `run_tasks_timeout_inert` and
`run_tasks_callback_failed` as described below.

Lifecycle events carry an `extra` dictionary with stable keys, so a JSON
formatter that serialises record attributes gets consistent fields to index.
The message text is not part of the contract. The keys are.

For task lifecycle events, `attempt` is the task's attempt count. For
`batch_complete_serialization_retry`, `workflow_complete_serialization_retry`,
`workflow_seal_serialization_retry` and `workflow_reconcile_conflict_retry`,
it is the transaction attempt number instead.

The optional app emits 33 distinct log events. Every `workflow_*` and `concurrency_limit_*` event is provisional; the other events are stable.

An `attempt` value on `batch_add_deadlock_retry`, `batch_add_serialization_retry`, `workflow_add_deadlock_retry` or `workflow_add_serialization_retry` is a transaction attempt number, not a task execution attempt.

A stopped reconciler sweep is not a completed sweep. Check `visited_count`, `unvisited_count` and `remaining_seconds`. If every tick stops before visiting all sealed objects, give the reconciler's queue a longer `TASK_TIMEOUTS` entry.

| Event | Level | When |
| --- | --- | --- |
| `batch_add_deadlock_retry` | WARNING | `Batch.add()` owns its transaction, lost a deadlock and is running the transaction again. Keys: `batch_id`, `task_path`, `attempt` |
| `batch_add_serialization_retry` | WARNING | `Batch.add()` owns its transaction, lost a PostgreSQL serialization failure and is running the transaction again. Keys: `batch_id`, `task_path`, `attempt` |
| `batch_complete_serialization_retry` | INFO | Batch completion encountered a serialization failure and is retrying its transaction. |
| `batch_completed` | INFO | A batch completed, with failed and unattributed member counts. |
| `batch_reconcile_failed` | ERROR | A batch could not be reconciled. Includes a traceback. |
| `batch_reconcile_stopped` | WARNING | A reconciler tick under a task timeout stopped before visiting every sealed batch. A later tick visits the rest. If every tick stops, give the reconciler's queue a longer `TASK_TIMEOUTS` entry. Keys: `visited_count`, `unvisited_count`, `remaining_seconds` |
| `concurrency_limit_blocked` | DEBUG | A concurrency limit's count reached its `max` on this worker's refresh, so the tasks and queues it covers are left out of this worker's claims. Logged on the transition only, and on a worker's first count for every limit already at its `max`. Keys: `limit`, `running`, `max`, `worker_id` |
| `concurrency_limit_unblocked` | DEBUG | A blocked concurrency limit's count fell below its `max` on this worker's refresh, so the tasks and queues it covers are claimable again. Logged on the transition only. Keys: `limit`, `running`, `max`, `worker_id` |
| `rate_limit_closed` | WARNING | Consecutive failures to count against a rate limit have closed admission under that limit until its counter accepts a write again. |
| `rate_limit_reopened` | WARNING | A rate-limit counter accepts writes again, so admission under that limit has resumed. |
| `rate_limit_row_adopted` | INFO | The database collation treats a configured limit name and a stored window-row name as equal, so the limit uses that row. |
| `rate_limit_uncounted` | WARNING | A task runs without being counted against a rate limit because counting failed or its window repeatedly rolled during counting attempts. |
| `workflow_add_deadlock_retry` | WARNING | `Workflow.add()` owns its transaction, lost a deadlock and is running the transaction again. Keys: `workflow_id`, `task_path`, `attempt` |
| `workflow_add_serialization_retry` | WARNING | `Workflow.add()` owns its transaction, lost a PostgreSQL serialization failure and is running the transaction again. Keys: `workflow_id`, `task_path`, `attempt` |
| `workflow_backstop_skipped` | INFO | The workflow backstop could not lock some rows and will try them again. |
| `workflow_complete_serialization_retry` | INFO | Workflow completion encountered a serialization failure and is retrying its transaction. |
| `workflow_completed` | INFO | A workflow completed, with failed, cancelled and unattributed node counts. |
| `workflow_nodes_cancelled` | INFO | Unreachable workflow nodes were cancelled. |
| `workflow_nodes_released` | DEBUG (worker), INFO (reconciler) | A worker released dependent workflow nodes, or the reconciler released nodes that no worker released. |
| `workflow_outcome_retry` | INFO | Recording a workflow node's outcome encountered a lock conflict and is being retried. |
| `workflow_outcome_unrecorded` | ERROR | A workflow node's outcome could not be recorded after the reported number of tries. The task row is unchanged, and the reaper will reclaim it. Includes a traceback. |
| `workflow_reconcile_conflict_retry` | INFO | A workflow transaction run by the reconciler or by `oxpull_prune` lost a deadlock or serialization failure and is running again. `conflict` is `deadlock` or `serialization_failure`. `workflow_id` is absent only for `oxpull_prune`'s scan-row cleanup. |
| `workflow_reconcile_failed` | ERROR | A workflow could not be reconciled. Includes a traceback. |
| `workflow_reconcile_stopped` | WARNING | A reconciler tick under a task timeout stopped before visiting every sealed workflow. A later tick visits the rest. If every tick stops, give the reconciler's queue a longer `TASK_TIMEOUTS` entry. Keys: `visited_count`, `unvisited_count`, `remaining_seconds` |
| `workflow_records_repaired` | INFO | The reconciler or `oxpull_prune` recorded previously unrecorded node outcomes. `node_count` is the number of node records repaired. |
| `workflow_release_backstop_failed` | ERROR | The workflow release backstop failed. The same tick still cancels nodes and completes workflows. Includes a traceback. |
| `workflow_release_deferred` | WARNING | Workflow node task rows could not be released after repeated lock conflicts. The reconciler will retry them. |
| `workflow_release_failed` | WARNING | A worker could not release a task's dependents, or a workflow node could not be rechecked after `add()`. The reconciler will retry the release. |
| `workflow_release_skip_overflow` | WARNING | A workflow's skip queue is full, so some nodes were not queued. The reconciler's pass over waiting nodes still finds them. |
| `workflow_release_skip_unqueued` | WARNING | Workflow nodes could not be queued for the reconciler to retry. Its pass over waiting nodes still finds them. |
| `workflow_schema_check_failed` | WARNING | The worker could not check the workflow schema before starting. |
| `workflow_seal_serialization_retry` | INFO | Sealing a workflow encountered a serialization failure and is retrying its transaction. |
| `workflow_session_bounds_not_restored` | WARNING | The session's lock-wait and statement bounds could not be restored, so the connection was closed. |
| `worker_started` | INFO | The run loop starts. |
| `connection_pool_too_small` | WARNING | Once per `Worker.run()`, after `worker_started` and before threads start: the worker alias's effective PostgreSQL pool maximum is below `concurrency + 1`. Each `--processes` child checks separately. The warning does not resize the pool, refuse startup, measure available server slots, or reserve fallback capacity. |
| `connection_pool_cannot_drain` | WARNING | Pooled PostgreSQL only. The installed psycopg_pool has no `ConnectionPool.drain()` method, which was added in 3.3.0. Emitted once per `Worker.run()`, after `worker_started` and the `connection_pool_too_small` check, before threads start. Each `--processes` child checks separately. Also emitted at the first sweep of such a pool in a process, for each database alias, unless startup already emitted it in that process. Concurrent first sweeps may emit duplicate warnings. The sweep record is the only notice available to callers of `run_once()` or `run_tasks()`. Idle connections are still tested as in django-ox 1.7.0, preserving restart recovery but also the wait on a connection that stays open without answering. A stop is not read until that test returns. Upgrade psycopg_pool to 3.3.3 or newer. This warning does not refuse startup or change the pool. No traceback. Keys: `event` and `database` always; `worker_id` only on the startup record. |
| `worker_connection_hint` | WARNING on PostgreSQL, INFO on MySQL | Once at `Worker.run()` startup, so once per worker process, on PostgreSQL and MySQL when `CONN_MAX_AGE = 0` and no PostgreSQL pool is configured. MySQL ignores pool options. Each attempt opens one execution connection for task queries and outcome writing. Carries `worker_id`, `database` and `vendor`. The hint opens no connection and never stops the worker. See [connection guidance](production.md#retaining-worker-connections). |
| `task_claimed` | DEBUG | A task was claimed from the queue. |
| `task_started` | DEBUG | Execution of an attempt begins. |
| `task_succeeded` | INFO | The task reached SUCCESSFUL. |
| `task_timed_out` | WARNING | An attempt ran past its resolved task, queue or backend timeout and is recorded as failed; a `task_retrying` or `task_failed` record follows. It counts timeouts recorded as failures, not deadlines that passed: a task that catches `TaskTimeout` and returns produces no event, and neither does a timeout on a worker logging `timeouts_backstop_only`, where the attempt ends in `task_stuck` or in whatever the task went on to do. |
| `task_stuck` | ERROR | A timed-out attempt's thread did not stop within `TASK_TIMEOUT_GRACE`. The attempt is recorded as failed and the worker is recycling. On a worker logging `timeouts_backstop_only` nothing is raised inside the task, so this is the ordinary end of a timeout there rather than a pathological one. |
| `worker_recycling` | WARNING | The worker stopped claiming after a stuck thread; it drains its other tasks and exits with code 75. It follows a `task_stuck` whose thread is still inside the attempt, which is the usual case, so on a worker logging `timeouts_backstop_only` every timeout that reaches the backstop costs a worker restart. |
| `timeouts_backstop_only` | WARNING | Once per worker: `TaskTimeout` is not raised inside a running sync task because the interpreter cannot raise an exception inside another thread (`reason=interpreter`) or a coverage tool or debugger is watching the worker's threads (`reason=tracing_tool`). The interpreter warning appears at startup if `OPTIONS` configures a timeout, otherwise on the first attempt that arms one. The tracing warning appears on the first attempt registered under the tool. `TASK_TIMEOUT_GRACE` is the whole enforcement while it stands. See [Task timeouts](production.md#task-timeouts). |
| `task_retrying` | WARNING | An attempt failed and is scheduled for retry. `retry_in_s` gives the delay in seconds. |
| `task_failed` | ERROR | The task reached FAILED because its attempts are exhausted (`reason="attempts_exhausted"`) or its backoff callback returned `None` (`reason="backoff_declined"`). An attempt whose task cannot be rebuilt also logs this event on its final claim, without sending `task_finished`. |
| `task_policy_error` | ERROR | A backoff callback raised or returned an invalid value. The worker uses its exponential backoff instead and records the task's original exception, not the callback error. |
| `task_policy_inert` | WARNING | A `django_ox.testing` backend first enqueues a task with explicitly declared policy. Once per task path per backend instance. These backends accept and validate policy but do not retry, call backoff callbacks or enforce timeouts. |
| `run_tasks_timeout_inert` | WARNING | `run_tasks()` runs a task with a configured timeout. Once per task path per call. The timeout is not enforced; `deadline()` and `remaining()` return `None`. Carries `event`, `task_path`, `backend` and `timeout_s`. |
| `run_tasks_callback_failed` | ERROR | An emulated commit callback fails without becoming the attempt's recorded error. Applies to robust callbacks and non-robust body callbacks after the body has already failed. Includes callbacks that return with rollback marked. Logged with traceback and `event`, `task_id`, `task_path`, `queue`, `attempt` and `worker_id`. |
| `task_reclaimed` | WARNING | The reaper took a task back from a worker that stopped refreshing its lock. One record per task. A pass whose stuck set changed while it ran (a lease renewed, or one more lease expired) instead emits a single record carrying `count` and no `task_id`, because it cannot say which tasks the reclaim covered. |
| `task_lease_lost` | WARNING | A worker finished an attempt whose lease had already been reclaimed, so its write was dropped and no result was signalled. |
| `task_metadata_lease_lost` | WARNING | `save_metadata()` or `asave_metadata()` found that its attempt no longer holds the lease. The save stored nothing and raised `TaskLeaseLost`, and the attempt's outcome won't be recorded either. Logged once per attempt, at the first refused save. Provisional. |
| `task_metadata_unsaved` | ERROR | The save of the metadata a task left when its attempt ended was refused or raised. `reason` is `invalid`, `too_large` or `write_failed`. For the first two nothing was sent, and the row keeps the last value stored. For `write_failed` the UPDATE raised, the row may or may not hold the value, and the record includes a traceback. The outcome is written next. `django_ox.testing.ImmediateBackend` logs it too, with `event`, `task_path`, `backend` and `reason` only. Provisional. |
| `task_outcome_reconnected` | WARNING | After a connection-level failure while recording an attempt's outcome, a new connection either recorded it or confirmed that the first write had already committed. Carries `outcome`, `already_written` and `duration_ms`; the usual outcome log follows. Recovery retries outcome persistence at most once, never the task body. The save of the metadata an attempt left can be the statement that finds the connection lost. Then the event is logged with `already_written` false, once that save and the outcome have both landed on the new connection. Does not cover the watchdog's stuck-attempt records. |
| `task_outcome_unrecorded` | ERROR | After a connection-level failure while recording an attempt's outcome, recovery on a new connection also failed. Carries `dropped_status` and `duration_ms`, with a traceback of the second failure. The outcome is unconfirmed, not necessarily absent: the first write may have committed, or another recovery path may already have fenced this attempt. If the row still awaits recovery, the reaper handles it after lease expiry. Even a brief outage spanning both write attempts can cause this event; the worker adds no backoff before the single retry. Does not cover the watchdog's stuck-attempt records. |
| `lease_renew_failed` | WARNING | A lease renewal statement failed. Outside Django's PostgreSQL pool, this also covers connection failures during renewal. The thread continues. The next tick is due within one renewal interval and starts immediately after an overrun. |
| `lease_renew_degraded` | WARNING | On a pooled PostgreSQL database, renewal left its private connection path. The worker renewed through the pool or failed to renew through either path. `fallback` is `succeeded` or `failed`. Logged once on entering degraded renewal, not on every degraded tick. Alert on this event; `lease_renew_missed` can arrive after live work has already been reclaimed. |
| `lease_renew_fallback` | DEBUG | On a pooled PostgreSQL database, a later renewal succeeded through the pool while renewal remained degraded. |
| `lease_renew_missed` | WARNING | On a pooled PostgreSQL database, renewal missed a tick while degraded. Reports missed-renewal counts at most once per 30 seconds. `lease_renew_missed` means leases were not renewed on that tick. After two consecutive misses, the next tick lands at the lease boundary; the reaper can reclaim the task while its body is still running, allowing another run. A degraded warning with `fallback=failed` also means that tick did not renew leases and starts missed-tick reporting. One with `fallback=succeeded` does not. The 30-second missed-renewal reporting window persists across recovery. |
| `lease_renew_recovered` | INFO | On a pooled PostgreSQL database, renewal succeeded on its private connection again. Includes counts of successful fallback renewals and missed renewals during the degraded period. |
| `schedule_dispatched` | INFO | A recurring tick enqueued its task. |
| `schedule_tick_dropped` | WARNING | A tick was past its starting deadline and was not run. Carries `late_seconds`. Each worker reports a given tick once, not once per dispatch pass, so a schedule that stays droppable does not repeat the warning every second. |
| `schedule_row_skipped` | WARNING | A stored row holds a stored value django-ox cannot use, has incomparable boundaries, or cannot be built. Carries `schedule`, `schedule_pk`, `fields` and `reason` on full and locked dispatch reads. This includes `boundary_generation` at its column's maximum. Logged once, then at most once a minute per row per worker. Locked dispatch skips include a traceback only on the first line. |
| `schedule_dispatch_error` | ERROR | A schedule-scoped failure, database or not, from any schedule source. This includes a tick that cannot be derived or bounds that cannot be compared with the worker's clock. If a dispatch transaction was started, it rolled back and the same database connection remains usable. The rest of the pass continues. The schedule is retried under the usual due-tick and deadline rules. The first failure has a traceback; continued failures produce at most one summary per 60 seconds. Carries `schedule`, `database`, `error`, `failures` and `suppressed`. |
| `schedule_dispatch_recovered` | INFO | A schedule that had been logging `schedule_dispatch_error` on this worker committed a tick again, by enqueueing a task or recording a first-sighting anchor. Logged once per run of failures. Carries `schedule`, `database` and `failures`, the number of failed attempts in that run. |
| `schedule_dispatch_callback_failed` | WARNING | A `transaction.on_commit` callback registered by a `task_enqueued` receiver raised after the dispatch transaction committed. The task is enqueued, the tick is recorded and the dispatch is counted; the failure is the callback's. Carries `task_id`. |
| `schedule_dispatch_failed` | WARNING | A dispatch pass was abandoned. `category=database` covers `django.db.Error`, including `InterfaceError`; `unexpected_exception` covers other unhandled exceptions. Failed rollback, a changed session or an unusable connection also abandons the pass. An unusable connection is dropped; claiming still runs. Dispatch is retried one schedule interval later. Each category gets a first traceback, then summaries at most once per minute. Carries `worker_id`, `database`, `category`, `error`, `failures` and `suppressed`. Marker reads and boundary heals retain their own events. |
| `schedule_dispatch_resumed` | INFO | A dispatch pass completed after one or more abandoned passes. Logged once for the completed run of failures, covering both categories. Carries `worker_id`, `database` and `failures`, the total abandoned passes in that run. |
| `schedule_tick_unreadable` | WARNING | Worker: Schedule skipped; tick history was not treated as absent. No tick or task is created for it; other schedules continue. `phase=latest` means the newest tick within the pass's bound; `anchor` means the earliest tick defining a settings schedule's first sighting. Repair or remove the unreadable tick. Logged once, then at most once a minute per schedule per worker. Carries `worker_id`, `database`, `schedule`, `schedule_key`, `schedule_pk`, `phase`, `reason`, `tick_pk`, `failures` and `suppressed`. Pruning: `surface=prune` reports preserved unreadable ticks, one record per row for the first 100, then a summary with `unlisted`. Row records carry `database`, `schedule_key`, `tick_pk` and `reason`. Logging requires a `django_ox` handler; stderr lists the rows regardless. Admin: `surface=admin`, `phase=latest` reports an unreadable newest tick on list and change pages, and after Enable or Run once. "Unreadable tick history" replaces the Last tick value, without falling back to an older tick. Carries `database`, `schedule_key`, `schedule_pk`, `tick_pk` and `reason`; logged once, then at most once a minute per schedule per web process. |
| `schedule_tick_readable` | INFO | This worker read a schedule's tick history again after skipping it with `schedule_tick_unreadable`. Logged once per run of skipped passes. Carries `worker_id`, `schedule`, `schedule_key`, `schedule_pk`, `database` and `failures`, the number of skipped passes in that run. |
| `schedule_tick_history_removed` | WARNING | `ox_prune --purge-unreadable-ticks` removed an unreadable tick row. Logged per row as each batch commits, with `database`, `schedule_key`, `tick_pk` and `reason`. Logging requires a `django_ox` handler; stdout lists removed rows regardless. Removing history can repeat a tick or cause re-anchoring that skips the next tick. |
| `schedule_source_unavailable` | WARNING | The stored schedules or their change marker could not be read. A change marker holding a value that cannot be read is reported once, then at most once a minute while it remains unreadable. During that time, the worker reads the schedules in full at each reconcile interval instead of relying only on the last set it read. A database error on the marker read is reported on every dispatch pass while it lasts, and the worker keeps running on the last set it read. A database error during a full read stops the pass. A stream of this event right after a deploy can mean the code is running ahead of migration `0007`. |
| `schedule_lock_unavailable` | WARNING | The database gave up waiting for a lock another worker held: a stored schedule's row, or the tick row a settings-declared schedule's dispatch claims. MySQL's lock-wait timeout or a deadlock it resolved against this worker, SQLite's busy timeout, PostgreSQL's `lock_timeout` or a deadlock. The schedule is skipped this pass and its tick fires on a later one if still unclaimed. No traceback; a stream can indicate long dispatch transactions, often from a slow `task_enqueued` receiver. On MySQL with three or more dispatchers, a refused settings schedule can also produce 1213 deadlock warnings when the claimant rolls back and workers queued on its tick key deadlock; read these beside `schedule_dispatch_error` for the same schedule. |
| `schedule_boundary_healed` | INFO | A stored schedule's timing had changed without its activation boundary moving, so the boundary was moved onto the current timing. Expected after a bulk update; repeated for one schedule is not. |
| `schedule_boundary_heal_failed` | WARNING | The database refused the boundary move. That schedule cannot dispatch while healing is pending; other schedules continue. Healing is retried every dispatch pass. The first warning includes a traceback; later warnings summarize at most once a minute per row per worker. Carries `schedule_pk`, `error`, `failures` and `suppressed`. Check database errors, constraints, triggers, permissions and locks. |
| `schedule_unreadable_row_written` | INFO | Before this write, the schedule held a stored value django-ox could not use. `update_schedule`, including admin calls, paused or changed it. Carries `schedule_pk`, `database`, `operation` and `written_fields`. Logged on commit, never on rollback. Field names, not values, are recorded. Pausing does not establish that the stored values were repaired. |
| `schedule_admin_row_unreadable` | WARNING | An admin page or action encountered a stored value django-ox cannot use. Carries `database`, `schedule`, `schedule_pk`, `fields` and `reason`. Use the identified fields and reason to choose repair, pause or deletion. Logged once, then at most once a minute per row per web process. |
| `schedule_admin_datetime_fallback` | WARNING | The schedule admin showed a stored time in UTC because the active time zone cannot show it (an end late on 31 December 9999 east of UTC, a start early in year 1 west of it). Carries `field` and `zone`. At most once a minute per field and zone per web process. |
| `worker_error` | ERROR | The execution wrapper itself raised (an internal worker error, not a task failure). A connection-level outcome-write failure whose recovery on a new connection also failed is reported as `task_outcome_unrecorded` instead. |
| `worker_claim_released` | WARNING | A claim raised an error even though it had committed. This worker returned the row to `READY` and refunded 1 attempt. Includes `task_id`, `task_path`, `queue`, `attempt` after the refund, `worker_id`, `old_epoch`, `new_epoch`, `refunded_attempts` and `reason` set to `claim_outcome_unknown`. |
| `worker_claim_recovery_failed` | WARNING | A recovery read could not run or finish while `Worker.run()` was stopping, including when another claim of the same Worker remained in flight past the five-second claim-wait budget or began during the look. Includes a traceback; the exception text identifies claim interference. `claim_recovery` is always `expired`: the worker is stopping without another recovery retry. Rows the look released before giving up are `READY`, each logged as `worker_claim_released`. Any unrecovered row is then left to the reaper. |
| `worker_claim_recovery_expired` | WARNING | The recovery window passed before recovery completed, or a recovery read found a row whose lease the reaper could already take. `claim_recovery` is `expired`. Window expiry has no task id; a row-specific event includes `task_id`, `task_path` and `queue`. The reaper handles the row with the attempt still charged. |
| `worker_claim_release_refused` | ERROR | A row's history is inconsistent: `attempts` does not equal the number of `worker_ids`, or the last entry is not this worker. The row was not released and is left to the reaper. Includes `task_id`, `task_path`, `queue`, `attempts` and `worker_ids`. Report this as a defect. |
| `worker_poll_failed` | WARNING | A database error ended one pass of the poll loop. The pass is abandoned and retried on the next one; the worker keeps running. `claim_recovery` is `pending` while a recovery read is owed, or `null` otherwise. A failed recovery read prevents new claims for that pass. A steady stream of this event means database operations are failing, not merely slow. |
| `watchdog_error` | ERROR | The timeout watchdog failed while handling an armed attempt or cleaning up a batch's connection. Cleanup includes closing a private connection or returning a borrowed connection. A database error while closing the private connection is suppressed without this event. The watchdog thread continues. |
| `task_stuck_unrecorded` | WARNING | A timed-out attempt could not be recorded as failed. The worker recycles regardless, so the row is recovered by the reaper rather than by this write. |
| `watchdog_connection_unavailable` | WARNING | On a pooled PostgreSQL database, the timeout watchdog could get neither a private connection nor one from the pool. Logged once per batch. Every record in the batch fails and logs `task_stuck_unrecorded`. The worker recycles regardless. This event has no time-based rate limit. |
| `worker_drain_abandoned` | WARNING | A recycling worker stopped waiting on tasks that had not finished. Their leases expire and the reaper requeues them. Carries `pending`. |
| `claim_filter_sql_missing` | WARNING | Once per worker: a subclass overrides `claim_filter_q()` without `claim_filter_sql()`, so the single-statement PostgreSQL claim is given up for the path that applies the hook. |
| `worker_draining` | INFO | Shutdown began with tasks still in flight. |
| `worker_batch_empty` | INFO | Under `--batch`, a poll pass succeeded, claimed nothing, and left no task running. The worker drains and stops. A schedule-scoped failure does not prevent this event. An abandoned dispatch pass prevents it until a later dispatch pass completes. This event does not certify that every schedule dispatched. Carries `claimed`. |
| `worker_max_tasks_reached` | INFO | Under `--max-tasks`, the worker claimed its limit. It drains and stops. Carries `claimed`. |
| `worker_stopped` | INFO | The run loop exited. |
| `heartbeat_write_failed` | WARNING | A worker or supervisor could not update its heartbeat file. Logged once per writer and path, without a traceback. Never fatal; every later pass tries again. Carries `heartbeat_file` and `error`. |
| `heartbeat_invalidate_failed` | WARNING | The supervisor could not remove a slot's heartbeat file before starting or replacing it, or after observing its exit. Logged once per slot path, without a traceback. A regular file can still count as fresh until it ages out. A non-regular path fails that slot until it is removed; a path that cannot be inspected also fails that slot. The warning distinguishes these cases. Carries `heartbeat_file`, `worker_index` and `error`. |
| `supervisor_started` | INFO | `ox_worker --processes N` started its worker processes. |
| `worker_process_restarted` | WARNING | A worker process exited on its own and is being restarted. |
| `worker_process_recycled` | WARNING | A worker process exited with code 75 after a stuck task thread and is being restarted. Not counted against the restart cap. |
| `worker_process_stopped_early` | INFO | A stop signal reached a worker process before it had finished starting, so it died on the signal rather than draining. It had claimed no work, and the supervisor does not count it as a failure. |
| `supervisor_restart_cap` | ERROR | More than five deaths of one slot in a minute; the supervisor is stopping with exit code 1. |
| `supervisor_killed_workers` | ERROR | Worker processes still running five seconds after the second stop signal were sent SIGKILL. |
| `supervisor_stopped` | INFO | Every worker process has exited. |
| `worker_orphaned` | WARNING | A worker process found its supervisor gone and is draining. |

The four renewal connection events and `watchdog_connection_unavailable`
include `worker_id` and no traceback. They apply only to Django's
PostgreSQL pool.

`connection_pool_cannot_drain` is also specific to pooled PostgreSQL and
carries no traceback.

For `connection_pool_cannot_drain`, `worker_id` is present only on the
startup record. The record emitted by a sweep has no `worker_id`.

`database` is always present on `connection_pool_cannot_drain`, both at
startup and when emitted by a sweep.

`heartbeat_write_failed` and `heartbeat_invalidate_failed` also have no
traceback. Neither carries a `worker_id` key, including when a worker emits
`heartbeat_write_failed`.

On that path, connection-acquisition failures use the new events rather
than `lease_renew_failed`. Update alerts that previously relied on
`lease_renew_failed` alone. Renewal statement failures still use
`lease_renew_failed`.

Elsewhere, a failed connect during renewal still logs `lease_renew_failed`.
A failed connect while recording a stuck attempt logs
`task_stuck_unrecorded`.

| Key | Present on | Meaning |
| --- | --- | --- |
| `batch_id` | `batch_complete_serialization_retry`, `batch_completed`, `batch_reconcile_failed` | The batch identifier. |
| `failed_count` | `batch_completed`, `workflow_completed` | The number of failed batch members or workflow nodes. |
| `unattributed_count` | `batch_completed`, `workflow_completed` | The number of batch members or workflow nodes reported as unattributed. |
| `limit` | `rate_limit_closed`, `rate_limit_reopened`, `rate_limit_row_adopted`, `rate_limit_uncounted`, `concurrency_limit_blocked`, `concurrency_limit_unblocked` | The configured limit name: a rate limit on the `rate_limit_*` events, a concurrency limit on the `concurrency_limit_*` events. |
| `failures` | `rate_limit_closed` | The number of consecutive counting failures that caused admission under the limit to close. |
| `stored_as` | `rate_limit_row_adopted` | The name stored on the window row that the database collation treats as equal to the configured limit name. |
| `running` | `concurrency_limit_blocked`, `concurrency_limit_unblocked` | The number of covered RUNNING task rows the refresh counted. A `max: 0` limit is never counted, so its `concurrency_limit_blocked` event reports 0, whatever is RUNNING. |
| `max` | `concurrency_limit_blocked`, `concurrency_limit_unblocked` | The limit's configured `max`. |
| `row_count` | `workflow_backstop_skipped` | The number of rows the workflow backstop could not lock. |
| `table` | `workflow_backstop_skipped` | The table containing the rows the workflow backstop could not lock. |
| `workflow_id` | `workflow_complete_serialization_retry`, `workflow_completed`, `workflow_nodes_cancelled`, `workflow_reconcile_failed`, `workflow_records_repaired`, `workflow_release_skip_overflow`, `workflow_seal_serialization_retry`; conditionally on `workflow_reconcile_conflict_retry` and `workflow_release_skip_unqueued` | The affected workflow. On `workflow_reconcile_conflict_retry`, it is absent only for `oxpull_prune`'s scan-row cleanup. |
| `cancelled_count` | `workflow_completed`, `workflow_nodes_cancelled` | The number of cancelled nodes reported by the event. |
| `released_count` | `workflow_nodes_released` | The number of workflow nodes released. |
| `try_number` | `workflow_outcome_retry` | The try number for recording the workflow node's outcome. |
| `dropped_status` | `workflow_outcome_unrecorded` | The outcome status that could not be recorded. |
| `tries` | `workflow_outcome_unrecorded` | The number of tries made to record the workflow node's outcome. |
| `conflict` | `workflow_reconcile_conflict_retry` | The transaction conflict being retried: `deadlock` or `serialization_failure`. |
| `node_count` | `workflow_records_repaired` | On `workflow_records_repaired`, the number of node records repaired by the reconciler or `oxpull_prune`. |
| `task_count` | `workflow_release_deferred`, `workflow_release_skip_unqueued` | For a deferred release, the upper bound on task rows that could not be released. For a queue failure, the number of nodes that could not be queued for retry. |
| `dropped_count` | `workflow_release_skip_overflow` | The number of nodes not queued because the workflow's skip queue was full. |
| `attempt` | `batch_add_deadlock_retry`, `batch_add_serialization_retry`, `workflow_add_deadlock_retry`, `workflow_add_serialization_retry` | For the four `*_add_*_retry` events, the transaction attempt number, not the task execution attempt. |
| `visited_count` | `batch_reconcile_stopped`, `workflow_reconcile_stopped` | The number of sealed batches or workflows visited before the reconciler sweep stopped. |
| `unvisited_count` | `batch_reconcile_stopped`, `workflow_reconcile_stopped` | The number not visited before the sweep stopped. |
| `remaining_seconds` | `batch_reconcile_stopped`, `workflow_reconcile_stopped` | The remaining task-timeout budget when the reconciler stopped the sweep. |
| `event` | all events | The event name from the table above. |
| `worker_id` | Worker events except `heartbeat_write_failed`, `schedule_source_unavailable`, `schedule_boundary_healed`, `schedule_boundary_heal_failed`, `schedule_row_skipped` and `schedule_lock_unavailable` for a stored schedule; also `run_tasks_callback_failed`; includes `worker_claim_released` | Unique id of the worker emitting the record. With `--processes`, the slot number is the last part of the id. A Worker used in a process forked after its creation takes a new id in the child, retaining any `-<slot>` suffix; the parent keeps its id. An at-fork hook re-identifies the child. If the fork runs no at-fork hook, as with uWSGI's default, a pid check re-identifies it at its first `claim_one()`, claim, recovery look or `run()`; until then, the child's copy can still report the parent's id. Fork before claiming: handing an already-claimed row to a child for execution is unsupported, because the child's new id cannot renew the parent's lease and the reaper can requeue the row while the child runs it. This identity handling does not make arbitrary native forks safe. `ox_worker --processes` starts fresh children rather than forking them. Settings-declared `schedule_lock_unavailable` events carry this key. Records from `run_tasks()` use the drain worker's hostname-pid-random id, created for each call. `task_policy_inert` and `run_tasks_timeout_inert` omit this key. On `worker_claim_released`, identifies the worker that made the unconfirmed claim and released it. |
| `worker_class` | `claim_filter_sql_missing` | The Worker subclass's class name. |
| `claimed` | `worker_batch_empty`, `worker_max_tasks_reached` | Task attempts this worker claimed in its run, failed attempts and retries included. |
| `task_id` | Worker task events, including `worker_claim_released`, row-specific `worker_claim_recovery_expired` and `worker_claim_release_refused`; also `run_tasks_callback_failed`; absent from `run_tasks_timeout_inert` | The task's UUID primary key, as a string. Absent from `task_policy_inert`. Absent from `worker_claim_recovery_expired` when only the recovery window expired. |
| `task_path` | Task events, including `worker_claim_released`, row-specific `worker_claim_recovery_expired` and `worker_claim_release_refused` | Dotted path of the task function. Absent from `worker_claim_recovery_expired` when only the recovery window expired. |
| `queue` | Worker task events, including `worker_claim_released`, row-specific `worker_claim_recovery_expired` and `worker_claim_release_refused`; also `run_tasks_callback_failed`; absent from `run_tasks_timeout_inert` | Queue name. Absent from `task_policy_inert`. Absent from `worker_claim_recovery_expired` when only the recovery window expired. |
| `attempt` | Worker task events, including `worker_claim_released`; also `run_tasks_callback_failed`; absent from `run_tasks_timeout_inert` | Attempts consumed so far, including the current one. On `worker_claim_released`, the count after the refund, which can be 0. Absent from `task_policy_inert`. |
| `duration_ms` | `task_succeeded`, `task_retrying`, `task_failed`, `task_timed_out`, `task_stuck`, `task_lease_lost`, `task_outcome_reconnected`, `task_outcome_unrecorded` | Wall-clock duration of the attempt, in milliseconds. |
| `timeout_s` | `task_timed_out`, `task_stuck`; also `run_tasks_timeout_inert` | The timeout that applied, in seconds. On `run_tasks_timeout_inert`, this is the configured timeout in seconds, which the helper does not enforce. |
| `grace_s` | `task_stuck`, `timeouts_backstop_only` | `TASK_TIMEOUT_GRACE`, in seconds. |
| `reason` | `timeouts_backstop_only` | Why the backstop is the whole enforcement: `interpreter` or `tracing_tool`. |
| `reason` | `task_failed` | Why the task reached FAILED: `attempts_exhausted` or `backoff_declined`. |
| `reason` | `task_metadata_unsaved` | Why the metadata wasn't stored: `invalid` for a refused value, `too_large` for one over `METADATA_MAX_BYTES`, `write_failed` when the UPDATE raised. |
| `reason` | `worker_claim_released` | Why the unconfirmed claim was released: `claim_outcome_unknown`. |
| `tracer` | `timeouts_backstop_only` with `reason=tracing_tool` | How the worker's threads are being watched: `sys.settrace` when a trace function is installed, which does not say which tool installed it, or `sys.monitoring (NAME)` for a registered tool, which names itself. |
| `exception` | `task_retrying`, `task_failed`, `task_policy_error` | Exception class name of the task failure, not a callback failure. |
| `retry_in_s` | `task_retrying` | Retry delay in seconds, as a float. |
| `policy` | `task_policy_error` | The policy field that failed; currently `backoff`. |
| `error` | `task_policy_error` | What the callback did: raised, returned an awaitable, or returned an invalid value. A raised exception includes its traceback. |
| `backend` | `task_policy_inert`; also `run_tasks_timeout_inert`, and `task_metadata_unsaved` from `django_ox.testing.ImmediateBackend` | Test-backend alias. On `run_tasks_timeout_inert`, this is the TASKS alias passed to `run_tasks()`. |
| `declared` | `task_policy_inert` | Sorted list of explicitly declared policy field names. |
| `status` | `task_reclaimed` | Status after reclaim: `READY` (requeued) or `LOST` (out of attempts). |
| `count` | `task_reclaimed` without `task_id` | How many tasks that pass reclaimed. Present only on the batch record described above. |
| `held_by` | `task_reclaimed` | The worker that stopped refreshing the lock, from the row. `worker_id` on the same record is the reaper that noticed. Absent on the batch record, along with `task_id`, `task_path`, `queue` and `attempt`. |
| `dropped_status` | `task_lease_lost`, `task_outcome_unrecorded` | The status the dropped write would have set: `SUCCESSFUL`, `FAILED` or `READY`. |
| `outcome` | `task_outcome_reconnected` | Confirmed outcome status: `SUCCESSFUL`, `READY` or `FAILED`. `READY` means the failed attempt was recorded for retry with its backoff. |
| `already_written` | `task_outcome_reconnected` | Boolean. `true` when the new connection found the first write already committed; `false` when recovery wrote the outcome on the new connection. |
| `claim_recovery` | `worker_poll_failed`, `worker_claim_recovery_failed`, `worker_claim_recovery_expired` | Recovery state. On `worker_poll_failed`, `pending` means a recovery read is owed; otherwise `null`. With psycopg2, it is always `null` on `worker_poll_failed`. On `worker_claim_recovery_failed`, always `expired`: `Worker.run()` is stopping without another recovery retry. On `worker_claim_recovery_expired`, always `expired`. |
| `old_epoch` | `worker_claim_released` | The row's lease epoch before release. |
| `new_epoch` | `worker_claim_released` | The row's lease epoch after release: `old_epoch + 1`. |
| `refunded_attempts` | `worker_claim_released` | Number of attempts refunded by this release. Always 1. |
| `attempts` | `worker_claim_release_refused` | The stored attempt count on the row whose release was refused. No attempt was refunded. |
| `worker_ids` | `worker_claim_release_refused` | The stored worker-id history on the row whose release was refused. It must contain one entry per attempt and end with the recovering worker's id. |
| `schedule` | `schedule_dispatched`, `schedule_row_skipped`, `schedule_dispatch_error`, `schedule_dispatch_recovered`, `schedule_dispatch_callback_failed`, `schedule_tick_dropped`, `schedule_tick_unreadable`, `schedule_tick_readable`, `schedule_admin_row_unreadable`, `schedule_lock_unavailable` for a settings-declared schedule | Name from `SCHEDULES` or the stored row. Stored names escape control characters and are bounded to 200 characters. On `schedule_row_skipped` and `schedule_admin_row_unreadable`, an unreadable name may be `None`. |
| `schedule_pk` | `schedule_row_skipped`, `schedule_lock_unavailable` for a stored schedule, `schedule_boundary_healed`, `schedule_boundary_heal_failed`, `schedule_tick_unreadable`, `schedule_tick_readable`, `schedule_unreadable_row_written`, `schedule_admin_row_unreadable` | The stored schedule's row id. Absent for a settings-declared schedule, which has no row; on `schedule_tick_unreadable` and `schedule_tick_readable` it is `None` for one. |
| `scheduled_for`, `late_seconds` | `schedule_tick_dropped` | The tick that was dropped, and how late it was when the deadline rejected it. |
| `reason` | `schedule_row_skipped` | Why a full or locked read rejected the row. Stored-value reasons name the field, quote its bounded value and explain the problem, including a maximum `boundary_generation`. Unregistered task keys are identified against this process's registry. |
| `fields` | `schedule_row_skipped` | Fields rejected by the guarded reader, in model order, as a list. Includes a maximum `boundary_generation`. Empty for build failures, including unregistered task keys, or when the read cannot identify a field. |
| `reason` | `schedule_tick_unreadable`, `schedule_tick_history_removed` | Why the tick could not be read. Names the column and quotes the stored value, escaped and shortened. |
| `schedule_key` | `schedule_tick_unreadable`, `schedule_tick_readable`, `schedule_tick_history_removed` | Tick-history key: a settings schedule's name or `db:<pk>` for a stored schedule. Prune records escape control characters and bound it to 200 characters; an unreadable key is empty. |
| `phase` | `schedule_tick_unreadable` | Worker: `latest` for the newest tick within the pass's bound; `anchor` for a settings schedule's earliest tick. Admin: always `latest`. Absent from prune records. |
| `tick_pk` | `schedule_tick_unreadable`, `schedule_tick_history_removed` | Tick row's primary key. For worker `phase=latest`, looked up only when logging; `None` if missing or lookup fails. The schedule remains skipped either way. Anchor, admin and prune reads supply the key directly. |
| `surface` | `schedule_tick_unreadable` | What met the unreadable tick row: `prune` for `ox_prune`, `admin` for the schedule admin. Absent on a worker's record. |
| `unlisted` | `schedule_tick_unreadable` | On the last record of an `ox_prune` run that kept more than 100 unreadable tick rows: how many of them were not named one by one. |
| `category` | `schedule_dispatch_failed` | What abandoned the pass: `database` or `unexpected_exception`. |
| `written_fields` | `schedule_unreadable_row_written` | The names of the fields the write set, sorted. |
| `operation` | `schedule_unreadable_row_written` | `paused` for `enabled=False` alone; `changed` for any other update. |
| `database` | `schedule_unreadable_row_written`, `schedule_admin_row_unreadable` | The database alias the schedule is written through, which is the one the schedule admin reads. |
| `fields` | `schedule_admin_row_unreadable` | Fields rejected by the guarded reader, as a list, including a maximum `boundary_generation`. Empty when the read cannot identify a field. |
| `reason` | `schedule_admin_row_unreadable` | Why django-ox cannot use the stored values. Names rejected fields and their values, escaped and shortened, including a `boundary_generation` that has reached its column's maximum. |
| `field` | `schedule_admin_datetime_fallback` | The time that was shown in UTC: `start_time`, `end_time`, `created_at` or `updated_at`. |
| `zone` | `schedule_admin_datetime_fallback` | The active time zone that could not show it. |
| `queues` | `worker_started` | The worker's queues. |
| `concurrency` | `worker_started`, `connection_pool_too_small` | The worker's task-thread concurrency, set by `--concurrency`. |
| `database` | `connection_pool_too_small`, `worker_connection_hint`, `schedule_dispatch_error`, `schedule_dispatch_failed`, `schedule_dispatch_resumed`, `schedule_dispatch_recovered`, `schedule_tick_unreadable`, `schedule_tick_readable`, `schedule_tick_history_removed` | Worker: `--database`, or the alias used to write `OxTask`. Prune: the alias the command worked on. Admin: the schedule's write alias. |
| `vendor` | `worker_connection_hint` | Django's name for the database engine, such as `postgresql` or `mysql`. |
| `max_size` | `connection_pool_too_small` | The effective pool maximum. `pool=True` means 4. For a non-empty mapping, use `max_size`; if absent or `None`, use `min_size`, defaulting to 4. The sizing check skips values that are not an `int` of at least 1. It excludes booleans and floats such as `10.0`. |
| `recommended_max_size` | `connection_pool_too_small` | `concurrency + 1`: one pooled connection per task thread and one for the poll loop. This does not reserve fallback capacity or validate the server budget. |
| `unpooled_connections` | `connection_pool_too_small` | Worst-case additional private-connection budget per worker process in normal operation, not a count of open connections. Always 2: one for lease renewal and one possible timeout-watchdog connection. This does not count the additional private connection used for a stop-time recovery look. A worker whose tasks never use timeouts needs only the first. An absent timeout in `OPTIONS` alone does not establish that, because a task can declare its own. |
| `pending` | `worker_draining` | In-flight tasks at shutdown. |
| `processes` | `supervisor_started` | Worker processes the supervisor runs. |
| `worker_index`, `exit_code` | `worker_process_restarted`, `worker_process_recycled`, `supervisor_restart_cap` | Which slot exited and how. A negative code is the signal that killed it. |
| `worker_index` | `heartbeat_invalidate_failed` | The slot whose heartbeat file could not be removed. This event has no `exit_code`. |
| `heartbeat_file` | `heartbeat_write_failed`, `heartbeat_invalidate_failed` | The affected file path: `PATH` for a single worker, `PATH.i` for slot i, or `PATH.supervisor` for the supervisor. |
| `delay` | `worker_process_restarted`, `worker_process_recycled` | Seconds until the slot is started again. |
| `task_id`, `exit_code` | `worker_recycling` | The stuck task that started the recycle, and the code the worker will exit with, 75. |
| `restarts` | `supervisor_restart_cap` | Deaths of that slot inside the window. |
| `worker_indexes` | `supervisor_killed_workers` | The slots that were killed. |
| `parent_pid` | `worker_orphaned` | The supervisor pid the worker was started under. |
| `exit_code` | `supervisor_stopped` | The code the supervisor exits with. |
| `error` | `lease_renew_degraded`, `lease_renew_fallback`, `lease_renew_missed`, `watchdog_connection_unavailable`, `schedule_dispatch_error`, `schedule_dispatch_failed`, `schedule_boundary_heal_failed`, `heartbeat_write_failed`, `heartbeat_invalidate_failed` | Schedule dispatch and boundary heal: the exception class name of the latest failure. Heartbeat: the operating-system error text from the failed update or removal. Renewal and watchdog: the private-connection failure reason, except that a pool-first renewal tick reports that the pool was tried first and gives the remaining lease time. |
| `failures` | `schedule_dispatch_error`, `schedule_dispatch_failed`, `schedule_dispatch_resumed`, `schedule_dispatch_recovered`, `schedule_boundary_heal_failed`, `schedule_tick_unreadable`, `schedule_tick_readable` | Totals for the current run on this worker, including the first failure. Dispatch errors and heal failures count attempts per schedule. Dispatch failures count abandoned passes separately per `category`; resumed counts both categories together. Dispatch recovered counts that schedule's failed attempts. Worker tick-unreadable records count skipped passes; tick-readable records give the final total. Absent from admin and prune records. |
| `suppressed` | `schedule_dispatch_error`, `schedule_dispatch_failed`, `schedule_boundary_heal_failed`, `schedule_tick_unreadable` | Failures since the previous report that were not logged individually, including the attempt triggering a summary. Zero on the first report. Dispatch failures count separately per `category`. Tick records carry this only on workers. |
| `fallback` | `lease_renew_degraded` | `succeeded` if pooled renewal succeeded; `failed` if fallback did not renew the leases. |
| `fallback_error` | `lease_renew_degraded`, `lease_renew_missed`, `watchdog_connection_unavailable` | The fallback failure reason. On `lease_renew_degraded`, present when `fallback` is `failed`. A borrowed renewal statement failure is reported as "the renewal statement failed". |
| `missed` | `lease_renew_missed` | Missed renewal ticks since the last `lease_renew_degraded` or `lease_renew_missed` record, or since recovery if more recent. |
| `fallback_renewals` | `lease_renew_recovered` | Successful pooled renewals during the degraded period. |
| `missed_renewals` | `lease_renew_recovered` | Missed renewal ticks during the degraded period. |

`task_claimed` and `task_started` are DEBUG because they fire once per
attempt; run `ox_worker -v 2` (or set the logger to DEBUG) when you want
them. Everything a dashboard usually wants survives at INFO.

`task_lease_lost` should be rare. It means a worker went unresponsive long
enough for the reaper to take its task away, and the worker's own result was
dropped when it finally finished, because the row no longer belonged to it.
Treat a steady trickle as a signal that `LOCK_TIMEOUT` is short relative to
how long your workers stall, rather than as noise; the
[Production](production.md#tuning-lock_timeout) page covers the tuning.

`task_metadata_unsaved` reports a save of the metadata an attempt left
that was refused or raised. It says nothing about the attempt's outcome, which the
worker writes next, as the task body earned it. For `invalid` and
`too_large`, fix what the task leaves in `context.metadata`. For
`write_failed`, read the traceback, then the row: a write that raised may
still have landed. Both `task_metadata_*` events are provisional, with
[task metadata](configuration.md#task-metadata).

`throughput()` and `failure_rate()` count SUCCESSFUL and FAILED rows only. A
LOST task is not an outcome, so it is in neither number; read the `lost`
column from `queue_stats()` for it.

### Schedule failure isolation

Each schedule has its own transaction. Its isolation boundary includes the
future-tick coverage read, a stored row's lock and refresh, the tick insert,
the first-sighting anchor read and write, enqueue through the configured
backend, the tick's task update and commit. `task_enqueued` receivers run
inside that transaction.

An exception from this work is caught after rollback. Its class does not
decide whether the pass continues. The worker checks the same database alias
and session without reconnecting. Rollback must have succeeded, any enclosing
transaction must remain usable, and the same connection must answer
`SELECT 1`. A replacement connection does not establish recovery.

If those checks pass, the worker reports `schedule_dispatch_error` and
continues to the next schedule. This is a schedule-scoped failure. The
connection check establishes usability, not that the failure was caused by
invalid arguments or will recur. There is no consecutive-failure cutoff:
several failed schedules do not prevent an attempt at a later healthy one.

A failed rollback, changed session or unusable connection abandons the pass. So does a `django.db.Error` escaping a shared read, including the schedule source's full read or the tick-log read before traversal. Other unhandled exceptions report `schedule_dispatch_failed` with `category=unexpected_exception`; the worker continues. `KeyboardInterrupt` and `SystemExit` still stop it. The stored source's marker read and boundary heal retain separate handling and events. An unreadable tick skips its schedule without abandoning the pass. Any exception escaping dispatch leaves the pass incomplete.

An abandoned pass reports `schedule_dispatch_failed` and stops further
traversal. It does not undo earlier committed ticks. Normal batch-empty
completion remains blocked until a later dispatch pass completes. A pass
that traverses every schedule completes even when some schedules have
schedule-scoped failures.

Genuine duplicate-key races on the tick insert remain silent. Other integrity
errors there are reported as schedule failures if the connection checks pass.
Recognized lock contention remains `schedule_lock_unavailable`, without a
traceback. It is not rate-limited or counted as a schedule rejection. On
PostgreSQL, only `lock_timeout` (`55P03`) and deadlocks take this path. A
lock wait ended by `statement_timeout` (`57014`) is reported as
`schedule_dispatch_error` if rollback and the connection checks succeed, so
set `lock_timeout` below any `statement_timeout`.

A `transaction.on_commit` callback runs after the dispatch transaction has
committed. Its failure is `schedule_dispatch_callback_failed`. The committed
tick is not retried because its callback raised.

### Schedule failure reporting

`schedule_dispatch_error` reporting is limited per worker process, database
alias and schedule. A stored schedule is tracked by primary key, so renaming
it does not reset reporting.

The first failure in a run is logged at ERROR with a traceback, `failures=1`
and `suppressed=0`. Continued failures are counted. At most once per
60 seconds, measured from that schedule's last report with a monotonic clock,
the worker logs an ERROR summary without a traceback. `failures` is the total
for the run, `suppressed` counts failures since the previous report that were
not logged individually, and `error` is the latest exception class name.
The interval is fixed, not a setting. Only reporting is throttled.

`schedule_dispatch_recovered` is logged once when that schedule next commits
a tick on this worker. That can enqueue a task or record a first-sighting
anchor; an anchor does not also emit `schedule_dispatched`. If another worker
wins the tick, this worker does not report recovery yet. Reporting state is
bounded and local to the worker. A stored schedule's failure state survives a
pause and is dropped without an event only when the row is deleted. If a
paused row is fixed and resumed, its next successful tick commit on that
worker reports `schedule_dispatch_recovered`.

`schedule_dispatch_failed` uses the first-traceback and later-summary pattern at WARNING, per worker, separately for each `category`. A completed pass reports `schedule_dispatch_resumed` with the total abandoned passes across both categories. It ends the failure run; the next abandoned pass is reported in full.

`schedule_boundary_heal_failed` follows this pattern per stored row per worker. Only reporting is throttled; healing is retried every pass. Successful healing reports `schedule_boundary_healed`. Reporting state also clears if another writer moves the boundary, the row disappears, stops reading, or its fields refuse the digest. There is no separate heal-recovery event.

These events do not include schedule arguments as fields. The first traceback
includes the database's own error message, which can quote part of a rejected
value. For example, PostgreSQL can report `Token "Infinity" is invalid`.
Account for that when granting access to logs.

Alert on event names and structured keys, not message text. Read `failures`
and `suppressed` rather than treating each log line as one failed attempt.

## Monitoring recipes

- **Alerting.** Alert on `ready_count` and `oldest_ready_age` through `ox_health` thresholds or function calls, and on above-baseline `failure_rate`. Use last-claim age only for fleet alerts on steady-traffic queues. Keep throughput on dashboards; healthy values depend on offered load. Alert on `schedule_dispatch_error`, `schedule_dispatch_failed` and `schedule_tick_unreadable`. For stored schedules, also alert on `schedule_row_skipped`, `schedule_source_unavailable` and `schedule_boundary_heal_failed`. Failed marker reads use cached schedules without abandoning dispatch. Read `failures` and `suppressed`, not log-line counts. Rejected dispatch leaves no task or tick. `ox_health` cannot check schedules; neither `worker_batch_empty` nor batch exit 0 certifies every schedule dispatched.
- **Prometheus.** Mount `django_ox.urls` and scrape `/ox/metrics`, or
  register `django_ox.metrics.collector()` with a registry you already run.
  Both are covered [above](#prometheus).
- **journald.** Configure a level-aware journal handler, such as
  `systemd.journal.JournalHandler`, or syslog-priority prefixes so
  `journalctl -u ox-worker -p warning` selects retries, reclaims and
  failures. With the default stderr handler and systemd settings, all lines
  enter the journal at info priority. A timer can run `ox_health` for
  monitoring, including file-based loop-liveness checks. Keep process
  restarts under systemd's process supervision; the file check does not
  notify its watchdog.
- **Poisoned-task triage.** When `failure_rate` spikes, the rows have the
  forensics: filter FAILED rows and read `errors` (per-attempt
  tracebacks), `attempts` and `worker_ids` to see what died where. The
  admin page below shows the same fields, and the two actions close the
  loop once the cause is fixed.

### What `errors` holds

One entry per failed attempt, each with the exception's dotted class path and
its formatted traceback, plus one the reaper writes when it gives a lease up
with no attempts left. A successful attempt adds nothing, so the entries count
failures rather than runs. A traceback is whatever Python produced for that failure,
so if an exception message or a chained cause carried a connection string, a
token or a customer's data, that is what lands in the column: the same
material your application's own error reporting already receives. Treat the
column as you treat those reports.

Two things bound it. Each traceback is stored up to 16,384 bytes of UTF-8,
marker included, so one pathological failure cannot write an unbounded string
onto the row. Bytes rather than characters, because that is the unit the column
is sized in. And `ox_prune --include-failed` is the retention
control: FAILED and LOST rows are kept by default so tracebacks survive until
somebody has looked at them, and that flag is what eventually removes them.

The admin's task page renders `errors` in full to anyone who can open it, which
is a staff user with view permission on the model. If that is a wider audience
than your error reporting has, narrow the permission rather than the column.

## Retrying and discarding

Two operator actions live in `django_ox.actions`. Each is one
compare-and-set UPDATE on the row's status and lease number, so it either
moves the row from the state it read or does nothing and says so. Neither
touches a RUNNING row: that row belongs to the worker holding its lease,
and only the reaper takes a lease away.

```python
from django_ox import actions

actions.retry(result.id)  # True if the row was requeued
actions.discard(result.id)  # True if the row was closed
```

| Function | Accepts | Does |
| --- | --- | --- |
| `retry(result_id)` | FAILED, LOST, with fewer than 32767 claims | Sets the row back to READY for one more attempt, clears `run_after` so it is eligible at once, and sets `max_attempts` to `attempts + 1`. This is an operator override, not the task's declared budget. The count, `worker_ids` and every per-attempt traceback stay as they were, so the record still says what happened before. The lease number goes up, so a LOST row's last worker, if it is still alive somewhere, writes nothing over the retry. A row at the claim ceiling is left untouched and returns `False`. |
| `expire_lease(result_id)` | RUNNING | Sets the lease's expiry into the past so the next reaper pass reclaims the task; a renewal that lands before that pass restores the lease, so read the result and call it again if needed. The task itself keeps running; the lease number refuses its finish write once another worker holds the row, so this brings the ordinary reclaim forward rather than cancelling anything. For a lease granted with a timeout that turned out to be wrong: the row carries its own deadline, so changing the setting on the workers does not move it. |
| `discard(result_id)` | READY, WAITING, FAILED, LOST | Marks the row DISCARDED. A READY or WAITING task that is discarded never runs; a discarded FAILED or LOST task is not retried. The attempt records stay. |

`retry_many(selection)` and `discard_many(selection)` make the same move
for a queryset or a list of ids. They run one conditional UPDATE per
thousand rows inside one transaction and return `(changed, skipped)`. The
admin actions use them, so a select-across of a hundred thousand rows is a
hundred UPDATEs, and either all of it lands or none does.

`retry_many()` counts each row at the claim ceiling as skipped; other
eligible rows still move. The ceiling check is part of the same UPDATE
that would grant the extra attempt.

They sort the ids first and take the rows in primary key order. On
PostgreSQL and MySQL each UPDATE follows a locking read of its thousand
rows, which is one more statement per thousand. `ox_prune` takes rows in
the same order. So a bulk retry or discard of rows a prune is deleting
waits for the prune. Before, it could fail with a deadlock. The call locks
every row it was given, whatever its status, until it ends. A worker that
writes to one of those rows waits for it.

A deadlock is still possible with other writers. After one, a call made
with no transaction open starts again from its first row. It stops after
three attempts in all. Called inside a transaction of your own, it doesn't.
The error reaches you, and your transaction has to start over.

`ox_retry TASK_ID...` and `ox_discard TASK_ID...` run `retry_many()` and
`discard_many()` from the command line on the ids given. `--queue` skips
ids on any other queue, `--dry-run` reports what would move and writes
nothing, and `--format json` prints the counts as one object. Both
commands are provisional, as [API stability](stability.md#public-api)
lists. The flags are on the [Configuration](configuration.md#ox_retry)
page.

The actions write the table directly and send no `django.tasks` signal: a
discard finishes the result without `task_finished`, and a retry requeues
it without `task_enqueued`.

Both single-row functions return `False` for any other state, for an id
that is not in the table, and for a malformed id. `retry()` also returns
`False` when `attempts` is already 32767 or higher. `RUNNING` and
`SUCCESSFUL` rows are never matched, and `retry` never matches a `WAITING`
row. A retry that races a second retry of the same row, or a discard that
races a worker's claim, resolves to exactly one winner: the UPDATE pins
the lease number it read, and the loser matches zero rows.

A retried task is one more attempt, not a fresh set. If the new attempt
fails, the row is FAILED again with one more traceback, and can be retried
again. A task retried while its worker is still missing gets the same
treatment as any at-least-once task: make the body idempotent.

DISCARDED is the sixth value in the row's status column and reads as
`FAILED` through `django.tasks`, which has four statuses, so `is_finished`
is true and a loop polling the result ends. `queue_stats()` reports
it in its own `discarded` column, and `ox_prune` deletes discarded rows
with successful ones.

WAITING is the seventh value. It reads as `READY` through `django.tasks`, so
`is_finished` is false. There, `READY` only means the task hasn't finished.
It doesn't mean a worker can take it now. `OxTask.status` still says WAITING,
and `waiting_counts()` counts it. Workers never claim a waiting task,
`ox_prune` never deletes it, and retry skips it.

### The admin page

When `django.contrib.admin` is installed, django-ox registers the task
table with it. Nothing is added to a project without the admin. The
change list shows id, task path, queue, status, attempts, and the enqueue
and finish times, filters on status and queue, and searches by id and
path. The detail page is read-only. It shows the task's metadata and lays
out every attempt's traceback. The two actions, **Retry selected tasks**
and **Discard selected tasks**, call `retry_many` and `discard_many` on the
selection and report how many moved and how many were skipped for being in
a state the action does not accept.

The admin does not add, edit or delete rows. A hand-edited status would
bypass the lease, and a delete could take a row from under a running
worker; `ox_prune` is the way rows leave the table. The actions need
`change_oxtask`; viewing accepts either `view_oxtask` or `change_oxtask`.

Open **Queue overview** from the task change list. It shows one row per
queue with retained task rows: status counts, eligible READY tasks, the
oldest eligible task's age, throughput per minute, failure rate, and time
since the last claim.

READY includes deferred tasks; Eligible ready excludes them. Throughput and
failure rate cover the trailing five minutes. Both display a dash when no
task finished in that window. Status totals count retained rows, not
lifetime activity. An absent oldest eligible age displays a dash; no
recorded claim displays `never`. Last claim age is not a heartbeat or proof
that a worker is alive.

Each visit scans retained task rows, so cost grows with retention. The page
does not refresh automatically. It uses the database alias selected by
`router.db_for_write(OxTask)`, not the worker's `--database` flag. To show
rows processed by `ox_worker --database other`, that router selection must
also resolve to `other`.
