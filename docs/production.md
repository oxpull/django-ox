# Production

Run `manage.py ox_worker` as a foreground process under your process
supervisor. A worker started while the database refuses connections stays
up and polls until it returns. Failed passes are logged as
`worker_poll_failed`, and the connection is reopened.

Claim recovery runs only in `Worker.run()`, the loop used by `ox_worker`,
on PostgreSQL with psycopg 3, pooled or not, MySQL and SQLite. After a
claim raises a database error, the loop checks the worker's own
unconfirmed claims before claiming on a later pass, subject to the
shared-Worker rules below. It does not replay the failed claim or assume
that it rolled back. PostgreSQL with psycopg2 makes no recovery attempt;
a claim that committed without returning is left to the reaper.

A claim can commit on the database even though the worker receives an
error instead of its reply. On a connection the worker owns, in
autocommit, recovery checks for its own `RUNNING` rows that no claim
returned. It excludes every epoch of a row that is in flight, has been
handed off, or has an unsettled outcome. It never recovers another
worker's rows.

For each eligible row, recovery returns it to `READY`, clears its lease
and owner, increments `lease_epoch` by 1 and refunds 1 attempt. It removes
the worker's last entry from `worker_ids` and clears `started_at` only
if `attempts` reaches 0. Each update is conditional on the row's primary
key, `RUNNING` status, owner and the epoch read. Any worker can then claim
the row afresh. A row whose history is inconsistent is not released:
`attempts` must equal the number of `worker_ids`, and the last entry must
be this worker. A refusal is logged at ERROR as
`worker_claim_release_refused` and should be reported as a defect.

Recovery is limited to `LOCK_TIMEOUT` after the latest failed claim.
Each later failed claim refreshes that window, but does not extend any
row's lease. Recovery also checks each row against the reaper's own
lease-expiry predicate and clock. A row the reaper could already take
is left to it, even within the recovery window.

`Worker.run()` checks before claiming on the next poll pass unless
another claim of the same Worker is in flight. In that case it makes no
recovery read; if a claim begins before the look compares the claim
generation, it releases nothing. If a claim begins after that comparison,
the look still releases the orphans it read, but not that claim's row.
Either way, recovery stays pending, that pass claims as usual, and the
next pass looks again. Continuous claims on a shared Worker can keep
recovery pending beyond `LOCK_TIMEOUT`; the next look that passes the
in-flight check expires the window and releases nothing. The rows remain
subject to the reaper throughout.

If the database is still unreachable, recovery stays pending and is
retried on later passes until it succeeds or the window expires. A failed
recovery read ends that pass with `worker_poll_failed` and
`claim_recovery` set to `"pending"`; no new claim is made and no error is
raised to a caller.

The worker makes at most one recovery attempt when stopping, without
scheduling a recovery retry. It waits up to five seconds for claims in
flight on the same Worker. If that budget runs out, or a claim begins
during the look, it gives up with `worker_claim_recovery_failed`.
A look given up because a claim began after its claim-generation
comparison may already have released rows, each logged as
`worker_claim_released`, before logging `worker_claim_recovery_failed`.

On PostgreSQL with psycopg 3, pooled or not, the stop-time attempt uses a
private connection and a five-second budget covering that claim wait,
connection establishment and every reply. Host name resolution is outside
that bound and can exceed it. The private connection does not inherit a
session-level `lock_timeout` from the worker's existing connection and
can use its whole budget waiting on a locked table.

On MySQL, the stop-time attempt uses a private connection with five-second
connect, read and write timeouts. A shorter configured timeout is raised
to five seconds. These are per-operation limits, not one deadline for the
whole attempt. Host name resolution is outside these timeout bounds.
mysqlclient may retry a read, extending its effective read limit to 15
seconds. On SQLite, database waiting during the stop-time look is bounded
by the busy timeout, not by an overall recovery deadline. The five-second
claim wait applies on MySQL and SQLite too. PostgreSQL with psycopg2 makes
no stop-time recovery attempt.

A recovery error does not prevent shutdown. These recovery limits apply
only to the stop-time attempt. They do not bound shutdown as a whole.
Existing waits elsewhere can delay shutdown before the stop-time attempt
is reached, including MySQL claim-path reconnection. With psycopg_pool
3.3.0 or later, the pooled PostgreSQL recovery sweep runs no statements on
idle connections. The next pass can still wait for the pool's checkout
`timeout`, which defaults to 30 seconds. Lowering that timeout shortens
the checkout wait, but stopping can still wait for the stop-time recovery
look.

The legacy sweep on psycopg_pool 3.2.x is excluded from this improvement.
It still tests idle connections after every failed pass, and a test can
wait as long as a connection stays open without answering. Statements
elsewhere can also wait without limit. This change adds no shutdown
deadline.

The stored-schedule reader changed for psycopg2 and mysqlclient; follow the [upgrade checks](stored-schedules.md#upgrade-checks) before upgrading.

`Worker.run_once()` and `testing.run_tasks()` raise the claim's original
error at once, without an immediate recovery attempt or a pending recovery
read on the next call. A claim that committed stays `RUNNING` and is left
to the reaper, which requeues it with the attempt spent or marks it `LOST`
on the final attempt. The next call does not find that landed claim while
it remains `RUNNING`.

Threads sharing a Worker can claim concurrently. No lock is held across
a claim, including a subclass's statements after the base `claim_one()`
returns, so a database wait in one claim does not block another claim
through a Worker lock. A claim made through `run()`, `run_once()` or the
base `claim_one()` counts as in flight until its returned row is
registered. A short per-Worker lock protects this bookkeeping and is
never held across a database call. `ox_worker` does not share its Worker:
its loop claims and checks recovery on one thread.
On PostgreSQL and MySQL, a `run_once()` call inside its caller's atomic block
does not hold up lease renewal for the Worker's other tasks; see the SQLite
write-lock limit below.

Neither `run_once()` nor `run_tasks()` closes the failed claim's
connection for recovery or tests or discards idle connections in Django's
PostgreSQL pool. The caller's connection and session, including advisory
locks, temporary tables and `SET` values, are left as the claim left them.
With psycopg_pool 3.3.0 or later, the `run()` loop discards idle pooled
connections without testing them after a failed pass in which the driver
reports a connection held or opened by that pass as lost. Any other failed
pass leaves the pool alone. With psycopg_pool 3.2.x, the loop still tests
idle connections after every failed pass.

`run_once()` and `run_tasks()` perform no recovery either inside or
outside a caller's transaction. Inside `atomic()` or Django `TestCase`,
the claim belongs to the caller's transaction and rolls back with it.

`ox_worker --batch` does not finish while recovery is pending. On a shared
Worker, recovery deferred by another thread's claim does not hold the
batch open; the stop-time look waits up to five seconds for that claim.
If the claim is still in flight then, the look gives up with
`worker_claim_recovery_failed` and a row that landed is left to the reaper.
`--max-tasks` counts only claims
that returned; a claim that raised uses no slot. Rate-limit admission is
also counted only for a claim that returned, so a released row is counted
when it is claimed again.

No database statement is added to the ordinary task path. A recovery look
uses one SELECT over `RUNNING` rows filtered to this worker. It may make
follow-up SELECTs, by primary key, for rows belonging to excluded entries
that the first read did not return, with one SELECT per chunk of up to 500
primary keys. Recovery then uses one conditional UPDATE per eligible row.
Failed recovery reads may be retried on later passes. If a release commits
but its own reply is lost, there is no `worker_claim_released` event for
that release; the next read finds the row already `READY`.

With settings schedules, the worker opens its first connection during
polling. With `DatabaseScheduleSource`, a refused startup read logs
`schedule_source_unavailable`; the worker starts with an empty stored
schedule set and loads it on a later successful pass. Project startup
code, such as an `AppConfig.ready()` method that queries the database,
can still fail before the worker starts.

To support startup during database outages, `ox_worker` leaves database
system checks to `manage.py check --database <alias>`. A SQLite build
without JSON support fails `fields.E180`, which
`manage.py check --database <alias>` reports. The worker runs on that alias
anyway and logs nothing. A database with no django-ox tables reaches the
worker loop as a failing poll instead, and `check` does not report it.
`manage.py migrate --check --database <alias>` does, by exit status alone.
Run both for the alias before you start a worker on it. A configuration
error still stops a worker at startup. A process manager is still what
brings it back from a crash or a recycle. Run it under `Restart=always` (as
in the unit below). This page covers systemd, scaling, shutdown, the reaper,
and monitoring.

## Running under systemd

```ini
# /etc/systemd/system/ox-worker.service
[Unit]
Description=django-ox worker
After=network.target postgresql.service
Wants=postgresql.service

[Service]
Type=exec
User=app
Group=app
WorkingDirectory=/srv/myproject
Environment=DJANGO_SETTINGS_MODULE=myproject.settings
ExecStart=/srv/myproject/.venv/bin/python manage.py ox_worker --processes 2 --concurrency 4
Restart=always
RestartSec=5

# 1.4.0 and later: PostgreSQL pool max_size >= 5 per worker (10 pooled slots here).

# systemd sends SIGTERM on stop; the worker drains in-flight tasks and
# exits 0. Give the drain at least as long as your longest task before
# systemd escalates to SIGKILL. KillMode=mixed sends that SIGTERM to the
# supervisor alone, which forwards it once; the default of sending it to
# every process in the group would reach each worker twice, and a second
# signal is the force-exit.
KillSignal=SIGTERM
KillMode=mixed
TimeoutStopSec=300

[Install]
WantedBy=multi-user.target
```

```
sudo systemctl enable --now ox-worker
journalctl -u ox-worker -f
```

There are two ways to put several worker processes on one host. The unit
above uses `--processes 2`: one unit, one supervisor, two workers, and one
place to set the flags. The other is a template unit (`ox-worker@.service`
with the same `[Service]` body and `--processes 1`), started as
`ox-worker@1`, `ox-worker@2`, and so on, which makes each worker its own
unit with its own journal entry and restart counter.

Use `--processes` unless you need to stop, restart or give flags to one
worker at a time. A supervisor that restarts a dead worker in a second, with
one command to edit, is the common case. The template unit is the right
shape when the workers differ, for instance one unit per queue with its own
`--lock-timeout`, and for that a queue flag per unit says more than a
process count.

For optional loop-liveness monitoring, add `--heartbeat-file PATH` to
`ExecStart`. For the two-process unit above, run
`ox_health --heartbeat-file PATH --processes 2` as `app`. For a template
instance running `--processes 1`, omit `--processes` from the check and
give each instance its own `PATH`. The probe's process count must match
the worker's.

Use an absolute path in a pre-existing, dedicated directory writable by
`app`. Never share a path between independent workers or template
instances.

File checks can drive monitoring. They do not notify systemd's watchdog or
replace `Restart=always`, which restarts the process after exit. See
[heartbeat liveness](monitoring.md#freshness-and-database-isolation) for freshness
limits and failure modes.

## Running in containers

The worker is a foreground process that drains on SIGTERM, so it needs no
special entrypoint. Give the runtime longer than your slowest task before
it escalates to SIGKILL. A worker wedged in a database call may not enter
the drain and can need the full stop grace period before SIGKILL.

For 1.4.0 and later PostgreSQL pools, set `max_size >= 5` per worker (10
slots here). See
[pool sizing](#database-connections-and-postgresql-pooling).

Before starting this service, provision `/run/ox` as a dedicated directory
writable by the worker and private to this container. The worker does not
create the directory. Do not mount a heartbeat directory shared between
replicas. Run the probe as the worker's UID.

```yaml
services:
  worker:
    image: myapp:latest
    command: python manage.py ox_worker --processes 2 --concurrency 4 --heartbeat-file /run/ox/heartbeat
    stop_grace_period: 5m
    restart: unless-stopped
    depends_on:
      - db
    healthcheck:
      test:
        - CMD
        - python
        - manage.py
        - ox_health
        - --heartbeat-file
        - /run/ox/heartbeat
        - --processes
        - "2"
        - --max-heartbeat-age
        - "60"
      interval: 10s
      timeout: 15s
      start_period: 5m
      retries: 6
```

The worker and probe use the same absolute base path and process count.
With two processes, all three files must be fresh: the supervisor's file
and both slot files. The probe reads metadata only; it needs searchable
directories, not read access to the file contents.

These example thresholds allow startup time and several failed checks.
Choose the maximum age above the poll interval plus expected loop latency
and a scheduling margin. No heartbeat is written before the worker loop
starts. A replacement slot is missing during restart backoff, which grows
from 1 to 30 seconds, and during child startup. Adjust `start_period` and
`retries` for those timings.

**Plain Docker and Compose mark a container unhealthy; they do not restart
it merely because the healthcheck fails.** `restart: unless-stopped`
handles process exits, not an unhealthy status.

Docker's default grace period is 10 seconds, which will kill a worker mid-task
and leave the reaper to clean up. `stop_grace_period` is the container
equivalent of `TimeoutStopSec`. On Kubernetes it is
`terminationGracePeriodSeconds` on the pod spec.

`--processes` keeps the container count down on a host, with one command
and one probe per container. The supervisor restarts children that exit;
the file probe detects stopped or wedged children. An orchestrator acting
on a failed probe restarts the container and every slot in it. One worker
per container, scaled through the replica count, gives each worker its
own health status, restart accounting and restart scope.

A file probe checks local heartbeat files independently of the database.
It detects stopped or wedged worker loops, a dead supervisor, missing or
replaced slots, and stale files caused by write failures. A passing probe
means every expected controlling loop has advanced recently. Use separate
checks for task progress and database availability. See
[heartbeat liveness](monitoring.md#freshness-and-database-isolation)
for freshness sizing and database-stall restart tradeoffs.

With no flags, `ox_health` checks database availability. Keep dependency
checks separate from liveness restarts, and put queue thresholds in fleet
alerting. The file probe itself makes no database calls, but project Django
startup must also be database-free. See
[which check goes where](monitoring.md#health-checks-ox_health) for the
complete semantics and Kubernetes example.

Run migrations before rolling any process that imports django-ox, web
processes included: `enqueue()` writes every column the current schema has.
Run them as an init container or a job, not from the worker itself; several
workers starting at once would race the same migration.

A release then runs in this order:

1. Install the new code.
2. Run `migrate`.
3. Run `python manage.py ox_health --task-paths`.
4. Roll the workers.

Step 3 exits 1 and names every READY or WAITING task path the new code no
longer imports, before a worker claims one of those rows and fails it. See
[Renaming a task](#renaming-a-task).

## Renaming a task

A row stores the dotted path of its task when it is enqueued, and a worker
imports that path when it claims the row. Renaming a task, or moving it to
another module, leaves every READY and WAITING row enqueued under the old
name unable to run: the worker records an ImportError against it.

Keep the old name bound to the new task until those rows have drained, for
example with `old_name = new_name` left in the old module, and remove it in a
later release. Rows that are RUNNING already imported their task; finished
rows are not run again.

`python manage.py ox_health --task-paths` checks this before workers roll. It
reads each distinct task path among READY and WAITING rows, with its row
count, in one grouped query, and imports each path under the rule the worker
applies: the path must resolve to a django.tasks Task. Every path that fails
is reported with its row count and exception class, and the command exits 1.
Under MySQL's case-insensitive collations the check can miss a rename that
changes only letter case: rows left under the old spelling are grouped with
rows under the new one and checked under one spelling. Keeping the old name
bound, as above, covers that case.
`--queue` and `--database` scope the read as for the other database checks.
Importing a task module runs the same import side effects as worker startup.
Keep import-time output out of task modules: anything they print at import
lands on stdout ahead of the `--format json` object.

## Running as a job

For cron and job runners, `--batch` stops after an error-free polling pass
observes no claimable task, claims nothing, and began claiming with no local
tasks in flight. If a dispatch pass was abandoned, a later pass must complete
first. A pass completes when it has traversed every schedule, even if some
had schedule-scoped failures.

`--max-tasks N` stops after N claimed attempts, including failed attempts
and repeat claims of retries; without `--batch`, an empty queue does not end
the run. Combined, the first completion condition reached stops further
claims and drains in-flight tasks. Reaching `--max-tasks` ends the run even
if a dispatch pass was abandoned. Normal completion exits 0 even if task
attempts or individual schedule dispatches failed. Exit 0 means the batch
finished, not that every schedule enqueued. Recycling and forced shutdown
retain their existing exit codes.

```
python manage.py ox_worker --batch --concurrency 4
```

"Nothing to claim" is a point-in-time observation by this worker, not a
guarantee that the queue is empty or a workflow is complete. Future
`run_after` tasks, backed-off retries, locked tasks and tasks excluded by
claim filters may remain. With the optional `oxpull` app,
[rate-limited](features/rate-limiting.md) READY tasks and WAITING
[workflow](features/workflows.md) children may remain too.
A pass that sees due tasks but loses them all to other workers isn't empty,
and the worker polls again. Immediately eligible follow-up work committed
before a local task finishes can be picked up on a subsequent pass, unless
another stop condition wins. Batch mode does not wait for later commits,
schedule ticks or reconciler hand-offs; arrange another run or use a
long-running worker for that work.

Schedules dispatch only while a worker runs. A batch checks them when it
starts and keeps checking while it runs. Each schedule then enqueues only its
most recent missed tick. A schedule that ticks more often than the job runs
skips the ticks in between. A run that sees a schedule declared in settings
for the first time records its current tick without enqueuing it; a stored
schedule fires its first due tick. Use a long-running worker for more
frequent schedule checks, but missed ticks are still coalesced; this does not
guarantee that every tick runs. See [Missed ticks](recurring-tasks.md#missed-ticks).

Failed polling and abandoned dispatch passes do not count as empty batch passes. An unreachable server, lost or changed session, failed shared read, failed rollback or unusable connection causes retries. Other unhandled dispatch exceptions now do too: unlike 1.8.0, they log `schedule_dispatch_failed` with `category=unexpected_exception` instead of ending the worker with exit 1.

The batch keeps claiming queued work and retries dispatch once per schedule interval. Draining the queue does not end it while dispatch remains owed. Normal completion requires a completed dispatch pass and the usual drain and idle conditions. This includes a custom schedule source whose store fails after startup. Direct calls to `dispatch_schedules()` still raise. There is no failure threshold or new exit code; stopping the batch can return 0 despite continuing dispatch failures.

A failure inside one schedule's transaction is reported as
`schedule_dispatch_error` at ERROR if rollback succeeds and the same
connection remains usable. The worker then continues to later schedules, and
the batch exits 0 once its normal completion conditions hold. This includes
refused writes caused by a full disk or tablespace, revoked grants or a
read-only target, so alert on `schedule_dispatch_error`. If a schedule's
dispatch repeatedly ends the session, for example through an oversized MySQL
packet or a receiver that exceeds an idle-in-transaction or wait timeout,
each pass is abandoned at that schedule, preventing later schedules from
being reached and holding the batch open. `schedule_dispatch_failed` does
not identify the schedule being processed.

Alert on `schedule_dispatch_error`, `schedule_dispatch_failed` and `schedule_tick_unreadable`. For stored schedules, also alert on `schedule_row_skipped`, `schedule_source_unavailable` and `schedule_boundary_heal_failed`. Alert regardless of batch exit. Each invocation starts a new worker: continuing schedule failures get a first-failure traceback each run, and `schedule_dispatch_recovered` does not carry across runs. Alert on `schedule_dispatch_error` in each run. Give the job runner its own timeout for database, schedule-source and package faults. Clean termination does not prove successful dispatch.

Both flags run a single process. `--processes` above 1 is rejected, because
the supervisor restarts a worker that exits on its own; for more throughput in
one job, raise `--concurrency`, or run several jobs.

## Graceful shutdown

On SIGTERM or SIGINT the worker:

1. Requests a stop to claiming new tasks.
2. Once the current poll pass returns, drains in-flight tasks.
3. Closes its database connections and exits with code 0.

A configured heartbeat file is updated at the head of every drain pass,
which runs every 0.25 seconds. A long-running task does not by itself make
the drain heartbeat stale.

The heartbeat does not bound shutdown. If the main loop is wedged in a
claim or another call that never returns, the first signal sets the drain
flag but the loop cannot act on it. A second signal or SIGKILL is needed.

For PostgreSQL connections that stay open without answering, use libpq's
socket-level timeout settings as mitigation: `keepalives`,
`keepalives_idle`, `keepalives_interval`, `keepalives_count` and
`tcp_user_timeout`. Set them through the database alias's `OPTIONS`.
They apply to every connection opened for that alias, pooled or not.

Their effectiveness depends on the failure mode and platform support.
They do not impose a statement or shutdown deadline. A proxy or load
balancer that continues acknowledging traffic at the TCP level can
defeat this mitigation even when the database never answers. In a local
test with such a relay, waits remained in place after 40 seconds with
keepalive settings and with `tcp_user_timeout`. Those tests do not
establish how quickly either setting detects real packet loss.

A second signal forces an immediate exit, code 130. Whatever was running
is abandoned mid-flight. The reaper on a surviving worker reclaims it
later, and it counts as a failed attempt.

One other exit code exists. A worker exits 75 when it recycles itself after
a task thread that its timeout could not stop; see
[Task timeouts](#task-timeouts). A process manager on `Restart=always` or
`Restart=on-failure` restarts it either way.

This maps directly onto rolling deploys: install the new code, run `migrate`,
run `ox_health --task-paths`, then roll workers by sending SIGTERM, waiting,
and starting the new version. Set the process manager's kill escalation
(`TimeoutStopSec` above) relative to your longest task, while allowing for
calls that may not return. One caveat for the upgrade from 1.1.0, in the
changelog under the 1.2.0 migration note: a settings schedule first seen
while both versions are running can be anchored twice, and its second tick
does not fire.

With `--processes` above 1, the signal goes to the supervisor, and SIGHUP
counts as well as SIGTERM and SIGINT. The sequence is:

1. First signal: the supervisor forwards SIGTERM to every worker process
   and waits for each to drain. It exits 0 when all of them did, otherwise
   with the first non-zero code. A worker process cannot act on a signal
   until it has installed its handler, which is after Django is imported,
   so a stop that lands in that window kills it outright. It had claimed
   no work, so the supervisor logs `worker_process_stopped_early` and
   still exits 0. A restart, or a deploy that rolls twice, is not a
   failure to report to the process manager.
2. Second signal: forwarded again, which is the force-exit on each worker.
   A worker that cannot act on it (stopped, stuck in a C call) gets five
   seconds, then SIGKILL, logged as `supervisor_killed_workers` at ERROR.
3. A third signal sends the SIGKILL at once.

Send the signal to the supervisor only. A worker that also receives the
terminal's copy of a Ctrl-C has seen two signals. That is why each worker
runs in its own process group, and why the systemd unit above sets
`KillMode=mixed`.

A worker whose supervisor dies without signalling it (SIGKILL, an OOM kill)
does not run on as an orphan. On Linux the kernel sends it SIGTERM the
moment the supervisor exits (`PR_SET_PDEATHSIG`), so it drains through its
ordinary signal path. Everywhere else, the worker notices within one poll
interval that its parent pid is no longer the supervisor's, logs
`worker_orphaned` at WARNING, drains and exits. A worker whose supervisor
is already gone when the worker finishes starting makes the same check
before its first poll, and exits having claimed nothing.

## Scaling out

Run as many workers as you need, on as many hosts as you need, pointed at
the same database. No coordinator, no leader election. Two things make
concurrent workers safe:

- **Claiming is atomic.** On PostgreSQL a claim is one
  `UPDATE ... WHERE id = (SELECT ... FOR UPDATE SKIP LOCKED) RETURNING`
  statement; on MySQL 8+ it is `SELECT ... FOR UPDATE SKIP LOCKED` inside a
  short transaction. Either way workers step past each other's rows rather
  than queueing behind them, so throughput scales with the workers you add.
  Databases without `SKIP LOCKED` claim through an optimistic
  compare-and-set, which is atomic everywhere and gives one worker at a time
  the head of the queue; [PostgreSQL, MySQL or SQLite](#postgresql-mysql-or-sqlite)
  says where to spend concurrency there.
- **Recurring schedules need no dedicated node.** Every worker dispatches;
  a unique constraint stops two workers enqueueing the same tick. See
  [Recurring tasks](recurring-tasks.md#many-workers-one-tick).

Workers can also be split by queue: run
`ox_worker --queues emails --concurrency 8` next to
`ox_worker --queues default` to isolate slow or bursty workloads.

To drive the replica count from queue depth on Kubernetes, see
[Autoscaling workers with KEDA](keda.md). It is a runnable example that scales workers from zero on
`django_ox_ready_tasks`.

### Threads and processes

`--concurrency N` is a thread pool inside one process. That fits the
common Django task profile: email, HTTP calls to third parties, ORM work.

`--processes N` runs N worker processes under a supervisor, each with its
own thread pool. With `--heartbeat-file PATH` and N greater than 1, the
expected files are `PATH.supervisor` and `PATH.0` through `PATH.N-1`.
The probe must use the same base path and process count. With one
process, only `PATH` is expected; thread count does not add heartbeat
files.

See [heartbeat liveness](monitoring.md#local-heartbeat-files) for the file
contract, freshness budget and database-hang restart tradeoff. These
files report controlling-loop liveness, not task progress. A slot whose
supervisor has died stops updating its file even while it drains
in-flight tasks.

For CPU-bound tasks the GIL makes threads the wrong tool; use
`--processes N` there, with `--concurrency 1`, and the same command on one
host gives you N interpreters.

```
python manage.py ox_worker --processes 4 --concurrency 1
```

Each process is a complete worker with its own database connections, lease
renewal and reaper, and its own worker id with the slot number on the end, so
`worker_ids` on a task row says which process ran it. Nothing is shared
across the processes except the database: the supervisor starts each one as a
fresh interpreter running `ox_worker --processes 1` with the same flags, so a
worker under the supervisor is the same code as a worker started by hand. The
supervisor itself never opens a database connection.

The children start the way the supervisor was started. `python
/srv/app/manage.py ox_worker --processes 2` from any working directory runs
`/srv/app/manage.py` again for each child; `django-admin` or `python -m
django` runs `python -m django` with `DJANGO_SETTINGS_MODULE` set in the
child's environment. `--settings` and `--pythonpath` are passed on, and the
children inherit the supervisor's working directory.

A worker process that exits, whatever the cause and whatever the code, is a
death: a crash, a kill, and a clean exit 0 all count the same, because a
worker is meant to run until told to stop. The supervisor restarts the slot
and logs `worker_process_restarted` with the exit code at WARNING. Its
in-flight tasks go through the ordinary lease path: the reaper on a
surviving process takes them back after `LOCK_TIMEOUT`. The restart policy
is per slot:

- The first restart comes after one second. Each further death within 60
  seconds of the slot's last start doubles the delay (1, 2, 4, 8, 16, 30
  seconds, capped at 30). A slot that has run for 60 seconds starts the
  sequence over at one second.
- More than five deaths of one slot inside one minute stops the supervisor:
  it logs `supervisor_restart_cap` at ERROR with the slot index, drains the
  other workers, and exits 1 whatever the children's own exit codes were, so
  a unit on `Restart=on-failure` restarts it too. A worker that cannot stay
  up hands the fault to the process manager and its restart policy rather
  than logging a restart a second forever.
- Because the count is per slot, every worker dying at once (a database
  restart, a deploy that changes a connection string) is one restart each,
  not a trip. Six workers that all die in the same second all come back a
  second later.

`--processes` is POSIX-only; on Windows run one `ox_worker` per process. It
does not replace a process manager: the supervisor is a foreground process
that expects to be restarted itself, like the single worker.

### Database connections and PostgreSQL pooling

The sizing below is for django-ox 1.4.0 and later. Before 1.4.0, give workers
pools of at least `concurrency + 2`, or `concurrency + 3` with task timeouts,
or disable their Django pool. Keep that budget until every old worker has
stopped.

Django's PostgreSQL connection pool has a separate budget for each worker
process and database alias. Set the worker alias's `max_size` to at least
`concurrency + 1`: one connection per task thread and one for the poll loop.

This is a task-thread and poll-loop baseline, not a deployment safety check.
It does not reserve a pooled connection for renewal fallback.

Each `--processes` child has its own pool. The supervisor opens no database
connection.

#### Budget server capacity

With Django's PostgreSQL pool, lease renewal uses a connection outside the
pool, in addition to `max_size`. The timeout watchdog can use a second
private connection whenever an attempt has a timeout. That timeout can
come from the task declaration, not just `TASK_TIMEOUT` or `TASK_TIMEOUTS`.
With psycopg 3, a worker stopping with recovery pending opens one more
private connection outside the pool for its stop-time recovery look.

Budget up to `max_size + 2` server connections per worker process during
normal operation, and `max_size + 3` during a stop-time recovery look.
These are worst-case budgets, not counts of open connections. A worker
whose tasks never use a timeout needs only the baseline private connection
during normal operation, for `max_size + 1`, and up to `max_size + 2`
during a stop-time recovery look. An absent timeout in `OPTIONS` alone
does not establish that tasks never use a timeout. Check PostgreSQL
`max_connections` and role connection limits before upgrading.

Lease renewal normally uses a private connection outside the pool. The stock
worker opens it on the first renewal tick with work in flight. It reuses the
connection until shutdown or a renewal failure closes it.

For timed attempts, the watchdog normally uses a second private connection
to record stuck attempts. It closes that connection at the end of the batch.
A borrowed connection is returned instead. The watchdog thread exits after
one second with nothing to watch.

Keep this private-connection capacity available. Pool fallback provides
resilience, not free capacity. The startup pool-size warning budgets both
private connections because it cannot rule out task-declared timeouts.

Calculate the server budget across all worker processes and database
aliases. Include web processes, other services, administrative clients,
connections opened by tasks, and other database clients. Account for
PostgreSQL's reserved slots and role connection limits. Reserved slots
that the worker's role cannot use are not worker capacity.

For example, two worker processes with `max_size=5` need a worst-case budget
of 14 worker connections in normal operation and 16 while both make a
stop-time recovery look. If no task either worker runs has a timeout,
12 suffice for the workers in normal operation, and 14 during that look.
These totals exclude all other clients and
unusable reserved slots. A separate database alias needs its own budget,
even when it connects to the same PostgreSQL server.

A pool size of `concurrency + 1` does not prove that the deployment has enough
connections. Startup cannot see available server slots. Runtime degraded
warnings report private-path failures that startup cannot detect.

#### Configure the pool

The `concurrency + 1` baseline below is for django-ox 1.4.0 and later.
Before 1.4.0, workers need at least `concurrency + 2` pooled connections,
or `concurrency + 3` with task timeouts. For the `--concurrency 4` example,
that means `max_size` at least 6, or 7 with task timeouts, until every old
worker has stopped.

For the `--processes 2 --concurrency 4` examples, keep the worker command
unchanged and set `max_size` to at least 5 on the worker's database alias.
For example, if the worker uses `default`:

```python
DATABASES["default"]["CONN_MAX_AGE"] = 0
DATABASES["default"].setdefault("OPTIONS", {})["pool"] = {
    "min_size": 4,
    "max_size": 5,
}
```

Django requires `CONN_MAX_AGE = 0` when using its PostgreSQL pool.

This example leaves no pooled spare when all four task threads and the poll
loop hold connections. Allow additional pool capacity if fallback must work
under that load. Include that capacity in the server budget too.

`"pool": True` uses an effective maximum of 4. For a non-empty pool mapping,
the startup check reads `max_size`. If it is absent or `None`, it reads
`min_size`, defaulting to 4. An empty mapping does not enable pooling.

The `--concurrency 4` examples warn with `"pool": True`. The
`--concurrency 8` example needs at least 9 pooled connections for its task
threads and poll loop.

#### Renewal deadline and pool fallback

When renewal needs a private connection, its connection-establishment
deadline is the smallest of:

- 5 seconds.
- The worker's renewal interval.
- A positive `OPTIONS["connect_timeout"]`, if configured.

The default renewal interval is `max(LOCK_TIMEOUT / 3, 0.1)` seconds. With
the default lease, the private-connect budget is 5 seconds. With
`--lock-timeout 6`, it is 2 seconds.

This deadline limits connection establishment, subject to the DNS exception
below. It does not bound Django's post-connect setup queries or renewal
statements.

If the private connection cannot be opened, renewal tries to borrow a
connection from the pool for that tick. The checkout wait is at most 100 ms.
The connection is returned after the tick, including on failure. It never
becomes the renewal thread's private connection.

When no private connection is open and little lease time remains, renewal
tries the pool first. If that fallback does not renew the leases, it still
tries its private connection. A successful pool-first renewal does not try
the private path on that tick.

An already-open private connection is reused. A failed renewal statement
logs `lease_renew_failed`. A statement failure on the private connection
closes it and does not trigger a pool fallback on that tick.

Every idle tick calls `renew_leases()` once without first opening a private
connection. The stock method returns 0 and opens no connection when idle.
Custom `WORKER_CLASS` overrides retain their idle-tick calls. An override
that queries can acquire a connection under the tick's connect deadline.

Each tick is scheduled from the start of the previous tick. Ticks do not
overlap. After an overrun, the next tick starts immediately and becomes the
new scheduling anchor. Missed scheduling slots do not produce catch-up
ticks. Waiting remains interruptible by shutdown.

This intentionally changes the cadence for unpooled workers too. A tick no
longer adds a full renewal interval after its work finishes. At leases of
15 seconds or less, persistent connection stalls can therefore leave no
wait between renewal ticks, each of which may try both connection paths.

The connect budget does not bound the whole tick. A tick that spends its
full interval opening a connection can then spend up to another 100 ms
waiting for pool fallback. DNS, setup queries, statements, and scheduling
delays can extend it further.

Fallback requires an available pooled connection. If every task thread and
the poll loop hold a connection in a pool of `concurrency + 1`, there is
nothing to borrow. Private-connect failures and pool exhaustion can still
leave leases unrenewed.

#### Watchdog connections

The timeout watchdog tries its private connection first. Its connect budget
is 5 seconds, shortened by a smaller positive `OPTIONS["connect_timeout"]`.
The renewal interval does not cap the watchdog's budget.

If that connection cannot be opened, the watchdog tries the pool with a
checkout wait of at most 100 ms.

The watchdog runs at most one acquisition sequence per batch. A batch also
includes attempts whose grace expires while the watchdog is acquiring the
connection or recording attempts. This does not change which attempts
qualify as stuck or how the worker recycles.

Connection acquisition delays recycling by at most one bounded acquisition
sequence per batch, subject to the DNS and post-connect setup limits below.
The watchdog does not repeat that sequence for each stuck attempt. It does
not reconnect between records if the batch's connection breaks.

This is not a deadline for recycling. Recording statements are not bounded
by the connection deadline.

The watchdog closes its private connection or returns its borrowed connection
at the end of the batch. Cleanup failures log `watchdog_error`, except that
a database error while closing the private connection is suppressed without
that event. The watchdog thread continues.

If neither path supplies a connection, the watchdog logs
`watchdog_connection_unavailable` once for the batch. Every record in that
batch fails and logs `task_stuck_unrecorded`. Recycling proceeds regardless.

#### Connection timeout limits

One private-connection deadline covers all hosts in a multi-host `HOST`.
A stalled first host can consume the whole budget, leaving a healthy later
host untried.

While the first host keeps blackholing new connections, renewal remains
degraded on every tick. This does not mean a WARNING is logged on every tick.
With no spare connection in the pool, renewals fail and the leases expire.

Raw psycopg 3.2 and later use separate timeouts for connection attempts and
can proceed to a later host after a timeout. Raw psycopg 3.1 also stops at a
stalled first host. Do not rely on a later host being tried within the
worker's shared deadline.

Synchronous DNS resolution can block beyond the deadline on every supported
version. On psycopg 3.2 and later, tests confirm that an expired deadline
prevents the socket connection after resolution returns. On psycopg 3.1,
code inspection shows that libpq resolves the name and starts the socket
connection in the same first step; the socket is then closed at the
deadline. This behavior was not tested on 3.1.8. A deadline that has already
passed is rejected before another host-name lookup starts.

The deadline is not an unconditional wall-clock bound. It does not interrupt
synchronous DNS or cover Django's post-connect setup queries. It also does
not bound renewal or stuck-attempt recording statements.

Nothing needs setting for renewal or the watchdog. To bound task and
poll-loop connects, set `OPTIONS["connect_timeout"]` on the database alias.
A positive value below 5 seconds also shortens private deadlines when it
is below their existing budget. The
private-path deadlines do not apply to task or poll-loop connections.
Connection-establishment timeouts are separate from pool checkout timeouts
and query timeouts.

Do not rely on `PGCONNECT_TIMEOUT`. Psycopg 3.1.8 and 3.1.12 ignore it. The
private renewal and watchdog paths use an explicit connection timeout and
their own deadline.

#### Startup warning and failure limits

The worker emits `connection_pool_too_small` at WARNING level when the
effective pool maximum is below `concurrency + 1`. It checks the worker's
database alias once per `Worker.run()`, after `worker_started` and before
threads start. Each `--processes` child performs its own check.

The warning does not resize the pool or refuse startup. It does not inspect
other aliases, connections opened by tasks, or available server slots.

The check accepts only an `int` of at least 1, excluding booleans. Other
values receive no sizing warning. This includes whole-valued floats such
as `10.0`, which psycopg_pool accepts. Pool validation remains separate.

The worker also emits `connection_pool_cannot_drain` at WARNING level
when its PostgreSQL pool has no `ConnectionPool.drain()` method. This
method requires psycopg_pool 3.3.0 or later. The startup check runs once
per `Worker.run()`, after `worker_started` and the pool-size check, before
threads start. Each `--processes` child checks separately.

This warning does not refuse startup or change the pool. The worker
keeps django-ox 1.7.0's sweep, testing each idle connection. Recovery after
a database restart is preserved, but a test of a connection that stays open without answering does
not return, and the worker cannot read a stop until it does.

Upgrade psycopg_pool to 3.3.3 or newer. A caller that does not use
`Worker.run()` receives the warning only when a sweep first encounters
such a pool in a process, for each database alias. Concurrent first
sweeps may emit duplicate warnings.

An undersized pool can still cause task-query and task-thread outcome-write
timeouts. Retries can exhaust the row's stored attempt budget. Failed
outcome writes can leave attempts for the reaper to reclaim after the task
body has finished.

Renewal resilience is not exactly-once execution. Outcome writes can still
fail after a database restart. A body can run again even when renewal
recovers without losing its lease. Repeated execution can repeat side
effects.

When using persistent database connections (`CONN_MAX_AGE > 0`), set
`CONN_HEALTH_CHECKS = True` on each database alias used by worker tasks.
Without health checks, a thread can reuse a connection killed by a database
restart, causing the next task to fail at its first query. That failure
consumes an attempt and applies the task's failure/backoff policy, even if no
useful work ran; on the final attempt, it can exhaust the task. Health checks
reduce this stale-connection failure but cannot prevent a connection from
dropping after it has been checked. They do not provide exactly-once
execution. Django's PostgreSQL pool requires `CONN_MAX_AGE = 0`; see the pool
guidance above.

#### Rolling upgrades

While workers older than 1.4.0 still run, give their pools at least
`concurrency + 2` connections, or `concurrency + 3` with task timeouts enabled.
Alternatively, disable Django's pool for those workers. Keep the old-worker
capacity for the whole rollout. Include both old and new workers in the
server-wide connection budget.

Old workers remain vulnerable to renewal starvation. A new worker's reaper
can reclaim work whose old worker could not renew its lease. Upgrading a
neighboring worker does not protect the old worker.

#### Scope

The private-connection and fallback handling applies only to Django's
PostgreSQL pool. Connection handling for unpooled PostgreSQL, MySQL, and
SQLite is unchanged. The start-to-start renewal cadence applies to all
workers.

Unpooled renewal and watchdog connects do not gain these local deadlines.
PgBouncer and third-party pools have not been tested.

### Retaining worker connections

Django's default is `CONN_MAX_AGE = 0`. With it and no pool, each task attempt opens a new database connection and closes it after. On a local PostgreSQL that costs about 5 ms a task. The poll loop keeps its own connection. Task queries and the outcome write share the attempt's connection on the worker's database alias.

When a worker starts on PostgreSQL with that setup, it logs one warning, `worker_connection_hint`, naming the alias and the fix. MySQL gets the same event at INFO. SQLite opens a file and logs nothing.

Pick one of two settings for the worker's alias. Put it in a dedicated worker settings module and launch workers with that module, so web processes stay as they are. To keep connections open between tasks:

```python
DATABASES["default"]["CONN_MAX_AGE"] = 600
```

On PostgreSQL you can use Django's pool instead. It needs psycopg 3 and `psycopg_pool`, and `CONN_MAX_AGE` stays at 0:

```python
DATABASES["default"]["OPTIONS"] = {
    "pool": {"min_size": 0, "max_size": 16, "timeout": 30}
}
```

Django refuses to open a pool when `CONN_MAX_AGE` is above 0, so use one or the other. MySQL has no Django pool, and `OPTIONS["pool"]` does nothing there.

Each worker process has its own pool. Set `max_size` to at least `concurrency + 1`, and budget the extra connections in [Budget server capacity](#budget-server-capacity). A `max_size` of 16 covers up to 15 task threads in a process.

`CONN_HEALTH_CHECKS = True` tests a kept connection before each use. It costs about 10% throughput. Set it only if your network drops idle connections.

Kept connections carry session state from one task to the next. Follow the rules in the next section.

### Session state and connection failures

With persistence or pooling, tasks must account for session settings, temporary objects and session locks carried over from earlier tasks. Finish transaction scopes and restore any session state you change. Django's age, usability and autocommit checks are not a comprehensive session reset. With `CONN_MAX_AGE = 0` and no pool, a later task does not inherit that execution session.

Each execution thread keeps its own connection context, separate from other task threads, claiming and renewal. Sharing an execution connection does not make task effects and outcome writing one atomic transaction. Delivery remains at least once with lease fencing; tasks must tolerate retry.

Measured default runs opened one connection per task attempt plus one for polling; ORM queries added no connections. Persistence or PostgreSQL pooling opened two connections in total: one for execution and one for polling, regardless of task count. These counts are exact on PostgreSQL and SQLite; MySQL counting tests allow one extra connection per thread because Django's MySQL backend reads the server version through a throwaway connection the first time a thread uses it. After a server-ended idle session, querying tasks used one extra attempt, then succeeded on a new session. Query-free tasks reconnected at outcome writing without spending an attempt; every task completed. Workers with and without persistence shared a queue: all 40 tasks succeeded, each running once with one claim and one epoch. Both workers ran tasks. These measurements cover same-release batch workers, PostgreSQL, MySQL and SQLite connection counts, PostgreSQL pooling, and PostgreSQL and MySQL idle-session recovery.

With `CONN_HEALTH_CHECKS = True`, stale connections fail less often. A health check cannot prevent a disconnect that comes after it.

### psycopg_pool versions and recovery

Use psycopg_pool 3.3.3 or newer with Django's PostgreSQL pool. Version
3.3.0 is the minimum for django-ox's drain-based recovery fix; it added
`ConnectionPool.drain()`. django-ox does not declare a psycopg dependency,
so its package metadata does not enforce this minimum.

With psycopg_pool 3.3.0 or later, a recovery sweep closes idle connections
without testing them, and the pool opens replacements. Connections
checked out when the drain begins are not interrupted. They are closed
and replaced when returned to the pool. The sweep runs only when the
driver reports a connection as lost, not merely because a statement or
pool checkout failed.

On psycopg_pool 3.2.x, the worker starts, emits
`connection_pool_cannot_drain`, and keeps the sweep used in django-ox
1.7.0. That sweep tests idle connections. It preserves restart recovery,
but a test of a connection that stays open without answering can still
hold up the worker and prevent it from reading a stop.

There is a separate reason to upgrade if tasks have timeouts.
psycopg_pool versions before 3.3.1 can lose a pooled connection when a
task timeout interrupts a thread waiting for a connection just as the
pool hands it one. Repeated losses can leave the pool with no connections
available. This also affects django-ox 1.7.0 and is not introduced by the
drain-based fix.

psycopg_pool 3.3.3 also fixes pool maintenance threads terminating after
24 hours without work. A drain relies on those threads to open
replacement connections.

### Rolling out per-task policy

Per-task policy was introduced in django-ox 1.5.0. When upgrading from 1.4.0, use the mixed-fleet guidance below until every worker has been upgraded.

Per-task policy does not require a migration of either app. Treat it as a mixed-fleet configuration rollout: update every process that enqueues or claims the affected tasks before relying on the new policy.

Earlier `oxpull` installs have their own [upgrade steps](migrating.md#earlier-oxpull-installs). Those package upgrade steps are separate from enabling per-task policy.

| Mixed-fleet case | Behaviour |
| --- | --- |
| A new producer enqueues a row that an old worker claims | The old worker honours the stored budget if the task module imports there |
| An old producer enqueues a row that a new worker claims | The new worker keeps the row's stored budget |
| A new worker claims an old row | The task's current backoff and timeout apply |
| A 1.4.0 worker imports an import-compatible task module | Per-task backoff and timeout are not enforced |
| A 1.4.0 host imports an unguarded policy declaration | Import fails with `TypeError`, even on Django 6.1 or the supported backport |

An import failure can prevent a web process or worker from starting if
the module is loaded during application startup. If a 1.4.0 worker
instead encounters it while claiming a task, the body never runs:
the worker spends the stored budget on import failures.

In 1.4.0, a terminal non-`ImportError` import failure writes `FAILED`, then
logs `worker_error` rather than `task_failed`, with no `task_finished`
signal. django-ox 1.5.0 logs `task_failed` without importing again and also
sends no `task_finished` signal when the attempt could not rebuild the task.

If one source tree must import on both releases during deployment, a
guarded declaration can bridge module imports:

```python
from django.tasks import task

try:
    import django_ox.tasks
except ImportError:
    policy = {}
else:
    policy = {"max_attempts": 5, "timeout": 60}


@task(**policy)
def sync_customer(customer_id): ...
```

On Django 5.2, import `task` from `django_tasks` instead. This guard
detects the policy module, not framework keyword support: it does not
make declarations work on Django 6.0. It also does not make an old
worker enforce backoff or timeout. The all-hosts-first rollout remains
the recommended order.

For rollback, remove policy declarations, or make imports compatible,
before returning hosts to 1.4.0. Stored budgets remain on queued rows,
but old workers do not enforce the new backoff or timeout declarations.

### Rolling out task metadata

[Task metadata](configuration.md#task-metadata) adds one nullable column,
`metadata`, to the task table in migration `0009_metadata`. Roll it out in
this order:

1. Run `migrate` on every database that holds django-ox's tables.
2. Roll every process to the release with task metadata: workers, web
   processes and anything else that enqueues.
3. Deploy the code that sets, reads or saves metadata.

Step 1 comes first because the new release names the column when it
enqueues a task and when it reads one. Step 3 comes last because a 1.10.0
process has no metadata API.

The migration is one `ALTER TABLE ... ADD COLUMN`. On PostgreSQL and MySQL
it waits for every open transaction that has touched the task table.
Enqueues, claims and lease renewals then wait behind it. Give it a lock
timeout and run it again if it times out. On PostgreSQL:

```
PGOPTIONS="-c lock_timeout=5s" python manage.py migrate django_ox
```

libpq ignores `PGOPTIONS` when the connection sets `options` itself. If
the database's `OPTIONS` in `DATABASES` has an `options` key, add
`-c lock_timeout=5s` to that value for the migrating command instead.

On MySQL, add `lock_wait_timeout` to the `SET` in the migrating
connection's `init_command`, as in
`"init_command": "SET sql_mode='STRICT_TRANS_TABLES', lock_wait_timeout=5"`.

Restart workers straight after step 1 if their PostgreSQL connections use
prepared statements and are kept between claims. That's
`server_side_binding` with a `prepare_threshold`, plus a `CONN_MAX_AGE`
other than 0 or Django's connection pool (`OPTIONS["pool"]`). A worker
that stays up fails its claims with
`cached plan must not change result type` until each such connection is
replaced. Unapplying `0009_metadata` has the same effect.

| Mixed-fleet case | Behaviour |
| --- | --- |
| A 1.10.0 producer enqueues a row | The row has no metadata and reads as `{}`. A new worker runs it. |
| A 1.10.0 worker runs a row that carries metadata | Its writes never name the column, so the row keeps its metadata. |
| A 1.10.0 worker runs a task that reads `context.metadata` | `AttributeError`. The attempt fails and is retried while attempts remain. |
| A 1.10.0 process calls `using(metadata=...)` | `TypeError`. `using()` has no such keyword there. |
| A 1.10.0 process on Django 6.1 unpickles a task or a result the new release pickled | `TypeError` for the task, `ModuleNotFoundError` for the result. The new release unpickles what 1.10.0 pickled. |
| A process on the new release runs before `migrate` | The database refuses its enqueues and reads, because the column doesn't exist yet. On SQLite and MySQL the claim's first read is refused before anything is written. The row stays READY with no attempt spent. The worker logs `worker_poll_failed`, with a traceback, on every poll until `migrate` runs. On PostgreSQL a worker still claims and runs tasks. It can't store metadata, and the save at the end of an attempt logs `task_metadata_unsaved` with `write_failed`. |

Rolling back to 1.10.0 is a code rollback. Leave `0009_metadata` applied:
1.10.0 runs against the migrated table. Unapplying the migration drops the
column and every task's metadata.

To go back to 1.2, run `migrate django_ox 0007` with this release
installed, before any code rollback. While a task is WAITING the command
is refused before it unapplies anything. Under 1.10.0 the same command
unapplies `0008_waiting` alone, and the next `migrate` on this release
stops with `InconsistentMigrationHistory`. To recover, record
`0008_waiting` as applied again on the database that holds django-ox's
tables, which changes no table. Then run `migrate` there, with
`--database` if it isn't `default`:

```
python manage.py shell -c "from django.db import connections, router; from django.db.migrations.recorder import MigrationRecorder; from django_ox.models import OxTask; MigrationRecorder(connections[router.db_for_write(OxTask)]).record_applied('django_ox', '0008_waiting')"
```

## The lease

A worker that claims a task takes a lease on it: the row records who holds
it, when the lock was last refreshed, and a lease number that goes up by one
every time the task changes hands. Three things follow from that number, and
they belong together because they are what makes recovery
safe.

**Renewal keeps the lease alive while it reaches the database on time.**
While tasks execute, the worker refreshes their lock timestamps with one
statement per interval, including during graceful drain. Renewal excludes
claims made by `run_once()` inside a caller's atomic block on the worker's
database. Those claims remain uncommitted and are protected by the caller's
transaction until the commit publishes their outcomes. Other slow tasks
stay protected while renewals succeed. If renewal is delayed or cannot get
a connection for `LOCK_TIMEOUT`, the reaper can reclaim work from a live
worker whose task bodies are still running. See
[Tuning LOCK_TIMEOUT](#tuning-lock_timeout) and
[PostgreSQL pooling](#database-connections-and-postgresql-pooling).

**A finish write only lands while the lease still holds.** When a worker
records success, failure or a retry, the UPDATE carries the lease number it
was given at claim time. If the task was taken off it in the meantime, that
number no longer matches and the write is dropped rather than applied, and no
completion is signalled for it. This is arithmetic rather than timing: no
pause is long enough to get around it, so a task that finished cannot be put
back on the queue by a straggler.

**Timestamps come from the database.** With `USE_TZ` on against PostgreSQL or
MySQL, the lock time is written by the database server and compared against the
database server's clock, so two hosts with drifting clocks do not produce false
reclaims. If you run workers on more than one host, that is the setting which
gives them one clock, and it is Django's default.

SQLite is the exception.
Django's `Now()` compiles there to `STRFTIME(..., 'NOW')`, which SQLite
evaluates inside the process that ran the statement. There is no server to
stamp it, so every worker uses its own clock whatever `USE_TZ` says. Run SQLite
on one host. It is the deployment SQLite is for, and a shared file over a
network filesystem does not give you working locking either.

With `USE_TZ` off the worker's clock is used on every database. Keep worker
clocks within two thirds of `LOCK_TIMEOUT` of each other, the timeout less
the renewal interval: a worker whose clock runs further ahead than that would
read a neighbour's live lease as expired just before its renewal lands,
reclaim it, and the task would run twice. A shared clock is the property
`USE_TZ` on buys you on PostgreSQL and MySQL. Under that setting, keep
`TIME_ZONE` and the timezone your workers run in the same, which is what
Django assumes of it anyway.

### Task timeouts

A timeout bounds one attempt. It is off by default. The task's `timeout`
takes precedence over its queue's `TASK_TIMEOUTS` entry, then `TASK_TIMEOUT`.
An explicit task timeout applies even on a queue exempted with `None`.
A task declaration cannot disable an inherited limit.

Per-task timeouts are positive whole seconds, at most 31557600000.
They require Django 6.1, or Django 5.2 with django-tasks 0.12+.
Every attempt gets a fresh full timeout and deadline. The worker reads the
task declaration for each attempt, so deploying changed code changes the
timeout for outstanding rows after worker deployment or restart.
`TASK_TIMEOUT_GRACE` remains worker-wide.

When an attempt's deadline passes:

- **A sync task** gets `django_ox.exceptions.TaskTimeout` on its own thread,
  at the next line of Python it executes. `finally` blocks run, an open
  `transaction.atomic()` rolls back, and the thread returns to the pool.
  The worker then drops the thread's database connections, since the
  exception may have landed inside the driver with a statement in flight,
  and records the outcome on a fresh one. A connection holding an inline
  `run_once()` caller's transaction, inside `atomic()` or a `TestCase`,
  stays open. The outcome is written inside that transaction, or
  `run_once()` raises if the timeout left it unable to go on. The task may
  catch `TaskTimeout`
  to clean up and then re-raise it. Inside the task the exception is bare:
  `str(exc)` is empty and `exc.timeout` is `None`, and the worker fills both
  in when it records the attempt. A task that catches it and returns is
  allowed, and the attempt is recorded as whatever the task went on to do,
  provided it returns or raises within `TASK_TIMEOUT_GRACE`; one still
  running then is treated as a thread that did not stop, below. An exception
  raised while the task unwinds from `TaskTimeout` (a cleanup that fails,
  say) is recorded as the timeout, with that exception in the traceback.
  `raise ... from None` breaks that chain, and the attempt is then recorded
  as the exception it names, with no `task_timed_out` event.
- **An async task** is cancelled inside its event loop at the deadline. The
  coroutine sees `asyncio.CancelledError` at the `await` it was on, as any
  cancelled coroutine does, and should let it propagate; the worker records
  the attempt with `TaskTimeout`. `except TaskTimeout` inside an async task
  never fires, because nothing can raise another class at a running
  coroutine's `await`.

A recorded timeout carries a `TaskTimeout` error that names the timeout.
The attempt was consumed at claim time. While attempts remain, the task's
backoff callback decides whether and when to retry; without one, the worker
uses exponential backoff. A callback returning `None`, or an exhausted
budget, makes the task FAILED. The stuck-thread path does not call user
callbacks and uses the worker's backoff. The worker logs `task_timed_out`
at WARNING for a recorded in-thread timeout, then the usual `task_retrying`
or `task_failed`. `TaskTimeout` subclasses `TimeoutError`, so code written
for one treats it as one.

A long loop can check the clock instead of being interrupted between two
steps. `django_ox.deadline()` returns the attempt's deadline as a `datetime`,
and `django_ox.remaining()` the seconds left; both return `None` when no
timeout applies. They reflect task-declared timeouts even when `OPTIONS`
sets none.

```python
import django_ox
from django.tasks import task  # Django 6.0+; on 5.2: from django_tasks import task


@task
def export(report_id):
    for chunk in chunks_of(report_id):
        left = django_ox.remaining()
        if left is not None and left < 5:
            return {"paused_at": chunk.offset}
        write(chunk)
    return {"done": True}
```

**A thread that does not stop.** The exception is delivered when the thread
next executes Python, so under a pool of CPU-bound threads it can lag the
deadline by a few multiples of the interpreter's 5 ms switch interval. A
thread blocked in a C call stays blocked until the call returns: a socket
read with no timeout, `time.sleep()`, a lock, a long statement waiting on the
database. The exception lands when the call returns, and if that is within
the grace the attempt is an ordinary timeout. `TASK_TIMEOUT_GRACE` (default
30 seconds) is how long the worker waits for the thread after the deadline.
A task that caught `TaskTimeout` and is still running then looks the same
from outside, and is treated the same way. If the thread is still running at
the grace, the worker:

1. Records the attempt as failed, with a `TaskTimeout` whose message says
   the thread did not stop within the grace, and moves the lease number in
   the same write, the
   way the reaper does when it takes a row off a worker that went quiet.
   The outcome the thread eventually reports is refused by that number.
2. Logs `task_stuck` at ERROR and `worker_recycling` at WARNING.
3. Stops claiming, drains its other in-flight tasks, and exits with code 75
   (`EX_TEMPFAIL`). The stuck thread dies with the process.

Under `--processes` (the unit above) the supervisor restarts the slot after
one second, logs `worker_process_recycled`, and does not count the exit
against the restart cap; systemd sees nothing. A single-process worker
under systemd comes back on `Restart=always`, and on `Restart=on-failure`,
since 75 is non-zero. A container runtime on `restart: unless-stopped` does
the same.

Between the stuck record and the process exit the task may run twice: its
retry is claimable the moment the record lands, and the stuck thread keeps
executing until the worker's other in-flight tasks have drained. The thread
cannot write its outcome to the row, but its side effects are real. That is
the at-least-once contract every task already lives under: write tasks to be
safe to run twice.

Put timeouts on sockets and HTTP clients where you can. A task that returns
to Python regularly is one the soft timeout stops cleanly; the recycle is the
backstop.

Set per-queue values where one number does not fit:

```python
"QUEUES": ["default", "exports", "webhooks"],
"OPTIONS": {
    "TASK_TIMEOUT": 60,
    "TASK_TIMEOUTS": {"exports": 3600, "webhooks": 10},
    "TASK_TIMEOUT_GRACE": 30,
},
```

A queue in `TASK_TIMEOUTS` uses its own value instead of `TASK_TIMEOUT`;
`None` there exempts tasks that declare no `timeout`. A task's explicit
timeout takes precedence even on an exempt queue. Every queue named there
must be in `QUEUES` (`django_ox.E005` otherwise), unless `QUEUES` is `[]`.

A timeout longer than `LOCK_TIMEOUT` is fine while lease renewals succeed.
The lock timeout controls the lease, not execution duration. Renewal needs
a database connection; a live worker that cannot get one can still lose
its lease, allowing the reaper to hand the task to another worker.
An execution timeout is not process isolation or an exactly-once guarantee.

Timeouts use CPython's own facility for raising an exception in another
thread, which every supported Python has. On an interpreter without it,
the worker logs `timeouts_backstop_only` with `reason="interpreter"` once:
at startup if `OPTIONS` configures a timeout, otherwise on the first attempt
that arms one. It enforces sync-task timeouts by the grace backstop alone.

**Under a coverage tool or a debugger.** A tool that watches a thread runs a
callback between one bytecode and the next, and those callbacks hold locks
of their own. An exception raised into such a thread can land inside one,
leaving a lock held with nobody to release it. So the worker does not raise
into a watched thread. It asks on the task's own thread as it registers the
attempt, and two things count:

- a trace function on that thread (`sys.settrace`), which is what
  `coverage run` installs before Python 3.14, and what `pdb` and most
  debuggers install;
- a registered `sys.monitoring` tool with events enabled, which is what
  `coverage run` uses from Python 3.14 on.

A profile hook (`sys.setprofile`) is not consulted, so a sampling profiler
that installs one leaves timeouts alone.

For a **sync task** on a watched thread, `TaskTimeout` is not raised and the
grace backstop is the whole enforcement:

- A task that returns before its attempt timeout plus `TASK_TIMEOUT_GRACE` is
  recorded as whatever it did, however long it ran. There is no
  `task_timed_out` event, and nothing else says a deadline passed. With the
  default 30-second grace this is the common case.
- A task still running then is recorded as failed with `TaskTimeout`, and
  the worker recycles: `task_stuck` at ERROR, `worker_recycling` at WARNING,
  exit code 75. Every timeout that reaches the backstop costs a worker
  restart.

An **async task** is not affected. It is cancelled inside its event loop at
the deadline, watched or not.

The worker logs `timeouts_backstop_only` once, on the first attempt it
registers under the tool rather than at startup, with `reason=tracing_tool`
and `tracer` naming the mechanism. That line is the check: if it is in the
log, this is what is happening; if it is not, timeouts are being raised
inside tasks as usual.

A tool that starts watching a thread after that thread's attempt was
registered is not seen until the next attempt, since a thread's trace hook
cannot be read from outside it.

A test suite that measures coverage over its own task bodies sees this
shape. To run an attempt unwatched, take the calling thread's trace hook off
for the length of the call and put it back afterwards; a `sys.monitoring`
tool cannot be taken off a single thread.

## Backoff callbacks

Declare a synchronous callback with `@task(backoff=fn)`; see
[per-task policy](configuration.md#per-task-policy). After an ordinary
failed attempt, when the stored budget permits another claim, the worker
calls `fn(exception, task_result)` with the original exception and an
in-memory `TaskResult` snapshot. Return integer seconds or a `timedelta`
to schedule a retry, or `None` to stop retrying.

The snapshot has:

- `status=FAILED`;
- `attempts` and `worker_ids` including the current claim;
- the current task error appended last to `errors`;
- `finished_at` set;
- `task` containing the live task declaration.

This snapshot is input to the decision, not an intermediate database
state. The row is written as `FAILED` only if the decision is terminal.

### Return values and fallback

| Callback result | Worker action |
| --- | --- |
| `None` | Stop retrying and record `FAILED`, with `task_failed` and `reason="backoff_declined"` |
| `0` | Make the task eligible to retry immediately |
| A non-bool integer or `timedelta` representing 0 to 31557600000 seconds | Schedule the retry after that delay |

An invalid callback result or any callback failure in a worker thread,
including a non-`Exception` `BaseException`, logs `task_policy_error` and
uses the worker's exponential backoff. During inline execution in the
caller's process, non-`Exception` failures are re-raised; ordinary
exceptions still use fallback handling.

A valid callback delay is not capped by `BACKOFF_MAX`. A `timedelta`
may represent fractional seconds; a float returned directly is invalid.
Negative delays, bools, strings, values above the limit and awaitables
are also invalid. A returned coroutine is closed, not awaited.

The fallback records the task's original exception, not the callback's
exception. A raised callback exception is attached to the policy-error
log with its traceback. Retry scheduling uses `run_after`.

Setting the declaration's `backoff` field to `None` means inherit the
worker policy. Returning `None` from a callback means stop retrying;
these are different decisions.

### Execution and failure boundaries

The callback runs synchronously on the attempt's worker thread, before
the outcome write, outside any django-ox transaction and without a row
lock. It is not bounded by the attempt timeout or another callback
timeout. Keep it fast and side-effect free. A hanging callback holds
the attempt thread.

Before the callback runs, failure cleanup checks connections on the
attempt's own thread and closes those known to be unusable, outside
active transaction blocks. Connection state is checked again before
outcome persistence because callback code can itself leave a connection
unusable. The outcome write uses the worker's database alias. This does
not guarantee that an ongoing outage or a disconnect during the write
can be recovered from.

The callback runs for task exceptions, including an in-thread
`TaskTimeout`, while claims remain. It also runs when pool execution
handles `KeyboardInterrupt` or `SystemExit` as an attempt failure.
It does not run:

- after the stored attempt budget is exhausted;
- in the reaper;
- in the stuck-thread or watchdog failure path;
- when the task cannot be imported or rebuilt.

An import failure uses the stored budget and worker backoff. On its
terminal claim, an attempt that never rebuilt the task records `FAILED`
and logs `task_failed` with `reason="attempts_exhausted"`. It sends no
`task_finished` signal and does not import the task again.

With inline `run_once()`, a `KeyboardInterrupt` or `SystemExit` raised
by the callback propagates to the caller. The row remains `RUNNING`
for lease recovery, matching inline task-interrupt handling.

Inside a caller's atomic block on the worker's database, `run_once()` does not start a lease-renewal thread. Lease renewal also excludes that claim when the Worker is shared with other calls. The claim is uncommitted, so no other connection can see its lease. The caller's transaction protects it until the commit publishes the row with its outcome. The Worker's other rows are renewed as before.

Renewal remains enabled outside an atomic block on that database.

`run_once()`, `run_tasks()` and an `execute()` your own code calls refuse the worker's database connection out of autocommit with no atomic block open. That's the state after `transaction.set_autocommit(False)`, or with `"AUTOCOMMIT": False` for that database in `DATABASES`. An `atomic()` block opened in that state is refused too. Django opens it as a savepoint, not as a transaction of its own. On SQLite, when nothing was written before it, its exit commits what it wrote, past the caller's later rollback. On PostgreSQL and MySQL it commits nothing. When the worker's database has `"AUTOCOMMIT": False`, a `TestCase` opens its blocks that way, so it is refused as well. `run_once()` and `run_tasks()` raise `TransactionManagementError` before they claim anything, and `run_tasks()` checks again before every claim. `execute()` raises it before the task runs, so a row claimed in autocommit stays `RUNNING` until the reaper takes it back. No statement is sent, and the caller's transaction is left as it was. Only the worker's database is checked. The attempts `ox_worker` runs on its own threads are never checked: no caller's transaction is open there. Leave any such block, commit or roll back, then turn autocommit back on. Where `"AUTOCOMMIT": False` is the cause, as for a `TestCase`, change that setting instead. To share a transaction with the call, wrap it in `transaction.atomic()` with autocommit on.

A manual transaction on another database isn't refused, and behaves as in 1.10.0. If the attempt times out, the worker closes that connection with the thread's others. The caller's uncommitted writes there are lost without an error. To keep them, wrap the call in `transaction.atomic(using="other")` for that database, with autocommit on.

`ox_worker` needs its database in autocommit, Django's default. Leave `"AUTOCOMMIT"` unset or `True` for that database.

Tasks executing inside a caller's atomic block must not commit behind Django's back, including through raw transaction-control SQL or implicitly committing DDL. Such a commit makes the claim visible while its task is still running, and nothing renews its lease.

SQLite's single write lock still makes every other connection's write wait while the caller's transaction is open on the worker's database. This includes lease renewal, outcome writes, reaper requeues and other claims, whether or not a Worker is shared.

A callback can still run after the attempt has lost its lease.
The ownership check then drops its outcome write and logs
`task_lease_lost`. A callback is not a safe place for external side
effects, even if those effects appear to belong to a retry decision.

## The reaper

Workers still die: OOM kills, node failures, `kill -9`. A dead worker stops
refreshing its lock, and the reaper picks the task up. It runs inside every
worker, on an interval derived from the lock timeout.

A RUNNING task whose lock has not been refreshed for `LOCK_TIMEOUT` (default
300 seconds, per-worker override `--lock-timeout`) is taken back, and what
happens next depends on whether the task has attempts left:

- **Attempts remaining.** The task goes back to READY and the lease number
  goes up, so the old worker cannot write to it again. This is the ordinary
  case, and at-least-once execution already covers it: at-least-once execution
  means the task may run twice, which is why task bodies must be idempotent.
- **No attempts remaining.** The row is marked LOST. LOST means what it says:
  the worker holding this task stopped reporting and nobody observed how the
  attempt ended. The reaper does not record a failure, because it did not see
  one. It has watched a lock go quiet, and that is all it writes down.

The attempt was already consumed when the task was claimed, so a
crash-looping task cannot retry forever. The reaper uses the row's stored
`max_attempts`: the task's declared value, or the backend's `MAX_ATTEMPTS`,
at enqueue time. It never imports tasks or calls backoff callbacks.
Requeueing is immediate, without the worker's retry backoff.

The reclaim is a compare-and-set on the lease number, so a reaper running
late cannot stomp a task that finished or was already reclaimed.

### What LOST looks like from the outside

`django.tasks` has four result statuses and django-ox does not add a fifth to
them. A LOST task reads as `FAILED` through `get_result()`, and
`result.errors` ends with a `TaskAbandoned` record whose text says the lease
was lost and the outcome was never observed. `is_finished` is true, so code
that waits for a result terminates instead of waiting for a worker that is
not coming back.

The row keeps the distinction the four statuses cannot carry. Its status
column is LOST rather than FAILED, `queue_stats()` reports it in its own
`lost` column, and `ox_prune --include-failed` treats it like a failed row
for retention. Like a failed row it can be retried or discarded, from the
admin or with `django_ox.actions`; see
[Retrying and discarding](monitoring.md#retrying-and-discarding).

One case to know before it surprises you. If the worker
holding a LOST task was starved rather than dead, and it comes back and
records a success, the row becomes SUCCESSFUL and a caller reading it twice
sees `FAILED` and then `SUCCESSFUL`. Only that one execution can do this, and
only while the row is still LOST. It is the cost of giving a
four-valued API an answer for a task whose outcome nobody saw, and the
alternative, reporting it as still running forever, hangs every caller that
waits on it.

It takes two things at once: the task's attempts spent, and its lease allowed
to lapse. A worker can become unresponsive for longer than `LOCK_TIMEOUT`
and then return. A live worker can also lose its lease when renewal cannot
get a database connection: before 1.4.0, a Django PostgreSQL pool below
`concurrency + 2` (`concurrency + 3` with task timeouts) could cause this;
in 1.4.0 and later, private connects that keep failing for about
`LOCK_TIMEOUT`, with no pooled spare, can still do so.
See [PostgreSQL pooling](#database-connections-and-postgresql-pooling).

A claim that commits while its reply is lost can leave a row to lapse on
its final attempt without the task body ever running. It becomes `LOST`
with a `TaskAbandoned` record saying that the worker "stopped renewing its
lease", although the worker never started the task. `Worker.run()`, the
loop used by `ox_worker`, recovers its own unconfirmed claims on PostgreSQL
with psycopg 3, pooled or not, MySQL and SQLite. Within `LOCK_TIMEOUT` and
before the row's lease expires, it returns eligible rows to `READY` with
the attempt refunded.

A claim can still be left to the reaper if the worker dies before it can
check, the database remains unreachable past `LOCK_TIMEOUT`, or the claim
was made by `Worker.run_once()`, `testing.run_tasks()`, a worker using
psycopg2, or a worker without recovery support. In a mixed fleet, a worker
with recovery support does not recover another worker's claims. Rows left
to the reaper are requeued with the attempt spent, or marked `LOST` on the
final attempt with the same `TaskAbandoned` text.

Raising `LOCK_TIMEOUT` gives delayed renewals more time, but does not fix
connection starvation and delays recovery from dead workers. See
[Tuning LOCK_TIMEOUT](#tuning-lock_timeout).

### Attempts count claims

`attempts` on a task row, the `attempt` key on every log record, a task's
`max_attempts` and the backend's `MAX_ATTEMPTS` all count **claims**, not
invocations. The budget includes the first claim. The count goes up in the
same statement that hands the task to a worker, before the function is reached.

That is deliberate and it is what makes the bound hold. A worker that is killed
mid-run reports nothing, so a count that only moved on a reported failure would
never move for it, and a task that reliably kills its worker would be retried
without end, every reaper pass another start.

The cost of the choice is the case at the other end. A task that loses its
worker between the claim and the call has used an attempt without running,
and a task that exhausts its stored budget this way reaches a terminal
state having never executed. The window is small: a worker claims only
when it has a free thread and hands the task straight to it. It is not zero.
A claim the worker could not confirm can be different: in `Worker.run()`
on PostgreSQL with psycopg 3, pooled or not, MySQL or SQLite, if the worker
finds that it landed and can safely release it before its lease expires
and within the recovery window, the attempt is refunded. This recovery
does not run with psycopg2 or in `Worker.run_once()` or
`testing.run_tasks()`. For a refunded claim, the attempt count reflects
claims that reached a worker, not the unconfirmed claim. This does not
guarantee that every counted claim ran the task body. After a refund,
`last_attempted_at` keeps the instant of the lost claim. A `READY` row can
therefore have `attempts` equal to 0 and `last_attempted_at` set.
`started_at` is cleared only when the refund reduces `attempts` to 0.

At enqueue, a task's declared `max_attempts` takes precedence over the
backend's `MAX_ATTEMPTS`, which defaults to 3. That value is stored on the
row and decides the budget for workers and the reaper. Changing a
declaration or backend default does not change existing rows.

`result.task` contains the live task declaration. Its `max_attempts`, when
present, is the declared value, including `None` when the task inherits the
backend budget. Its `backoff` and `timeout` also describe the live declaration.

An operator retry sets the stored budget to `attempts + 1`. Legacy rows
with a stored budget of 0 remain readable, and workers continue to use
that budget. `TaskResult.attempts` remains the claim count.

Two consequences:

- **Read `attempts` as "times this was handed out".** There is no column that
  counts successful runs: `errors` holds one entry per *failed* attempt, so a
  task that failed twice and then succeeded has three attempts and two
  entries.
- **A task that must not be retried on infrastructure loss** should be
  idempotent, the same as it must be under any at-least-once queue. The lease
  number stops a reaped worker writing its outcome over a later holder's; it
  does not stop the work that worker already did.

### Tuning LOCK_TIMEOUT

Set `LOCK_TIMEOUT` above the longest gap you expect between a worker's lease
renewals, not above your longest task. The default renewal interval is
`max(LOCK_TIMEOUT / 3, 0.1)` seconds. Unless the 0.1-second floor applies,
three intervals equal the lease. With otherwise timely renewals, one missed
tick leaves another tick before expiry. After two misses in a row, the next
tick falls at the lease boundary, not safely before it. There is no renewal
margin at that boundary.

Renewal is scheduled from the start of the previous tick on every path.
This intentionally changes unpooled workers too. An overrun starts the next
tick immediately and makes it the new anchor. Ticks do not overlap or catch
up missed slots. Slow queries, connection work, and scheduling delays still
consume lease time. `LOCK_TIMEOUT` therefore sets how long a worker can be
unresponsive before its work becomes reclaimable. A value that is too low
lets paused or overloaded workers lose work they would finish. A value that
is too high delays recovery after a crash.

Watch for `task_lease_lost` in the logs. It records an attempt whose result
was discarded because the lease had already been reclaimed, and a steady
trickle of it means the timeout is short relative to how long your workers
go unresponsive.

**The value travels with the lease, not with the reaper.** A worker writes
`lease_expires_at` on the row when it claims, from its own `LOCK_TIMEOUT`, and
refreshes it on every renewal. Every reaper judges that column rather than
deriving a deadline from whatever it happens to be configured with, so you can
change `LOCK_TIMEOUT` in a rolling deploy: each row keeps the lease it was
granted and picks up the new value on its next claim. An expiry older than the
row's own `locked_at` was left there by a worker that does not know the column
and counts as absent: the row is judged on `locked_at`.

The trade is that a lease outlives the configuration that granted it. If you
grant a very long one by mistake, changing the setting does not shorten the
leases already out; `django_ox.actions.expire_lease(result_id)` expires one so
the next reaper pass takes it. A renewal that lands before that pass restores
the lease, so read the result and call it again, or stop the worker. It does
not stop the task, and the lease number
still refuses that task's finish write once somebody else holds the row, so it
is the ordinary reclaim brought forward rather than a cancellation. Use
`discard()` to close a task.


**Tasks must be idempotent.** Execution is at-least-once by design: a task
is retried both when it raises and when its worker dies mid-run. Write
task bodies so that running twice is harmless (upserts, idempotency keys,
"already sent?" checks).

### What the lease guarantees, precisely

One worker holds the lease on a task at a time, and a task runs at least once.
Which of those the lease number enforces deserves precision, because the two
are not the same guarantee.

**Two workers cannot write the same row.** Every claim increments
`lease_epoch`, and every write that ends an attempt carries the value the
worker was given in its `WHERE` clause. A worker whose lease was reclaimed
matches zero rows instead of overwriting whoever holds it now. That is
arithmetic, not timing: no pause is long enough to defeat it, which is why a
reclaimed worker cannot corrupt the record of a task it no longer owns.

**Two threads can run the same task body at the same time.** The lease fences
the row, not the function. These cases can cause overlap:

- A task outlives its attempt timeout, from the task declaration, queue
  setting or `TASK_TIMEOUT`. The worker asks the thread to stop, and after
  `TASK_TIMEOUT_GRACE` it publishes the retry and recycles. The old thread is
  still running while the retry is claimed elsewhere, because nothing in
  CPython can stop a thread that is inside a call which never returns.
- A worker is partitioned from the database for longer than `LOCK_TIMEOUT`. It
  is still executing; the reaper cannot tell it apart from a dead one and gives
  the task to somebody else.
- Renewal cannot get a connection for longer than `LOCK_TIMEOUT` while the
  body keeps running. Before 1.4.0, Django's PostgreSQL pool could starve
  renewal; in 1.4.0 and later, private connects that keep failing for about
  `LOCK_TIMEOUT`, with no pooled spare, can still let the lease expire. See
  [PostgreSQL pooling](#database-connections-and-postgresql-pooling).

So the rule is the same one every at-least-once queue asks for, and it *is*
every at-least-once queue rather than a property of this one. Sidekiq's [reliability notes](https://github.com/sidekiq/sidekiq/wiki/Reliability)
say a job in flight is lost when a process is killed under the default fetch.
Oban's [rescue plugin](https://github.com/oban-bg/oban/blob/main/lib/oban/lifeline.ex)
documents that it "may transition jobs that are genuinely executing and cause
duplicate execution". Que's [README](https://github.com/que-rb/que/blob/master/docs/README.md)
describes a killed worker's job as unlocked and retried with its error count
untouched. Celery with [`acks_late`](https://docs.celeryq.dev/en/stable/userguide/configuration.html#task-acks-late)
leaves redelivery to the broker and counts nothing. All read 2026-09-11.

Where a task must not overlap with itself at any cost, the options are the same
as anywhere else: make the body idempotent, take an application-level lock the
task checks on entry, or give the queue a timeout long enough that the backstop
is not reached in normal operation. What this package adds is that the *record*
of the task cannot be corrupted while you do it.

## Task metadata

[Task metadata](configuration.md#task-metadata) is written under the
task's lease. This section covers what a save costs and what a reclaimed
attempt leaves.

### What a save costs

`save_metadata()` is one UPDATE of one column, on the database that holds
the task table. It rewrites the whole value, however little changed. It
renews no lease and touches no indexed column. A save whose value equals
the last one stored sends no statement.

The worker adds one such UPDATE when an attempt ends, and only for a task
that takes context and left its dict changed. An attempt that doesn't
change metadata sends as many statements as in django-ox 1.10.0. Each
claim fetches the new column once, with the row it claims. The claim's
reads differ from 1.10.0's like this:

- On SQLite the candidate read also asks each candidate's column for its
  type. That names the column without reading what it holds. A table
  without the column refuses the claim before it writes. The read's cost
  doesn't grow with the metadata of the rows queued behind. The read back
  of the claimed row returns one more column.
- On MySQL the locking read returns one more column. The read back after
  the claim's UPDATE takes only the columns that UPDATE wrote.
- On PostgreSQL the claim's text is unchanged, and `RETURNING *` returns
  one more column. A subclass that overrides `claim_filter_q()` without
  `claim_filter_sql()` claims with a locking read instead, and its reads
  change as MySQL's do.

Two things bound the cost. Save on a timer and not once per item, as the
[progress recipe](patterns.md#show-progress-for-a-long-task) does. Keep
the value small: `METADATA_MAX_BYTES` caps it at 65536 bytes by default.

On MySQL a stored value costs more than its saves. With full row images,
the default, the binary log records the whole row for every UPDATE. That
covers the claim, each lease renewal and the outcome write, which never
change metadata. Each logs the row as it was and as it is: about twice
the metadata's size, plus the rest of the row. On MySQL 8.4.11
a row holding 65,536 bytes of metadata logged about 131,500 bytes per
UPDATE, against a few hundred without.

The limit counts compact UTF-8. SQLite stores non-ASCII text escaped. A
value at the limit can take three times that in the row, and in every read
of it.

Reading has a cost too. Each `get_result()` a poller makes is one read of
the task's row, on the same database.

### What a reclaimed attempt leaves

The reaper writes no metadata. A reclaimed task keeps what was stored
while its lease held: the value from enqueue and every save that landed.
Changes the attempt made after its last save are gone. The next attempt
starts from the stored value.

A save carries the outcome write's fence: the row's id, the attempt's
lease number and a status of RUNNING or LOST. If the reaper requeued the
task and the old worker is still running, its next save matches no row.
It stores nothing and raises `django_ox.exceptions.TaskLeaseLost`. The
attempt's outcome won't be recorded either. Let the exception propagate,
so the attempt stops repeating work another attempt may be doing.

A LOST row whose lease number hasn't moved still accepts a save from its
last holder, as it accepts that holder's outcome. Once an operator retries
or discards that row, the save is refused.

The stuck-thread path writes no metadata either, because that thread may
still be changing the dict. Its later saves raise `TaskLeaseLost` too. A
final-failure record of an attempt that sent a save reads the column once
after its write, for the `task_finished` receivers.

## PostgreSQL, MySQL or SQLite

All three run the full worker suite in CI. Guidance:

- **PostgreSQL** is the production recommendation. It gets the
  single-statement `SKIP LOCKED` claim path, and it handles many workers
  and high write concurrency the way you would expect.
- **MySQL 8** claims with `SELECT ... FOR UPDATE SKIP LOCKED` in a short
  transaction and runs the full suite in CI on the oldest and newest Python
  and Django corners.
- **SQLite** is the right choice wherever SQLite is already the right choice
  for your Django database: development, tests, and small single-host
  deployments. Run one worker and give it threads (`ox_worker
  --concurrency 8`) rather than several worker processes. A thread pool in one
  process is how a single-writer database wants to be driven, and it
  is enough for the IO-bound work a single-host deployment usually queues.
  Claiming stays correct with more processes than that: a worker that loses
  the head of the queue retries against the next few candidates rather than
  stepping past locked rows, so throughput stops scaling with processes well
  before it would on PostgreSQL.

The queue lives in your own database, inside your existing backup and
migration story. That is the point: one system of record, one thing to
operate.

## Monitoring

Monitoring has a [dedicated page](monitoring.md). The operational
summary:

- **The table is the queue.** `django_ox.stats` exposes queue depth,
  backlog age, throughput and failure rate as plain functions. Backlog
  depth and backlog age are the two numbers to alert on.
- **`manage.py ox_health`** turns thresholds on those numbers into an
  exit code for fleet alerting. With `--heartbeat-file`, it checks local
  controlling-loop liveness instead, without querying the database.
- **The Prometheus endpoint.** Mounting `django_ox.urls` serves the same
  numbers as gauges at `GET /ox/metrics`.
- **Logs.** The worker logs to the `django_ox` logger: lifecycle at
  INFO, retries, reaper reclaims and abandoned dispatch passes at WARNING,
  terminal failures, schedule-scoped failures and unhandled worker errors
  at ERROR, each with stable extra keys for JSON log handlers. Heartbeat
  update and invalidation failures log at WARNING. Under systemd this
  lands in the journal.
- **Per-task forensics.** Each row keeps its attempts count, the id of
  every worker that ran it, timestamps for enqueue/start/finish, and the
  full traceback of every failed attempt.

## Pruning on a timer

Finished rows accumulate; prune them on a schedule sized to how long you
need results and tracebacks to stay queryable. With systemd:

```ini
# /etc/systemd/system/ox-prune.service
[Unit]
Description=Prune finished django-ox tasks

[Service]
Type=oneshot
User=app
WorkingDirectory=/srv/myproject
Environment=DJANGO_SETTINGS_MODULE=myproject.settings
ExecStart=/srv/myproject/.venv/bin/python manage.py ox_prune --older-than 7d
```

```ini
# /etc/systemd/system/ox-prune.timer
[Unit]
Description=Daily django-ox prune

[Timer]
OnCalendar=daily
Persistent=true

[Install]
WantedBy=timers.target
```

Or from cron, or as a django-ox schedule pointed at
`django_ox.maintenance.prune`, which runs `ox_prune` for you:

```python
"SCHEDULES": {
    "ox-prune": {
        "task": "django_ox.maintenance.prune",
        "cron": "0 3 * * *",
        "kwargs": {"older_than": "7d"},
    },
}
```

The task takes `older_than`, `include_failed`, `queue`, `dry_run` and
`batch_size`, the keyword forms of the `ox_prune` flags of the same name,
with the command's defaults: seven days, FAILED and LOST rows kept, every
queue, a real run, 1000 rows per DELETE. `include_failed` and `dry_run`
must be `True` or `False`. Anything else, the string `"false"` included,
raises `TypeError` before any row is deleted. The other keywords keep
the flags' meaning. The task returns the object `ox_prune --format json`
prints, so each run's counts are kept on its task row.

The task runs on the `default` queue when `TASKS["default"]` accepts
that name. Otherwise it runs on the first queue of a `QUEUES` list or
tuple, and on the first name in sorted order for any other `QUEUES`
value, such as a set. A `queue_name` on the schedule entry overrides
that. Set it when no worker's `--queues` includes the task's queue: a
queue no worker serves keeps the task READY, and nothing is pruned. A
queue the schedule's backend does not accept is `django_ox.E002`.

The task prunes the alias `OxTask` writes to, as `ox_prune` does without
`--database`. To prune another alias, run `ox_prune --database ALIAS`
from cron or a timer. Keep this schedule, and every other, away from a
worker started with `--database` for a different database: that worker
enqueues every due settings schedule again on each dispatch pass. See
[read replicas](configuration.md#read-replicas).

Flag reference on the [Configuration](configuration.md#ox_prune) page.
FAILED rows are kept by default so tracebacks survive until you have
looked at them; add `include_failed=True`, or `--include-failed` on the
command line, once that is not needed.

### oxpull_prune

Run `oxpull_prune` to clean up records owned by the optional app:

```console
python manage.py oxpull_prune
```

It removes:

- Unique-task lock rows whose tasks are no longer READY or RUNNING, including locks whose tasks were pruned, and locks with a NULL task id. Locks are not aged. Enqueuing the same key also releases a stale lock.
- Eligible workflow node rows and the edges into them, for workflows that have been COMPLETE longer than `--older-than`.
- Backstop scan rows for workflows that are COMPLETE or no longer exist.

It never deletes workflow rows or batch members.

For each eligible workflow, pruning first stamps `metadata_retired_at`, once. If a node is still pending, it deletes nothing and tries again on a later run. It repairs unrecorded outcomes, then deletes only nodes whose outcomes are recorded and whose task rows are SUCCESSFUL, DISCARDED or gone.

Nodes whose task rows are FAILED or LOST remain until `ox_prune --include-failed` removes those task rows. A node with no recorded outcome is never deleted.

The options are:

| Option | Default | Meaning |
| --- | --- | --- |
| `--batch-size` | `1000` | Rows per DELETE. Must be at least 1. A workflow statement deletes at most 1,000 rows. |
| `--older-than` | `7d` | Workflow retention age. Accepts values such as `7d`, `24h`, `90m`, `45s` or plain seconds. Does not age unique-task locks. |
| `--dry-run` | Off | Count eligible records without deleting rows or writing retirement stamps. |

There is no `--database` option. The command uses the database assigned by the routers to both the `django_ox` and `oxpull` tables and refuses a split. If the workflow tables do not exist yet, it skips workflow cleanup and reports that `migrate oxpull` is needed.

No ordering with `ox_prune` is required. Running `ox_prune --include-failed` first lets more workflow nodes be removed. A lock whose task `ox_prune` deleted is stale and can also be removed.

The command ends by reporting retained workflow, node and edge counts. See [Monitoring](monitoring.md) for their meaning.
