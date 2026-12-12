# Security policy

## Threat model

django-ox turns a database table into a work queue: a worker process reads
rows and executes code named by them. What it trusts and what it does not
follows from that.

**Trusted.** The application database, the Django settings, and the
application's own code are the trust boundary. django-ox trusts that:

- Rows in its tables were written through django-ox's own APIs, such as
  `enqueue()` and the schedule writers, or by a worker dispatching a
  schedule. No untrusted party wrote them.
- The `TASKS` setting and every backend's `OPTIONS` (including `SCHEDULES`)
  are controlled by whoever deploys the project.
- The code importable on the worker's Python path is the code the project
  intends to run.

**Not trusted.** Task arguments, metadata and return values are treated as
opaque data, never as code. A stored `task_path` is not trusted to name any
callable: `task_from_db()` resolves it and rejects anything that is not a
`django.tasks` Task, so a worker never invokes an arbitrary dotted path
pulled from a row. A row naming, say, `os.system` fails as an
un-resolvable task instead of executing; only functions the application
registered with `@task` can run. This bounds what a malicious or corrupted
row can do: it can run one of your registered tasks with attacker-chosen
JSON arguments, but it cannot call an unregistered callable, and it cannot
smuggle code through the arguments (they are JSON, never pickle).

The residual escalation from database-write to worker code-execution is the
usual one for any database-backed queue: a `task_path` that imports a module
present on the worker's path runs that module's import-time side effects.
Putting a module on the worker's path already requires code-deploy access,
which is above the queue in the trust order.

## Serialization

Arguments, keyword arguments, return values and task metadata are stored
as JSON (`JSONField`, normalized through the Tasks framework's
`normalize_json`).
django-ox never pickles or `eval`s task data. There is no code path that
deserializes a payload into executable objects.

## Secrets in task data

The task table stores `args`, `kwargs`, `metadata`, `return_value`, and
per-attempt error tracebacks in plaintext. Anyone who can read the table,
a database backup, or those log records can read them.

- **Do not pass secrets as task arguments.** Pass a reference (a primary
  key, a settings name, a secrets-manager handle) and resolve it inside the
  task, so the secret never lands in a row.
- **Do not put secrets in task metadata.** It is stored as arguments are,
  and it is meant to be read back: `result.metadata` returns it to any code
  that has the task's id. A refused value's error message names the keys
  on its path and quotes an offending number or key. That message reaches
  the log, and the stored traceback if the task lets the error propagate.
- Exception messages become part of the stored traceback. A task that
  raises `ValueError(f"bad token {token}")` writes that token to the
  `errors` column. Keep secrets out of exception text.
- Tracebacks are standard `traceback.format_exception()` output: stack
  frames and the exception message, without local-variable values.

Encrypting arguments at rest is not offered.

## The admin page

When `django.contrib.admin` is installed, the task detail page renders
`args`, `kwargs`, `metadata`, `return_value` and every stored traceback to
any user holding the `view_oxtask` permission; grant it as you would read
access to the table itself. The `change_oxtask` permission enables the
retry and discard actions, and a retry re-runs a stored task with its
stored arguments, so treat that permission as the ability to execute the
application's registered tasks.

## The metrics endpoint

Mounting `django_ox.urls` exposes a metrics view, `/ox/metrics` under the
prefix the Monitoring page uses, with no authentication of its own. It
reveals queue names and traffic shape, never task data. Put it behind the
project's own policy before it is reachable from outside; the
[Monitoring](docs/monitoring.md#prometheus) page shows two one-line guards.

## SQL

Most queries are built through the Django ORM. The raw statements, in
django-ox and in the optional `oxpull` app, pass every runtime value as a
bound parameter. They interpolate only identifiers and constants:

- Table and column names come from the models and are quoted by the
  database backend. Clauses, session settings and limits are fixed text
  chosen by branch.
- The raw PostgreSQL `UPDATE ... FOR UPDATE SKIP LOCKED` claim also takes,
  for a `Worker` subclass, the fragment its `claim_filter_sql()` returns.
  That is application code on the trusted side of the boundary, and its
  values are bound parameters too.
- `ox_import_beat_schedules` reads django-celery-beat's periodic-task,
  crontab and interval tables with raw SELECTs, whose column fragments
  follow the tables' introspected column names.
- On MySQL, the beat importer's duplicate-name check takes character set
  and collation names from the database's own catalog. So does the
  optional app's migration `0004_workflows`, with a column type.
- After a schedule's dispatch fails, the worker checks the connection with
  the constant statement `SELECT 1` plus Django's backend-specific
  `connection.features.bare_select_suffix`.

No other migration sends raw SQL. No query is assembled from row data or
user input by string formatting.

## Version scope

| Release line | Security maintenance |
| ------------ | -------------------- |
| 1.10.x       | Current              |
| Earlier      | Not maintained       |

## Reporting a vulnerability

Report vulnerabilities privately through
[GitHub private vulnerability reporting](https://github.com/oxpull/django-ox/security/advisories/new)
or by email to support@oxpull.com. Do not open a public issue for
security-sensitive information.

Include the django-ox and Django versions, whether the optional `oxpull`
app is enabled, and a reproduction or clear description of the affected
code path. Omit credentials and unrelated personal data.
