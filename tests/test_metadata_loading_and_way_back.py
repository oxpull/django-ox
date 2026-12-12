"""
Task metadata and the rows around it: what a claim reads, what ox_prune and
the admin changelist load, and a refused way back to migration 0007.

Metadata is read where it is used and nowhere else. The claim loads it once,
onto the row the attempt runs with. A read that only compares, lists or
deletes rows leaves it in the database.
"""

from datetime import timedelta
from io import StringIO

import pytest
from django.contrib.admin import AdminSite
from django.contrib.auth.models import User
from django.core.management import call_command
from django.db import connections
from django.db.migrations.exceptions import IrreversibleError
from django.db.migrations.recorder import MigrationRecorder
from django.db.models.signals import post_delete, pre_delete
from django.test.utils import CaptureQueriesContext
from django.urls import reverse
from django.utils import timezone

from django_ox import _waiting
from django_ox.admin import OxTaskAdmin
from django_ox.bulk import enqueue_many
from django_ox.compat import default_task_backend
from django_ox.models import OxTask
from django_ox.worker import CLAIM_BATCH_SIZE, Worker

from . import metadata_tasks as mt

STORED = {"trace_id": "t-1", "total": 5, "nested": {"items": [1, "two", None]}}


def new_worker(**kwargs):
    return Worker(backoff_initial=0, poll_interval=0.05, **kwargs)


def statements(captured):
    return [query["sql"] for query in captured.captured_queries]


def is_select(sql):
    return sql.lstrip().upper().startswith("SELECT")


def stored(pk):
    return OxTask.objects.values_list("metadata", flat=True).get(pk=pk)


# -- the claim ------------------------------------------------------------------

#: The three ways a row is claimed. ``natural`` is whichever the database
#: takes by itself: compare-and-set on SQLite, the locking read on MySQL, one
#: UPDATE ... RETURNING * on PostgreSQL.
CLAIM_PATHS = ("natural", "compare_and_set", "skip_locked")


def take_claim_path(worker, monkeypatch, path):
    conn = connections[worker._db_alias]
    if path == "compare_and_set":
        monkeypatch.setattr(conn.features, "has_select_for_update_skip_locked", False)
    elif path == "skip_locked":
        if not conn.features.has_select_for_update_skip_locked:
            pytest.skip("this database has no SELECT ... FOR UPDATE SKIP LOCKED")
        # PostgreSQL's single statement stands aside, which leaves the
        # locking read that every claim on MySQL takes.
        monkeypatch.setattr(
            worker, "_postgresql_honours_the_claim_filter", lambda: False
        )


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("path", CLAIM_PATHS)
def test_the_row_an_attempt_runs_with_carries_its_metadata_on_every_claim_path(
    path, monkeypatch
):
    result = mt.context_reads_ok.using(metadata=STORED).enqueue()
    worker = new_worker()
    take_claim_path(worker, monkeypatch, path)
    conn = connections[worker._db_alias]

    claimed = worker.claim_one()
    assert claimed is not None
    # Loaded by the claim itself, not left for a later query: results.py
    # reads the instance's loaded values, so a deferred column would reach
    # the task as empty metadata without an error.
    assert claimed.get_deferred_fields() == set()
    assert claimed.__dict__["metadata"] == STORED

    with CaptureQueriesContext(conn) as execute:
        worker.execute(claimed)
    assert not [sql for sql in statements(execute) if is_select(sql)]

    done = default_task_backend.get_result(result.id)
    assert done.status == "SUCCESSFUL"
    # What the task saw as context.metadata, and what the row still holds.
    assert done.return_value == STORED
    assert stored(result.id) == STORED


@pytest.mark.django_db(transaction=True)
def test_the_compare_and_set_claim_reads_its_candidates_without_metadata(monkeypatch):
    head = mt.plain_ok.using(priority=10).enqueue()
    for _ in range(CLAIM_BATCH_SIZE):
        mt.plain_ok.using(metadata=STORED).enqueue()
    worker = new_worker()
    take_claim_path(worker, monkeypatch, "compare_and_set")
    conn = connections[worker._db_alias]

    with CaptureQueriesContext(conn) as claim:
        claimed = worker.claim_one()
    assert str(claimed.pk) == head.id

    selects = [sql for sql in statements(claim) if is_select(sql)]
    candidates = [sql for sql in selects if f"LIMIT {CLAIM_BATCH_SIZE}" in sql]
    # One read of up to CLAIM_BATCH_SIZE candidates, which leaves every
    # row's metadata where it is: the task claimed here has none, and the
    # rows queued behind it are not its to carry.
    assert len(candidates) == 1, selects
    # Named once and not fetched, as typeof()'s argument on SQLite and tested
    # for NULL elsewhere: a table without the column refuses the read before
    # the claim writes.
    probe = (
        'typeof("django_ox_oxtask"."metadata")'
        if conn.vendor == "sqlite"
        else '"metadata" IS NULL'
    )
    without_probe = candidates[0].replace("`", '"').replace(probe, "")
    assert probe in candidates[0].replace("`", '"'), candidates[0]
    assert not mt.names_metadata(without_probe), candidates[0]
    # And one read back of the row it claimed, whole.
    (read_back,) = [sql for sql in selects if sql not in candidates]
    assert mt.names_metadata(read_back), read_back
    assert claimed.get_deferred_fields() == set()
    assert claimed.__dict__["metadata"] is None


# -- ox_prune -------------------------------------------------------------------


def finished_rows(count, metadata, days_ago=30):
    """Rows that finished long enough ago for ox_prune's default cutoff."""
    task = mt.plain_ok if metadata is None else mt.plain_ok.using(metadata=metadata)
    ids = [result.id for result in enqueue_many(task, [((), {})] * count)]
    OxTask.objects.filter(pk__in=ids).update(
        status=OxTask.Status.SUCCESSFUL,
        attempts=1,
        finished_at=timezone.now() - timedelta(days=days_ago),
    )
    return ids


def prune():
    conn = connections["default"]
    with CaptureQueriesContext(conn) as captured:
        call_command("ox_prune", "--older-than", "7d", stdout=StringIO())
    return statements(captured)


@pytest.mark.django_db(transaction=True)
def test_ox_prune_deletes_rows_without_reading_their_metadata():
    ids = finished_rows(3, STORED)
    kept = finished_rows(1, STORED, days_ago=1)

    sent = prune()

    assert not OxTask.objects.filter(pk__in=ids).exists()
    # Django's delete loads the rows it deletes. Nothing is connected to see
    # them, so the load leaves the metadata column out, and no other
    # statement of the command reads it either.
    loads = [
        sql for sql in sent if is_select(sql) and '"args"' in sql.replace("`", '"')
    ]
    assert len(loads) == 1, sent
    assert not [sql for sql in sent if mt.names_metadata(sql)], sent
    # A row not yet old enough keeps its metadata, untouched.
    assert stored(kept[0]) == STORED


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("signal", [pre_delete, post_delete], ids=["pre", "post"])
@pytest.mark.parametrize("sender", [OxTask, None], ids=["for_tasks", "for_every_model"])
def test_ox_prune_hands_a_delete_receiver_the_whole_row(signal, sender):
    ids = finished_rows(2, STORED)
    seen = {}

    def receiver(instance, **kwargs):
        if isinstance(instance, OxTask):
            # As a receiver that keeps a copy of what is deleted reads it:
            # every field, with none of them left to a query of its own.
            seen[str(instance.pk)] = (
                instance.get_deferred_fields(),
                instance.__dict__.get("metadata"),
            )

    signal.connect(receiver, sender=sender)
    try:
        sent = prune()
    finally:
        signal.disconnect(receiver, sender=sender)

    assert seen == {pk: (set(), STORED) for pk in ids}
    assert not OxTask.objects.filter(pk__in=ids).exists()
    assert [sql for sql in sent if is_select(sql) and mt.names_metadata(sql)]


# -- the admin ------------------------------------------------------------------


@pytest.mark.django_db
def test_the_admin_changelist_reads_no_metadata_and_the_detail_page_shows_it(client):
    client.force_login(User.objects.create_superuser("ops", "ops@example.com", "pw"))
    ids = finished_rows(3, {"stage": "parse-7f3a", "done": 2})
    conn = connections["default"]

    with CaptureQueriesContext(conn) as listing:
        response = client.get(reverse("admin:django_ox_oxtask_changelist"))
    assert response.status_code == 200
    body = response.content.decode()
    # The page lists the rows, from a read that names every column it shows
    # and not the one it never shows.
    assert all(pk in body for pk in ids)
    assert "parse-7f3a" not in body
    reads = [
        sql for sql in statements(listing) if '"task_path"' in sql.replace("`", '"')
    ]
    assert reads, statements(listing)
    assert not [sql for sql in statements(listing) if mt.names_metadata(sql)]

    with CaptureQueriesContext(conn) as detail:
        response = client.get(reverse("admin:django_ox_oxtask_change", args=[ids[0]]))
    assert response.status_code == 200
    assert "parse-7f3a" in response.content.decode()
    assert [sql for sql in statements(detail) if mt.names_metadata(sql)]


@pytest.mark.django_db
def test_a_task_list_that_shows_metadata_reads_it_with_the_page(rf, admin_user):
    class ShowsMetadata(OxTaskAdmin):
        list_display = (*OxTaskAdmin.list_display, "metadata")

    finished_rows(2, STORED)
    request = rf.get("/")
    request.user = admin_user
    conn = connections["default"]

    with CaptureQueriesContext(conn) as listing:
        page = ShowsMetadata(OxTask, AdminSite()).get_changelist_instance(request)
        rows = list(page.result_list)

    # One read of the page with the column in it, not a query for each row.
    assert [row.get_deferred_fields() for row in rows] == [set(), set()]
    assert [row.__dict__["metadata"] for row in rows] == [STORED, STORED]
    assert len([sql for sql in statements(listing) if mt.names_metadata(sql)]) == 1


@pytest.mark.django_db
def test_an_admin_action_runs_on_the_changelist_selection(client):
    client.force_login(User.objects.create_superuser("ops", "ops@example.com", "pw"))
    (pk,) = finished_rows(1, STORED)
    OxTask.objects.filter(pk=pk).update(status=OxTask.Status.FAILED)

    response = client.post(
        reverse("admin:django_ox_oxtask_changelist"),
        {"action": "retry_selected", "_selected_action": [pk]},
    )

    # The action is handed the changelist's own queryset and retries the row
    # with its metadata in place.
    assert response.status_code == 302
    row = OxTask.objects.get(pk=pk)
    assert row.status == OxTask.Status.READY
    assert row.metadata == STORED


# -- the way back to 0007 -------------------------------------------------------

ALT = "alt"


def applied(alias="default"):
    recorder = MigrationRecorder(connections[alias])
    return {name for app, name in recorder.applied_migrations() if app == "django_ox"}


def task_columns(alias="default"):
    conn = connections[alias]
    with conn.cursor() as cursor:
        described = conn.introspection.get_table_description(
            cursor, OxTask._meta.db_table
        )
    return {column.name for column in described}


def status_of(pk, alias="default"):
    # The status alone: a table taken back past 0009 has no metadata column
    # for the current model to select.
    return OxTask.objects.using(alias).values_list("status", flat=True).get(pk=pk)


@pytest.mark.django_db(transaction=True)
def test_a_refused_way_back_to_0007_unapplies_nothing_and_loses_no_metadata():
    carried = mt.context_reads_ok.using(metadata=STORED).enqueue()
    held = _waiting.enqueue(mt.plain_ok.using(metadata=STORED), [], {}, using="default")
    try:
        with pytest.raises(
            IrreversibleError, match=r"Cannot unapply django_ox\.0008_waiting\. 1 task"
        ):
            call_command("migrate", "django_ox", "0007_oxschedule", verbosity=0)

        # Refused before the plan started: every migration is still applied,
        # the column is still there, and so is what the rows held in it.
        assert {"0008_waiting", "0009_metadata"} <= applied()
        assert "metadata" in task_columns()
        assert stored(carried.id) == STORED
        assert stored(held.id) == STORED
        assert status_of(held.id) == OxTask.Status.WAITING

        # And the release that is installed goes on working against it: an
        # enqueue, a claim and its outcome, and a read.
        later = mt.plain_ok.using(metadata={"enqueued": "after the refusal"}).enqueue()
        assert new_worker().run_once() is True
        done = default_task_backend.get_result(carried.id)
        assert (done.status, done.return_value) == ("SUCCESSFUL", STORED)
        assert default_task_backend.get_result(later.id).metadata == {
            "enqueued": "after the refusal"
        }
    finally:
        call_command("migrate", "django_ox", verbosity=0)
    assert "metadata" in task_columns()


@pytest.mark.django_db(transaction=True)
def test_a_faked_way_back_to_0007_is_refused_as_well():
    # `migrate --fake` runs no operation, so 0008's refusal by itself never
    # met it. The early one does: pre_migrate carries the plan and not how
    # it will be run. A release from before 0008 reads a waiting task no
    # better for the record having been faked.
    _waiting.enqueue(mt.plain_ok, [], {}, using="default")
    try:
        with pytest.raises(IrreversibleError, match="1 task"):
            call_command(
                "migrate", "django_ox", "0007_oxschedule", "--fake", verbosity=0
            )
        assert {"0008_waiting", "0009_metadata"} <= applied()
    finally:
        call_command("migrate", "django_ox", "--fake", verbosity=0)
    assert "metadata" in task_columns()


@pytest.mark.django_db(transaction=True)
def test_waiting_rows_do_not_refuse_the_way_back_to_0008():
    # Unapplying 0009 alone leaves the table django-ox 1.10.0 runs on, waiting
    # rows included, so a plan that stops at 0008 is not refused.
    held = _waiting.enqueue(mt.plain_ok, [], {}, using="default")
    try:
        call_command("migrate", "django_ox", "0008_waiting", verbosity=0)
        assert "0009_metadata" not in applied()
        assert "0008_waiting" in applied()
        assert "metadata" not in task_columns()
        assert status_of(held.id) == OxTask.Status.WAITING
    finally:
        call_command("migrate", "django_ox", verbosity=0)
    assert "metadata" in task_columns()


@pytest.mark.django_db(transaction=True)
def test_a_plan_that_keeps_0008_asks_nothing_about_waiting_rows():
    _waiting.enqueue(mt.plain_ok, [], {}, using="default")
    conn = connections["default"]
    with CaptureQueriesContext(conn) as captured:
        call_command("migrate", "django_ox", verbosity=0)
    assert statements(captured)
    assert not [sql for sql in statements(captured) if "WAITING" in sql]


class KeepsTasksOffAlt:
    """A router that keeps django-ox's tables off the second database."""

    def allow_migrate(self, db, app_label, **hints):
        if app_label == "django_ox":
            return db != ALT
        return None


@pytest.mark.django_db(databases=["default", ALT], transaction=True)
def test_the_refusal_is_not_asked_of_a_database_the_router_keeps_tasks_off(settings):
    # 0008's own refusal does not run where the router keeps the app's
    # tables off a database, and neither does the early one. The second
    # database of the test settings has the table, which a routed project's
    # would not: a query for waiting rows there would be an error.
    OxTask.objects.using(ALT).create(
        task_path="tests.tasks.add",
        backend_name="default",
        status=OxTask.Status.WAITING,
        enqueued_at=timezone.now(),
    )
    settings.DATABASE_ROUTERS = [f"{__name__}.{KeepsTasksOffAlt.__name__}"]
    back = ("migrate", "django_ox", "0007_oxschedule")
    try:
        with CaptureQueriesContext(connections[ALT]) as captured:
            call_command(*back, database=ALT, verbosity=0)
        assert not [sql for sql in statements(captured) if "WAITING" in sql]
        assert "0008_waiting" not in applied(ALT)
    finally:
        call_command("migrate", "django_ox", database=ALT, verbosity=0)
    assert "0009_metadata" in applied(ALT)
