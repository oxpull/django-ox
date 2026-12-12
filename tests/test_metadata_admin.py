"""
Task metadata in the admin: the task list reads the rows of its page without
the metadata column, and an action is handed its rows whole.

The shipped task admin deletes nothing, and its two actions read ids alone.
A project's own admin can do more with the rows it is handed. A delete action
hands each row to the pre_delete and post_delete receivers, and a receiver
that reads a column the read deferred sends a query of its own for it: in
post_delete, for a row that is already gone.
"""

import pytest
from django.contrib import admin
from django.contrib.admin import AdminSite
from django.contrib.auth.models import User
from django.db import connections
from django.db.models.signals import post_delete, pre_delete
from django.test.utils import CaptureQueriesContext
from django.urls import path, reverse

from django_ox.admin import OxTaskAdmin
from django_ox.bulk import enqueue_many
from django_ox.models import OxTask

from . import metadata_tasks as mt

STORED = {"trace_id": "t-1", "total": 5, "nested": {"items": [1, "two", None]}}

#: What record_rows was handed: each row's deferred fields and its metadata.
handed = []


class DeletingTaskAdmin(OxTaskAdmin):
    """A project's task admin that deletes rows and has an action of its own."""

    actions = (*OxTaskAdmin.actions, "record_rows")

    def has_delete_permission(self, request, obj=None):
        return True

    @admin.action(description="Record the selected rows")
    def record_rows(self, request, queryset):
        handed.extend(
            (row.get_deferred_fields(), row.__dict__.get("metadata"))
            for row in queryset
        )


site = AdminSite(name="deleting_admin")
site.register(OxTask, DeletingTaskAdmin)

#: This module is the URLconf of the tests below, so the site above has pages.
urlpatterns = [path("deleting-admin/", site.urls)]

CHANGELIST = "deleting_admin:django_ox_oxtask_changelist"


@pytest.fixture
def operator(client, settings):
    settings.ROOT_URLCONF = __name__
    client.force_login(User.objects.create_superuser("ops", "ops@example.com", "pw"))
    return client


def carrying(count):
    """`count` rows that carry STORED, by id."""
    task = mt.plain_ok.using(metadata=STORED)
    return [result.id for result in enqueue_many(task, [((), {})] * count)]


def statements(captured):
    return [query["sql"] for query in captured.captured_queries]


@pytest.mark.django_db
@pytest.mark.parametrize("signal", [pre_delete, post_delete], ids=["pre", "post"])
def test_a_delete_action_hands_each_receiver_the_row_whole(operator, signal):
    ids = carrying(2)
    seen = {}

    def receiver(instance, **kwargs):
        # Asked before the value is read, then read, as a receiver that keeps
        # a copy of what is deleted reads it.
        seen[str(instance.pk)] = (instance.get_deferred_fields(), instance.metadata)

    signal.connect(receiver, sender=OxTask)
    try:
        response = operator.post(
            reverse(CHANGELIST),
            {"action": "delete_selected", "_selected_action": ids, "post": "yes"},
        )
    finally:
        signal.disconnect(receiver, sender=OxTask)

    assert response.status_code == 302
    assert seen == {pk: (set(), STORED) for pk in ids}
    assert not OxTask.objects.filter(pk__in=ids).exists()


@pytest.mark.django_db
def test_an_action_is_handed_rows_that_carry_their_metadata(operator):
    ids = carrying(2)
    handed.clear()

    response = operator.post(
        reverse(CHANGELIST), {"action": "record_rows", "_selected_action": ids}
    )

    assert response.status_code == 302
    assert handed == [(set(), STORED), (set(), STORED)]


@pytest.mark.django_db
def test_the_list_still_reads_its_page_without_metadata(operator):
    ids = carrying(3)
    conn = connections["default"]

    with CaptureQueriesContext(conn) as listing:
        response = operator.get(reverse(CHANGELIST))

    assert response.status_code == 200
    body = response.content.decode()
    assert all(pk in body for pk in ids)
    # The page's rows come from a read that names the columns it shows and
    # not the one it never shows.
    reads = [
        sql for sql in statements(listing) if '"task_path"' in sql.replace("`", '"')
    ]
    assert reads, statements(listing)
    assert not [sql for sql in statements(listing) if mt.names_metadata(sql)]
