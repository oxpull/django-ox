from django.apps import AppConfig


class DjangoOxConfig(AppConfig):
    default_auto_field = "django.db.models.BigAutoField"
    name = "django_ox"
    verbose_name = "django-ox"

    def ready(self) -> None:
        # The Tasks framework registers its system check, the one that calls
        # every backend's check(), on import. A project whose settings and
        # URLconf import it nowhere would otherwise run `manage.py check`
        # without ever reaching the django_ox.E0xx checks. See compat for what
        # the backport needs instead.
        from .compat import import_tasks_framework

        import_tasks_framework()

        # A way back past 0008_waiting is refused before `migrate` unapplies
        # anything, not after the later migrations are already undone.
        from django.db.models.signals import pre_migrate

        from ._migrate_guard import DISPATCH_UID, refuse_the_way_back_while_waiting

        pre_migrate.connect(
            refuse_the_way_back_while_waiting, sender=self, dispatch_uid=DISPATCH_UID
        )
