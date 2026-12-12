"""
The suite's settings for one engine, named by OX_BASE_SETTINGS, plus
"legacy": a second database configured with "AUTOCOMMIT": False and a
persistent connection, as a project configures a database whose
transactions it manages itself.

tests/test_autocommit_off_database_runner.py runs
tests/autocommit_off_database_runner_cases.py under these settings, in
pytest sessions of their own, so that Django's own test setup prepares
legacy as a project's test runner does. legacy is on the primary engine's
server. Django's test setup cannot prepare one on SQLite: its schema editor
refuses to run on a connection with autocommit off.
"""

import importlib
import os

from django.core.exceptions import ImproperlyConfigured

_base = importlib.import_module(os.environ["OX_BASE_SETTINGS"])
globals().update({name: value for name, value in vars(_base).items() if name.isupper()})

_default = _base.DATABASES["default"]
if _default["ENGINE"] == "django.db.backends.sqlite3":
    raise ImproperlyConfigured("legacy needs a PostgreSQL or MySQL server")

DATABASES = {
    **_base.DATABASES,
    "legacy": {
        **{
            key: value
            for key, value in _default.items()
            if key not in ("OPTIONS", "TEST")
        },
        "NAME": f"{_default['NAME']}_legacy",
        # Its own connections, outside any pool the primary database uses.
        "OPTIONS": {
            key: value
            for key, value in _default.get("OPTIONS", {}).items()
            if key != "pool"
        },
        "AUTOCOMMIT": False,
        "CONN_MAX_AGE": None,
        "TEST": {"MIGRATE": False},
    },
}

# Nothing of the suite's lives on legacy: the tasks only read from it.
DATABASE_ROUTERS = ["tests.settings_autocommit_off_database.NothingOnLegacy"]


class NothingOnLegacy:
    def allow_migrate(self, db, app_label, **hints):
        return False if db == "legacy" else None
