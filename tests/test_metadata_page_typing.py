"""
The typing the configuration page states for task metadata, checked by
mypy in strict mode.

"Django versions and typing" prints one snippet and says it passes strict
mypy with no ignore and no cast, through django_ox.task. It then lists what
the framework's own decorator needs for the same code: two ignores and a
cast. Both are cut from the page as it stands and type-checked here, with
the django-stubs plugin, so a page that drifts from the types fails.
"""

import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

from django_ox.compat import HAS_CORE_TASKS

from .doc_pages import blocks, prose, section

pytest.importorskip("mypy")
pytest.importorskip("mypy_django_plugin")

REPO = Path(__file__).resolve().parent.parent
TYPING = "### Django versions and typing"
OX_IMPORT = "from django_ox import OxTaskContext, task\n"
FRAMEWORK_IMPORT = (
    "from django.tasks import task\n"
    if HAS_CORE_TASKS
    else "from django_tasks import task\n"
)
ERROR = re.compile(r"^snippet\.py:(\d+): error: .*\[([a-z-]+)\]$")


def page():
    text = section("configuration.md", TYPING)
    (snippet,) = blocks(text, "python")
    return text, snippet


def mypy(tmp_path, code):
    """Strict mypy on `code` as snippet.py: its exit code and its errors."""
    (tmp_path / "snippet.py").write_text(code)
    config = tmp_path / "mypy.ini"
    config.write_text(
        "[mypy]\n"
        "strict = True\n"
        "plugins = mypy_django_plugin.main\n"
        f"mypy_path = {REPO / 'src'}\n"
        "\n"
        "[mypy.plugins.django-stubs]\n"
        "django_settings_module = tests.settings\n"
    )
    done = subprocess.run(  # noqa: S603
        [
            sys.executable,
            "-m",
            "mypy",
            "--config-file",
            str(config),
            "--cache-dir",
            str(tmp_path / "cache"),
            "snippet.py",
        ],
        cwd=tmp_path,
        env={
            **os.environ,
            "PYTHONPATH": os.pathsep.join([str(REPO), str(REPO / "src")]),
        },
        capture_output=True,
        text=True,
        timeout=600,
        check=False,
    )
    errors = {}
    for line in done.stdout.splitlines():
        found = ERROR.match(line)
        if found:
            errors[int(found[1])] = found[2]
    return done, errors


def line_of(code, needle):
    (number,) = [n for n, line in enumerate(code.splitlines(), 1) if needle in line]
    return number


def test_the_typed_snippet_passes_strict_mypy_with_no_ignore_and_no_cast(tmp_path):
    text, snippet = page()
    assert "This passes mypy's strict mode with no ignore and no cast" in prose(text)
    assert OX_IMPORT in snippet
    assert "type: ignore" not in snippet
    assert "cast(" not in snippet

    done, errors = mypy(tmp_path, snippet)
    assert (done.returncode, errors) == (0, {}), done.stdout + done.stderr


def test_the_frameworks_own_decorator_needs_the_three_things_the_page_lists(
    tmp_path,
):
    text, snippet = page()
    said = prose(text)
    assert re.findall(r"`# type: ignore\[([a-z-]+)\]`", said) == [
        "arg-type",
        "call-arg",
    ]
    assert "`# type: ignore[arg-type]` on the decorator line" in said
    assert "`# type: ignore[call-arg]` on `using(metadata=...)`" in said
    (cast_to,) = re.findall(r"A cast to `([^`]+)` before reading `metadata`", said)

    bare = snippet.replace(
        OX_IMPORT, FRAMEWORK_IMPORT + "\nfrom django_ox import OxTaskContext\n"
    )
    decorator = line_of(bare, "@task(")
    using = line_of(bare, ".using(metadata=")
    reading = line_of(bare, "result.metadata")
    _done, errors = mypy(tmp_path, bare)
    # Each listed ignore is for the line the page names, and the cast is for
    # the one error left: metadata read from the framework's TaskResult.
    assert errors == {decorator: "arg-type", using: "call-arg", reading: "attr-defined"}

    lines = bare.splitlines()
    lines[decorator - 1] += "  # type: ignore[arg-type]"
    lines[using - 1] += "  # type: ignore[call-arg]"
    lines[reading - 1] = lines[reading - 1].replace(
        "result.metadata", f'cast("{cast_to}", result).metadata'
    )
    remedied = (
        "from typing import Any, cast\n\nfrom django_ox import OxTaskResult\n"
        + "\n".join(lines)
        + "\n"
    )
    # Strict mode reports an ignore that is not needed, so passing also
    # shows that both ignores are.
    done, errors = mypy(tmp_path, remedied)
    assert (done.returncode, errors) == (0, {}), done.stdout + done.stderr
