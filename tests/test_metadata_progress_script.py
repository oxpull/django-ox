"""
The progress recipe's script, run under Node as docs/patterns.md prints it.

The page says the script writes the count as text, polls again while the
task has not finished, and stops once it has, or once the view answers
with an error. Here the page's own script runs with fetch, setTimeout and
its element stubbed. Each poll is answered with the next of a list of
answers shaped as the recipe's view answers, and a timer fires at once, so
nothing waits on a clock. The view's answers themselves are pinned by the
recipe's tests in tests/test_metadata_docs.py.
"""

import json
import os
import shutil
import subprocess

import pytest

from .doc_pages import blocks, section

NODE = shutil.which("node")
pytestmark = pytest.mark.skipif(NODE is None, reason="Node is not installed")

#: What the script runs beside: a page element that records what is written
#: to it, a fetch that hands out the next answer, and a timer that fires at
#: once. The record is printed when Node exits.
HARNESS = """
const answers = JSON.parse(process.env.ANSWERS);
const written = [];
const fetched = [];
const delays = [];
globalThis.document = {
  querySelector: (selector) => ({
    set textContent(value) {
      written.push([selector, value]);
    },
  }),
};
globalThis.fetch = async (url) => {
  fetched.push(url);
  const answer = answers.shift();
  return { ok: answer.ok, json: async () => answer.body };
};
globalThis.setTimeout = (poll, delay) => {
  delays.push(delay);
  queueMicrotask(poll);
};
process.on("exit", () => {
  console.log(JSON.stringify({ written, fetched, delays, left: answers.length }));
});
"""


def answer(status, metadata, *, finished=False):
    return {
        "ok": True,
        "body": {"status": status, "is_finished": finished, "metadata": metadata},
    }


def run_the_script(answers):
    (script,) = blocks(
        section("patterns.md", "## Show progress for a long task"), "javascript"
    )
    done = subprocess.run(  # noqa: S603
        [NODE, "--input-type=module", "-e", HARNESS + script],
        env={**os.environ, "ANSWERS": json.dumps(answers)},
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout.strip().splitlines()[-1])


def test_the_script_writes_the_count_and_stops_once_the_task_has_finished():
    seen = run_the_script(
        [
            answer("READY", {}),
            answer("RUNNING", {"total": 3, "done": 1}),
            answer("SUCCESSFUL", {"total": 3, "done": 3}, finished=True),
        ]
    )
    assert seen == {
        "written": [
            ["#import-progress", "0 of ?"],
            ["#import-progress", "1 of 3"],
            ["#import-progress", "SUCCESSFUL"],
        ],
        "fetched": ["/imports/progress/"] * 3,
        "delays": [1500, 1500],
        "left": 0,
    }


def test_a_failed_task_shows_its_status_and_polling_stops():
    seen = run_the_script(
        [
            answer("RUNNING", {"total": 2, "done": 2}),
            answer("FAILED", {"total": 2, "done": 2}, finished=True),
        ]
    )
    # A full bar is not a finished task: the script waits for the status.
    assert [value for _, value in seen["written"]] == ["2 of 2", "FAILED"]
    assert (seen["delays"], seen["left"]) == ([1500], 0)


def test_an_error_answer_writes_nothing_and_stops_the_polling():
    seen = run_the_script([{"ok": False, "body": None}])
    assert seen == {
        "written": [],
        "fetched": ["/imports/progress/"],
        "delays": [],
        "left": 0,
    }
