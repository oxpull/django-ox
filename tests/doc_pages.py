"""
Reading a docs page the way the tests that run its code need it: one
section, the code blocks of one language in it, and its prose.
"""

import re
from pathlib import Path

DOCS = Path(__file__).resolve().parent.parent / "docs"


def section(page, heading):
    """
    One section of a docs page: from `heading` to the next heading of its
    level or above. A `#` line inside a code block is a comment, not a
    heading.
    """
    level = len(heading) - len(heading.lstrip("#"))
    kept, inside, fenced = [], False, False
    for line in (DOCS / page).read_text().splitlines(keepends=True):
        if line.startswith("```"):
            fenced = not fenced
        elif not fenced and line.startswith("#"):
            hashes = len(line) - len(line.lstrip("#"))
            if inside and hashes <= level:
                break
            inside = inside or line.rstrip("\n") == heading
        if inside:
            kept.append(line)
    assert kept, f"{page} has no section {heading!r}"
    return "".join(kept)


def blocks(text, language):
    """The code blocks of `language` in `text`, in order."""
    return re.findall(rf"```{language}\n(.*?)```", text, re.DOTALL)


def prose(text):
    """The text outside code blocks, on one line."""
    return " ".join(re.sub(r"```.*?```", " ", text, flags=re.DOTALL).split())
