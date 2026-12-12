"""
The released django-ox 1.10.0 source, read from a vendored archive.

tests/test_metadata_mixed_fleet.py starts real 1.10.0 processes beside the
current code, the fleet a rolling deploy runs between `migrate` and the last
restart. The archive holds src/django_ox exactly as tag v1.10.0 ships it, so
those tests need no git history, no tag and no network. See
fixtures/PROVENANCE.md.
"""

import hashlib
import tarfile
from pathlib import Path

ARCHIVE = Path(__file__).resolve().parent / "fixtures" / "django-ox-1.10.0-src.tar.gz"
ARCHIVE_SHA256 = "44f3264c9273e4507f18c78395f8dfc745392ab3c1e14327a0b5e0e2ed4e0ed7"
TREE_SHA256 = "6a21c7d0056dc0c5ac4b8a800c09df3b6064ce74b37599b90d058677b15a0aec"
FILE_COUNT = 54
VERSION = "1.10.0"


def _tree_digest(root: Path) -> tuple[str, int]:
    """SHA-256 of 'sha256  path' lines for every file under root/src, sorted by path."""
    paths = sorted(
        (p for p in (root / "src").rglob("*") if p.is_file()),
        key=lambda p: p.relative_to(root).as_posix(),
    )
    lines = [
        f"{hashlib.sha256(p.read_bytes()).hexdigest()}  "
        f"{p.relative_to(root).as_posix()}\n"
        for p in paths
    ]
    return hashlib.sha256("".join(lines).encode()).hexdigest(), len(lines)


def extract_released_django_ox(destination: Path) -> Path:
    """
    Unpack django-ox 1.10.0 into destination and return its `src` directory.

    Raises AssertionError, never skips, when the archive or the unpacked
    tree does not match the recorded digests: a damaged fixture must fail
    the tests that depend on it rather than quietly drop them.
    """
    data = ARCHIVE.read_bytes()
    actual = hashlib.sha256(data).hexdigest()
    assert actual == ARCHIVE_SHA256, (
        f"{ARCHIVE.name} has SHA-256 {actual}, expected {ARCHIVE_SHA256}"
    )
    with tarfile.open(ARCHIVE, mode="r:gz") as tar:
        tar.extractall(destination, filter="data")
    tree, count = _tree_digest(destination)
    assert (tree, count) == (TREE_SHA256, FILE_COUNT), (
        f"the unpacked tree has digest {tree} over {count} files, "
        f"expected {TREE_SHA256} over {FILE_COUNT}"
    )
    return destination / "src"
