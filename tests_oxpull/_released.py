"""
The released django-ox 1.10.0 source, both of its apps, read from a vendored
archive.

tests_oxpull/test_metadata_mixed_fleet.py starts real 1.10.0 processes beside
the current code: the fleet a rolling deploy runs between `migrate` and the
last restart, on the optional app's own paths. The archive holds
src/django_ox and src/oxpull exactly as tag v1.10.0 ships them, so those
tests need no git history, no tag and no network. See fixtures/PROVENANCE.md.

The base suite keeps an archive of its own in tests/fixtures/, with
src/django_ox alone. This suite imports nothing from tests/, which is what
lets a change there skip it in CI, so the source is vendored here as well.
"""

import hashlib
import tarfile
from pathlib import Path

from ._historical import _tree_digest

ARCHIVE = (
    Path(__file__).resolve().parent
    / "fixtures"
    / "django-ox-1.10.0-with-oxpull-src.tar.gz"
)
ARCHIVE_SHA256 = "5ffd45430cbcc165dcd8240a232296c566f07afd8ed0bd4707efbf59c0513275"
TREE_SHA256 = "7fb1b6b4801576825c236d186a9ef466c96579729ec5cf777554cb1582a6bef3"
FILE_COUNT = 80
VERSION = "1.10.0"


def extract_released_django_ox(destination: Path) -> Path:
    """
    Unpack django-ox 1.10.0, with its oxpull app, into destination and
    return its `src` directory.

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
