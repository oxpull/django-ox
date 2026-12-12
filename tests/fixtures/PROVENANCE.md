# django-ox-1.10.0-src.tar.gz

This archive contains `src/django_ox` exactly as tag `v1.10.0` (`57bd374`)
ships it. `tests/test_metadata_mixed_fleet.py` starts processes on this source
to run a real django-ox 1.10.0 worker and producer against a table migrated by
the current code. `tests/_historical.py` verifies and unpacks the archive; the
tests import the unpacked source without installing it.

- Source: `git archive v1.10.0 src/django_ox`, tag `v1.10.0` on commit `57bd374`.
- Contents: 54 files, `src/django_ox/**`, `__version__ = "1.10.0"`. No `oxpull`, LICENSE, README or tests.
- Archive SHA-256: `44f3264c9273e4507f18c78395f8dfc745392ab3c1e14327a0b5e0e2ed4e0ed7`
- Tree digest: `6a21c7d0056dc0c5ac4b8a800c09df3b6064ce74b37599b90d058677b15a0aec`
  (SHA-256 of the lines sorted by path `<sha256 of file>  <path>\n` for the 54 files).
  The same digest comes from the blobs `git ls-tree -r v1.10.0 src/django_ox` names.

Build from the tag:

    git archive -o INPUT.tar v1.10.0 src/django_ox
    python build_django_ox_1_10_0_src.py django-ox-1.10.0-src.tar.gz < INPUT.tar

The builder sorts entries, zeroes mtimes, uids and gids, fixes modes and writes a
gzip header with no name and no timestamp. Rebuilding gives the same bytes on one
zlib; if a different zlib compresses differently, the tree digest is the stable
check and the archive digest in `_historical.py` is updated with it.

Do not edit the archive. A change to what 1.10.0 shipped is a different fixture.
