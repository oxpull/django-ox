# oxpull-1.2.0-src.tar.gz

This archive contains `src/oxpull` from the historical `oxpull` 1.2.0 release.
Two hazard-test files start worker processes using this source to exercise
mixed-version scenarios. `_historical.py` verifies and unpacks the archive;
the test loader uses the unpacked source without installing it.

- Source: earlier `oxpull` 1.2.0 source snapshot, dated 2026-09-12.
- Contents: 18 files, `src/oxpull/**`, `__version__ = "1.2.0"`. No LICENSE, README or tests.
- Archive SHA-256: `395c0deecf4310e1fce2dab537d88637084a98ed35bb8fa7b2c2742941c365a2`
- Tree digest: `57a24e1f3cf301ecab07fb3478d075c3668a3099da5c02536641f7d884dba518`
  (SHA-256 of the lines sorted by path `<sha256 of file>  <path>\n` for the 18 files)

Build from a tar stream of the historical `oxpull` 1.2.0 `src/oxpull` tree:

    python build_oxpull_1_2_0_src.py oxpull-1.2.0-src.tar.gz < INPUT.tar

The builder sorts entries, zeroes mtimes, uids and gids, fixes modes and writes a
gzip header with no name and no timestamp. Rebuilding gives the same bytes on one
zlib; if a different zlib compresses differently, the tree digest is the stable
check and the archive digest in `_historical.py` is updated with it.

Do not edit the archive. A change to what 1.2.0 shipped is a different fixture.

# django-ox-1.10.0-with-oxpull-src.tar.gz

This archive contains `src/django_ox` and `src/oxpull` exactly as tag `v1.10.0`
(`57bd374`) ships them. `test_metadata_mixed_fleet.py` starts processes on this
source to run real django-ox 1.10.0 workers, reconcilers and a producer, with the
optional app, against a table migrated by the current code. `_released.py`
verifies and unpacks the archive; the tests import the unpacked source without
installing it.

- Source: `git archive v1.10.0 src/django_ox src/oxpull`, tag `v1.10.0` on commit `57bd374`.
- Contents: 80 files, `src/django_ox/**` (54) and `src/oxpull/**` (26), `__version__ = "1.10.0"`. No LICENSE, README or tests.
- Archive SHA-256: `5ffd45430cbcc165dcd8240a232296c566f07afd8ed0bd4707efbf59c0513275`
- Tree digest: `7fb1b6b4801576825c236d186a9ef466c96579729ec5cf777554cb1582a6bef3`
  (SHA-256 of the lines sorted by path `<sha256 of file>  <path>\n` for the 80 files).
  The same digest comes from the blobs `git ls-tree -r v1.10.0 src/django_ox src/oxpull` names.

Build from the tag, with the builder beside it. The builder takes any tree; it
is named for the first archive it built.

    git archive -o INPUT.tar v1.10.0 src/django_ox src/oxpull
    python build_oxpull_1_2_0_src.py django-ox-1.10.0-with-oxpull-src.tar.gz < INPUT.tar

The base suite vendors `src/django_ox` of the same tag in `tests/fixtures/`.
This suite imports nothing from `tests/`, which is what lets a change there skip
it in CI, so it carries the source itself.

Do not edit the archive. A change to what 1.10.0 shipped is a different fixture.
