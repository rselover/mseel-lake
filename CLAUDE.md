# MSEEL data lake — project instructions

A small medallion-architecture data lake (landing → bronze → silver → gold) for public
Marcellus Shale Energy and Environment Laboratory (MSEEL) well data downloaded from
NETL EDX (https://edx.netl.doe.gov). Python + DuckDB + Delta Lake, dbt-duckdb later.

This file currently covers the **landing zone** only. Bronze/silver/gold sections come later.

**Status:** landing is built (`ingest/land.py`, tests in `ingest/tests/`) and the first
datasets are landed. `README.md` is the reader-facing overview; keep its status table
and dataset list current when layers or datasets are added.

## Repo layout

```
mseel-lake/
  CLAUDE.md
  README.md
  _inbox/          # where the user drops new downloads (not tracked)
  landing/         # immutable archive of original files (not tracked)
  bronze/          # (later)
  silver/          # (later)
  gold/            # (later)
  ingest/          # python code
  ref/             # small hand-maintained reference files (tracked)
  .gitignore
```

`.gitignore` must include: `_inbox/`, `landing/**` except `landing/manifest.csv`,
`bronze/`, `silver/`, `gold/`, `.venv/`, `__pycache__/`, `.pytest_cache/`, `.DS_Store`.
The manifest IS tracked in git.

## What landing is for

Landing holds the files exactly as they were downloaded, so every later layer can be
rebuilt from scratch and every row can be traced back to a specific file. It is
an archive, not a working area.

The folder structure uses Hive-style `key=value` partitions:

```
landing/
  source=netl_edx/
    dataset=mseel-boggess-1h-well-data/
      ingest_date=2026-12-08/
        <original file names, unchanged>
  manifest.csv
```

- `source` — who published the data. Currently only `netl_edx`.
- `dataset` — the EDX dataset slug, i.e. the last part of
  `https://edx.netl.doe.gov/dataset/<slug>`. Lowercase, hyphens.
- `ingest_date` — the date the file was landed (YYYY-MM-DD). A re-download of the
  same dataset on a later date gets a new `ingest_date` folder; nothing is overwritten.

DuckDB/Spark/Athena read these folder names as columns (`hive_partitioning=true`),
and the layout copies 1:1 to S3 or OneLake later (`landing/...` → `s3://bucket/landing/...`).

## Hard rules for landing

1. **Never modify, rename, unzip, or delete anything under `landing/`.** Read only.
   If something looks wrong, stop and tell the user.
2. Files keep their original names. Do not "clean up" names.
3. Do not unzip into landing. Later layers read zips directly (`zipfile`) or extract
   to a temp/scratch folder outside `landing/`.
4. Every file in landing has exactly one row in `landing/manifest.csv`.
5. Only `ingest/land.py` writes to landing. Never hand-copy files in.
6. After landing a file, set it read-only.

## Workflow: landing new files

The user downloads files from EDX and drops them into the inbox, in a folder named
after the dataset slug:

```
_inbox/
  mseel-boggess-1h-well-data/
    Boggess_1H.zip
  mseel-mip-production/
    some_file.zip
```

Then runs:

```
python ingest/land.py            # land everything in _inbox
python ingest/land.py --dry-run  # show what would happen, change nothing
python ingest/land.py --verify   # re-hash landing and compare to manifest
```

## Spec for `ingest/land.py`

Standard library only (pathlib, hashlib, csv, shutil, argparse, datetime, os, stat).
Must work on Windows, macOS and Linux.

For each file under `_inbox/<dataset-slug>/` (recursive; keep any subfolder structure):

1. Validate the slug: lowercase letters, digits, hyphens. If invalid, skip and report.
2. Compute sha256 (stream in chunks, files can be several GB) and size in bytes.
3. **Dedupe:** if the sha256 is already in the manifest, do not land it again.
   Report it as a duplicate, leave it in the inbox, and continue.
4. Destination:
   `landing/source=netl_edx/dataset=<slug>/ingest_date=<today>/<relative path>`.
   If that exact path already exists with a different hash, stop with an error.
   Never overwrite.
5. Copy (not move) to the destination, re-hash the copy, and confirm it matches.
   Only then delete the inbox copy.
6. Set the landed file read-only (`os.chmod(path, stat.S_IREAD | stat.S_IRGRP | stat.S_IROTH)`).
7. Append a row to `landing/manifest.csv` (create it with a header if it does not exist).
8. At the end, print a summary: landed / duplicates / skipped / errors.

`--dry-run` does steps 1–4 and prints the plan without copying or writing.
`--verify` walks `landing/`, re-hashes every file, and reports files missing from the
manifest, manifest rows with no file, and hash mismatches. It changes nothing.

### Manifest columns

| column | example |
|---|---|
| source | netl_edx |
| dataset | mseel-boggess-1h-well-data |
| ingest_date | 2026-12-08 |
| relative_path | source=netl_edx/dataset=mseel-boggess-1h-well-data/ingest_date=2026-12-08/Boggess_1H.zip |
| file_name | Boggess_1H.zip |
| size_bytes | 2341234567 |
| sha256 | 64-char hex |
| source_url | https://edx.netl.doe.gov/dataset/mseel-boggess-1h-well-data |
| landed_at_utc | 2026-12-08T20:35:12Z |
| notes | (blank unless the user adds one with `--note`) |

Appending to the manifest is the only allowed edit to it. Never rewrite or reorder
existing rows.

### Behaviour decided during implementation

- `.DS_Store`, `Thumbs.db` and `desktop.ini` are ignored in the inbox and by `--verify`.
- A file directly in `_inbox/` (not in a slug folder) is skipped and reported.
- The copy goes to `<name>.partial` first and is renamed after the re-hash matches.
- The manifest row is appended **before** the inbox copy is deleted, so a crash never
  leaves a landed file with no source and no record.
- An existing destination path stops the whole run (exit code 1), whether its content
  differs or matches-but-is-unregistered. Remaining inbox files are left alone.
- `--note` applies to every file landed in that run.
- Empty folders are left behind in `_inbox/`.
- Exit codes: `0` clean, `1` if landing hit an error or `--verify` found problems.

### Finding the dataset slug

On macOS a downloaded file remembers its origin:
`mdls -name kMDItemWhereFroms <file>` shows the `https://edx.netl.doe.gov/dataset/<slug>`
page it came from.

## Tests

Add `ingest/tests/test_land.py` (pytest) that uses a temp directory to check:
landing a file, the duplicate being skipped, no overwrite on a path collision,
`--dry-run` changing nothing, and `--verify` catching a tampered file.

Run with `.venv/bin/python -m pytest ingest/tests -q` (pytest lives in `.venv/`).
`land()` and `verify()` take a `root` argument, and the CLI a hidden `--root`, so tests
never touch the real `landing/`.

## Style

- Python 3.11+, type hints, small functions, no unnecessary dependencies.
- Paths always via `pathlib`, relative to the repo root.
- Clear console output; no silent failures.
