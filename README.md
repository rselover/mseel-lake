# mseel-lake

A small medallion-architecture data lake for public well data from the
[Marcellus Shale Energy and Environment Laboratory](https://mseel.org) (MSEEL),
downloaded from [NETL EDX](https://edx.netl.doe.gov).

The goal is a lake where every table can be rebuilt from scratch and every row can
be traced back to the exact file it came from.

```
_inbox/  ──land.py──▶  landing/  ──▶  bronze/  ──▶  silver/  ──▶  gold/
downloads              immutable      raw tables    cleaned,       analysis-ready
                       originals      (Delta)       conformed      marts
```

**Stack:** Python 3.11+, DuckDB, Delta Lake, and dbt-duckdb for the later layers.

## Status

| Layer | State |
|---|---|
| Landing | Built and tested: `ingest/land.py` |
| Bronze | Planned |
| Silver | Planned |
| Gold | Planned |

## The landing zone

Landing holds files exactly as they were downloaded. It is an archive, not a
working area: nothing in it is ever modified, renamed, unzipped or deleted.

```
landing/
  source=netl_edx/
    dataset=mseel-mip-production/
      ingest_date=2026-12-08/
        <original file, original name>
  manifest.csv
```

- **Hive-style partitions.** DuckDB, Spark and Athena read `source`, `dataset` and
  `ingest_date` as columns, and the layout copies 1:1 to S3 or OneLake.
- **Append-only by date.** Re-downloading a dataset later creates a new
  `ingest_date` folder. Nothing is overwritten.
- **One manifest row per file.** `landing/manifest.csv` records the sha256, size,
  source URL and landing time of every file. It is the only part of `landing/`
  tracked in git; the data itself is not committed.

### What `land.py` guarantees

- **Content dedupe:** a file whose sha256 is already in the manifest is not landed
  again, even under a different name.
- **No overwrites:** if the destination path already exists, the run stops with an
  error.
- **Verified copies:** each file is copied, re-hashed, and only then removed from
  the inbox. Landed files are set read-only.
- **Auditable:** `--verify` re-hashes the whole archive and reports files missing
  from the manifest, manifest rows with no file, and hash mismatches.

It uses the standard library only and streams hashes in chunks, so multi-GB files
are fine.

## Usage

Download files from an EDX dataset page and drop them in a folder named after the
dataset slug (the last part of `https://edx.netl.doe.gov/dataset/<slug>`):

```
_inbox/
  mseel-mip-production/
    some_download.zip
```

Then:

```bash
python ingest/land.py --dry-run          # show the plan, change nothing
python ingest/land.py                    # land everything in _inbox
python ingest/land.py --note "re-pull"   # same, with a note in the manifest
python ingest/land.py --verify           # re-hash landing, compare to manifest
```

## Datasets landed so far

| EDX dataset | Files | Size |
|---|---|---|
| [mseel-mip-3h-pilot-well-data](https://edx.netl.doe.gov/dataset/mseel-mip-3h-pilot-well-data) | 2 | 10.9 GB |
| [mseel-boggess-17pilot-well-data](https://edx.netl.doe.gov/dataset/mseel-boggess-17pilot-well-data) | 1 | 1.8 GB |
| [mseel-mip-production](https://edx.netl.doe.gov/dataset/mseel-mip-production) | 1 | 1.3 MB |

See [landing/manifest.csv](landing/manifest.csv) for hashes and timestamps.

## Tests

```bash
python -m venv .venv
.venv/bin/pip install pytest
.venv/bin/python -m pytest ingest/tests -q
```

The tests run entirely in a temp directory and cover landing a file, duplicate
detection, refusing to overwrite on a path collision, `--dry-run` changing nothing,
and `--verify` catching a tampered, missing or unregistered file.

## Repo layout

```
ingest/      python code (land.py and its tests)
landing/     immutable originals (only manifest.csv is tracked)
bronze/ silver/ gold/   later layers (not yet built)
ref/         small hand-maintained reference files
_inbox/      drop zone for new downloads (not tracked)
CLAUDE.md    design rules and spec for each layer
```

## Data source

All data is published by the MSEEL project through the U.S. Department of Energy's
National Energy Technology Laboratory Energy Data eXchange (EDX). This repo contains
no data, only the code and the manifest describing what was downloaded.
