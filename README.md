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
| Bronze | Built and tested: `ingest/bronze.py` (production data and LAS well logs) |
| Silver | Built and tested: dbt models in `transform/` (typed, deduplicated, wells matched) |
| Gold | Planned: star schema with daily production as the fact table |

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

## The bronze layer

Bronze turns the landed zips into Delta tables without cleaning anything: values
stay as the strings found in the files, and every row carries lineage back to the
landed file it came from. Each run is a full rebuild.

```bash
python ingest/bronze.py
```

| Table | Rows | What it holds |
|---|---|---|
| `file_inventory` | 20,326 | Every file inside every landed zip (nested zips included), with size, hashes and a flag for placeholder files |
| `production_raw` | 33,829 | Daily gas and water rows from the 12 production CSVs |
| `las_file` | 48 | One row per distinct LAS well log (exact duplicates are loaded once) |
| `las_header` | 6,342 | Every LAS header line: well info, parameters, curve definitions |
| `las_data` | 12,510,720 | Every log value in long form (file, row, curve, value) |

Images, PDFs, CT scans and binary DLIS logs stay in landing and appear only in
`file_inventory`.

## The silver layer

Silver is a [dbt](https://www.getdbt.com/) project (`transform/`) running on DuckDB. It
reads the bronze Delta tables and builds typed, deduplicated tables, with each LAS log
matched to a well.

```bash
mkdir -p warehouse
dbt build --project-dir transform --profiles-dir transform
```

| Table | Rows | What it holds |
|---|---|---|
| `well` | 7 | Wells from the hand-maintained `ref/wells.csv` |
| `production_daily` | 13,200 | Daily gas and water for MIP-3H, 4H, 5H and 6H, 2011-12-20 to 2020-12-31 |
| `las_file` | 48 | Each LAS log with its well, API number, depth range and location |
| `las_curve` | 2,227 | Curve definitions (mnemonic, unit, description) per log |
| `las_reading` | 11,879,922 | Log values by file, curve and depth, with null markers removed |

Well identifiers in the logs come in many spellings (`47-061-01707-00-00`,
`47061017070000`, `MIP_3H`, `BOGGESS #17`). Silver matches each log to a well by API
number first, then by name, and records which rule matched. All 48 logs match.

dbt runs 16 data tests on every build: keys are unique and not null, every well
reference resolves, overlapping production files agree, and no log has conflicting
well identifiers.

## Datasets landed so far

| EDX dataset | Files | Size |
|---|---|---|
| [mseel-mip-3h-pilot-well-data](https://edx.netl.doe.gov/dataset/mseel-mip-3h-pilot-well-data) | 2 | 10.9 GB |
| [mseel-boggess-17pilot-well-data](https://edx.netl.doe.gov/dataset/mseel-boggess-17pilot-well-data) | 1 | 1.8 GB |
| [mseel-mip-production](https://edx.netl.doe.gov/dataset/mseel-mip-production) | 1 | 1.3 MB |

See [landing/manifest.csv](landing/manifest.csv) for hashes and timestamps, and
[docs/data-notes.md](docs/data-notes.md) for known problems in the source data.

## Tests

```bash
python -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/python -m pytest ingest/tests -q
```

The tests run entirely in a temp directory and cover landing a file, duplicate
detection, refusing to overwrite on a path collision, `--dry-run` changing nothing,
and `--verify` catching a tampered, missing or unregistered file. The bronze tests
build a small landing zone and check the inventory, stub detection, nested zips,
LAS parsing across versions, duplicate handling and that a rebuild is idempotent.

## Repo layout

```
ingest/      python code (land.py, bronze.py and their tests)
landing/     immutable originals (only manifest.csv is tracked)
bronze/      Delta tables built from landing (not tracked)
transform/   dbt project for silver (and gold, later)
warehouse/   DuckDB database built by dbt (not tracked)
docs/        notes on the source data and its known problems
ref/         hand-maintained well list, aliases and match overrides
_inbox/      drop zone for new downloads (not tracked)
CLAUDE.md    design rules and spec for each layer
```

## Data source

All data is published by the MSEEL project through the U.S. Department of Energy's
National Energy Technology Laboratory Energy Data eXchange (EDX). This repo contains
no data, only the code and the manifest describing what was downloaded.
