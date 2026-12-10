# MSEEL data lake — project instructions

A small medallion-architecture data lake (landing → bronze → silver → gold) for public
Marcellus Shale Energy and Environment Laboratory (MSEEL) well data downloaded from
NETL EDX (https://edx.netl.doe.gov). Python + DuckDB + Delta Lake, dbt-duckdb later.

This file covers the **landing zone**, **bronze** and **silver**, plus the planned gold model.

**Status:** landing (`ingest/land.py`), bronze (`ingest/bronze.py`) and silver (dbt, in
`transform/`) are built and tested, and the first datasets are landed. Gold is not built. `README.md` is the reader-facing overview; keep its status table
and dataset list current when layers or datasets are added.

## Repo layout

```
mseel-lake/
  CLAUDE.md
  README.md
  _inbox/          # where the user drops new downloads (not tracked)
  landing/         # immutable archive of original files (not tracked)
  bronze/          # Delta tables built by ingest/bronze.py (not tracked)
  transform/       # dbt project: silver tables now, gold views later
  warehouse/       # mseel.duckdb, built by dbt (not tracked)
  ingest/          # python code
  docs/            # data-notes.md: known problems in the source data (tracked)
  ref/             # small hand-maintained reference files (tracked)
  .gitignore
```

`.gitignore` must include: `_inbox/`, `landing/**` except `landing/manifest.csv`,
`bronze/`, `silver/`, `gold/`, `warehouse/`, `transform/target/`, `transform/logs/`, `.venv/`, `__pycache__/`, `.pytest_cache/`, `.DS_Store`.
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

## Source data problems

Problems in the downloaded data are never fixed in landing. Record them in
`docs/data-notes.md` and handle them in later layers. Known so far: 19,670 files in
the Boggess 17 pilot bundle are 1,245-byte "404 not found" HTML pages under data file
names (all the `.dcm` CT slices). Later layers must detect and skip these.

Current bronze scope is **production data and LAS well logs** only.

## Bronze

Bronze turns landed files into Delta tables with **no cleaning**: values stay as the
strings found in the file, plus lineage back to the landed file. Typing, renaming and
well matching happen in silver.

```
python ingest/bronze.py      # full rebuild of every bronze table (overwrite)
```

- Needs `deltalake` and `pyarrow` (`requirements.txt`). `land.py` stays stdlib-only.
- Every run is a full rebuild, so it is idempotent. `bronze/` is not tracked in git.
- Landing is only read. Nested zips are extracted to a system temp folder.
- A path inside a zip is written `outer.zip!/inner.zip!/file.csv` (`member_path`).
- Only landed files ending `.zip` are walked. A `.docx`/`.xlsx` is one file.
- Exact duplicate files (same sha256) are parsed once; `file_inventory` still lists
  every copy.
- Stubs (see `docs/data-notes.md`) are flagged `is_stub` and never parsed.

| table | grain | notes |
|---|---|---|
| `file_inventory` | one file inside a landed file | size, crc32, sha256 (files ≤ 64 MB), `is_stub`, `is_archive` |
| `production_raw` | one CSV row | `date_raw`, `rate_raw`, `cum_raw` + the three original header strings; only datasets in `PRODUCTION_DATASETS` |
| `las_file` | one distinct LAS file | lineage, curve count, data rows, `bad_rows` |
| `las_header` | one header line | `section` (V/W/P/C/O), `item_index`, `mnemonic`, `unit`, `data`, `description`, `raw_line` |
| `las_data` | one value | `row_number`, `curve_index` (= `item_index` of the `C` section), `value_raw` |

LAS quirks bronze deliberately leaves alone:
- LAS 1.2 writes `WELL. WELL: MIP 3H` (value after the colon); 2.0/3.0 write the value
  before it. Bronze stores both `data` and `description`; silver picks.
- Null markers differ per file (`-999.25`, `-9999`); they stay as text.
- Curve mnemonics repeat within a file, so curves are identified by `curve_index`.

## Silver

Silver is a dbt-duckdb project in `transform/`. It reads the bronze Delta tables with
`delta_scan` and builds typed tables in the DuckDB file `warehouse/mseel.duckdb`.

```
mkdir -p warehouse
dbt build --project-dir transform --profiles-dir transform   # run from the repo root
```

- Run from the repo root: `profiles.yml` and the source locations use paths relative to it.
- Schemas: `ref` (seeds from `ref/*.csv`), `staging` (views), `silver` (tables).
- `ref/wells.csv`, `ref/well_aliases.csv` and `ref/las_well_overrides.csv` are the
  hand-maintained well list, name aliases (upper-case letters and digits only) and
  manual LAS-to-well overrides. Edit these, never the models, to fix a well match.

| table | grain | notes |
|---|---|---|
| `silver.well` | well | from `ref/wells.csv`; API numbers for MIP-4H/5H/6H unknown |
| `silver.production_daily` | well × day | gas, water, reported cumulatives; overlapping CSVs deduplicated |
| `silver.las_file` | distinct LAS file | typed header attributes, lat/long (decimal only), `well_id`, `match_method`, `identity_conflict` |
| `silver.las_curve` | file × curve | `curve_index` 0 is the depth index |
| `silver.las_reading` | file × curve × depth | non-null numeric values only |

Rules decided while building silver:
- LAS header values: for LAS 1.x `~Well` items other than STRT/STOP/STEP/NULL the value
  is the text after the colon; everywhere else it is the text before it.
- Well matching order: manual override, API/UWI digits (first 10), well name (`WELL` or
  `WN`), well name inside the file name (longest alias wins). All 48 files match today.
- A LAS value within 0.06 of the file's NULL value is missing (a mudlog writes -999.2
  for -999.25).
- Reported cumulative values that are not numbers (two numbers run together) become
  null and set `has_unparseable_cum`. Thousands separators are stripped.
- `tests/assert_overlapping_production_agrees.sql` fails if overlapping CSVs ever disagree.

## Planned model (gold)

Production is the fact table; the model is a star where the data allows it. Gold is
dbt models materialized as views over silver, in a `gold` schema.

Decided 2026-12-08: **silver is built with dbt** (dbt-duckdb, reading the bronze Delta
tables); **gold is views only**, no materialized tables. Dagster, if added, comes last
as the orchestrator over land → bronze → dbt.

- `fact_production_daily` — grain well × day: `gas_mcf`, `cum_gas_mmcf`,
  `water_bbl`, `cum_water_bbl`. The `-3`/`-3a` and `-5`/`-5a` CSVs overlap; the
  overlapping days are identical and must be deduplicated.
- `dim_well` — one row per well, seeded from a hand-maintained `ref/wells.csv`
  (name, API number, aliases). Wells seen so far: production has MIP-3H, 4H, 5H, 6H;
  logs have MIP 3H (47-061-01707), MIP 3H ST01 (47-061-01717), MIP SW (47-061-01705)
  and Boggess 17H (47-061-01812). Only MIP-3H has both.
- `dim_date` — calendar.
- `dim_log` — one row per distinct LAS file, with `well_key`, `match_method` and
  depth range. **Well ↔ LAS matching is best-effort**: try the API/UWI digits, then
  the well name, then the file name, then a manual override file in `ref/`. Record
  which rule matched; never guess silently, leave `well_key` null if nothing matches.
- `dim_curve` and `fact_log_reading` (log × curve × depth) hang off `dim_log`.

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
