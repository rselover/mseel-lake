# Data notes

Things found in the source data that anyone building on the lake should know.
Landing keeps files exactly as downloaded, so problems in the source are recorded
here, not fixed there.

## Placeholder "404" files in the Boggess 17 pilot bundle

**Found:** 2026-12-08, by reading every file inside the landed zip.
**Dataset:** `mseel-boggess-17pilot-well-data`
**File:** `submission-f8d6cdac-f2ab-4488-91cb-fdeea892f475_20261208_201819.zip`
→ `boggess_17pilot.zip`

### What it is

19,670 of the 20,152 files in this bundle are not data. Each one is a small web
page (1,245 bytes) that says **"404 - File or directory not found"**, saved under
the name of a real data file. They have data file names (mostly `.dcm`) and sit in the
right folders, but opening one shows an error page, not a CT scan.

The likely cause is on the publisher's side: when the bundle was assembled, the
server could not find those files, and its "not found" page was saved in place of
each one. All 19,670 are byte-for-byte identical. It is not a download or landing
problem; the landed zip matches its manifest hash.

### What is affected

| File type | Stubs | Real | Where |
|---|---|---|---|
| `.dcm` (CT scan slices) | 19,656 | 0 | `17H Core Plugs/MSLPG_*` (ten scan folders) |
| `.dat` (mechanical test raw data) | 10 | 10 | `Core Analysis/Mechanical Properties/` |
| `.dlis` (binary well log) | 1 | 0 | `Pilot Hole Logs/Boggess_17H_CoreCalibrated_Petrophysical_Results/` |
| `.ml_` (mudlog) | 1 | 0 | `Pilot Hole Logs/Mudlogs/` |
| `.py`, `Thumbs.db` | 2 | 0 | `17H Core Plugs/Reslices/` |

- **CT scans:** every DICOM slice is a stub. The raw core-plug CT data is
  effectively missing from this download. The other image files in the bundle
  (`.tif`, `.jpg`, `.png`) are real.
- **Mechanical test `.dat` files:** the loose copies are stubs, but real copies of
  the same files exist inside the nested zips `NNE_Boggess_17H_2020UHSO-P031_TXC.zip`
  and `NNE_Boggess_17H_2020USHO-GEOM_Final.zip`.
- **Well logs:** all 16 `.las` files are real. The one `.dlis` stub has a real
  `.las` equivalent beside it.

### What is not affected

- `mseel-mip-production`: no stubs.
- `mseel-mip-3h-pilot-well-data`: no stubs.
- Production data and LAS well logs, the current scope of bronze, are complete.

### How to recognise a stub

- size is exactly 1,245 bytes
- content starts with `<!DOCTYPE html` and contains `404 - File or directory not found`
- sha256 `dc1d54dab6ec8c00f70137927504e4f222c8395f10760b6beecfcfa94e08249f`

Later layers should check for this and skip stubs instead of trying to parse them.
The planned bronze file inventory will carry an `is_stub` flag.

### If the CT data is ever needed

Re-downloading the same bundle will most likely give the same result. The options
are to download the DICOM files individually from the EDX dataset page, if they are
listed there, or to contact EDX support. Any new download lands under a new
`ingest_date`; the existing file is never replaced.

## Production CSV problems

**Found:** 2026-12-10, while building silver.
**Dataset:** `mseel-mip-production`

- **Malformed cumulative values.** In some rows of the MIP-5H files the cumulative
  column holds two numbers run together, e.g. `502.65502.64784` (apparently a rounded
  and an unrounded copy of the same value). 61 well-days are affected, all between
  May and August 2016. Silver leaves those cumulatives null and flags the day with
  `has_unparseable_cum`; the daily rates on those days are fine.
- **Thousands separators.** Some late-2020 values are written `1,351.31`. Silver strips
  the commas.
- **MIP-6H gas does not reconcile.** Summing the daily gas for MIP-6H gives about
  1,414 MMCF, but the file's own reported cumulative ends at about 1,521 MMCF, a gap
  of roughly 107 MMCF. The other three wells reconcile exactly. The cause is unknown;
  possibly production before the first day in the file, or days missing from it.
- **Zero-padded history.** The `-3a` and `-5a` files start on 2011-12-20 and hold
  zeros up to 2015-12-02, where the `-3` and `-5` files begin. These are real rows in
  the source and are kept.

## Other things worth knowing

- **Zips inside zips.** Files are nested up to three zips deep
  (e.g. submission zip → `mip_production.zip` → `gasdata.zip` → `data-3.csv`).
- **Duplicate files.** Many LAS logs appear more than once: loose in a folder and
  again inside a zip in the same folder, sometimes with "copy" in the name.
- **URL-encoded folder names.** Folders in the Boggess bundle contain literal `%20`
  where a space was intended (`Core%20Analysis`). They are kept as-is.
- **Well name only in the header.** Production CSVs have three columns such as
  `Date, MIP-3H Gas (MCF), MIP-3H Cum Gas (MMCF)`; the well is identified only by
  the column header and the file name.
- **OS junk inside the bundles.** `Thumbs.db` files from Windows are present and
  can be ignored.
