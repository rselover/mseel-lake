"""Build the bronze layer (Delta tables) from the landing zone.

    python ingest/bronze.py          # rebuild every bronze table from landing

Bronze is raw: values are kept as the strings found in the files, with lineage
columns pointing back to the landed file. Nothing is cleaned or typed here.
Every run is a full rebuild (overwrite), so bronze can always be regenerated.

Tables written under bronze/:
    file_inventory   one row per file inside every landed file (zips walked recursively)
    production_raw   rows of the production CSVs
    las_file         one row per distinct LAS file (by content)
    las_header       every header line of every distinct LAS file
    las_data         every data value of every distinct LAS file, in long form

Landing is only ever read. Nested zips are extracted to a system temp folder.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import shutil
import sys
import tempfile
import zipfile
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from typing import Iterator

import pyarrow as pa
from deltalake import write_deltalake

from land import LANDING_DIR, MANIFEST_NAME, REPO_ROOT, read_manifest

BRONZE_DIR = "bronze"
MEMBER_SEP = "!/"  # separates a zip from a path inside it: outer.zip!/inner.zip!/file.csv
PRODUCTION_DATASETS = {"mseel-mip-production"}
HASH_LIMIT_BYTES = 64 * 1024 * 1024  # members larger than this are not sha256-hashed
STUB_MAX_BYTES = 5000
MAX_ZIP_DEPTH = 6
CHUNK_BYTES = 8 * 1024 * 1024

INVENTORY_SCHEMA = pa.schema(
    [
        ("source", pa.string()),
        ("dataset", pa.string()),
        ("ingest_date", pa.string()),
        ("landing_path", pa.string()),
        ("landing_sha256", pa.string()),
        ("member_path", pa.string()),
        ("file_name", pa.string()),
        ("extension", pa.string()),
        ("zip_depth", pa.int32()),
        ("size_bytes", pa.int64()),
        ("crc32", pa.string()),
        ("sha256", pa.string()),
        ("is_archive", pa.bool_()),
        ("is_stub", pa.bool_()),
        ("note", pa.string()),
        ("_loaded_at_utc", pa.string()),
    ]
)
PRODUCTION_SCHEMA = pa.schema(
    [
        ("date_raw", pa.string()),
        ("rate_raw", pa.string()),
        ("cum_raw", pa.string()),
        ("date_header", pa.string()),
        ("rate_header", pa.string()),
        ("cum_header", pa.string()),
        ("row_number", pa.int32()),
        ("content_sha256", pa.string()),
        ("member_path", pa.string()),
        ("dataset", pa.string()),
        ("ingest_date", pa.string()),
        ("landing_sha256", pa.string()),
        ("_loaded_at_utc", pa.string()),
    ]
)
LAS_FILE_SCHEMA = pa.schema(
    [
        ("content_sha256", pa.string()),
        ("file_name", pa.string()),
        ("member_path", pa.string()),
        ("dataset", pa.string()),
        ("ingest_date", pa.string()),
        ("landing_sha256", pa.string()),
        ("size_bytes", pa.int64()),
        ("header_lines", pa.int32()),
        ("curve_count", pa.int32()),
        ("data_rows", pa.int32()),
        ("bad_rows", pa.int32()),
        ("_loaded_at_utc", pa.string()),
    ]
)
LAS_HEADER_SCHEMA = pa.schema(
    [
        ("content_sha256", pa.string()),
        ("section", pa.string()),
        ("section_title", pa.string()),
        ("item_index", pa.int32()),
        ("line_number", pa.int32()),
        ("mnemonic", pa.string()),
        ("unit", pa.string()),
        ("data", pa.string()),
        ("description", pa.string()),
        ("raw_line", pa.string()),
    ]
)
LAS_DATA_SCHEMA = pa.schema(
    [
        ("content_sha256", pa.string()),
        ("row_number", pa.int32()),
        ("curve_index", pa.int32()),
        ("value_raw", pa.string()),
    ]
)


# ---------------------------------------------------------------- parsing


@dataclass
class LasParsed:
    header: list[dict] = field(default_factory=list)
    rows: list[list[str]] = field(default_factory=list)

    @property
    def curve_count(self) -> int:
        return sum(1 for item in self.header if item["section"] == "C")

    @property
    def bad_rows(self) -> int:
        """Data rows whose value count differs from the number of curves."""
        expected = self.curve_count
        return sum(1 for row in self.rows if len(row) != expected)


def decode_text(data: bytes) -> str:
    try:
        return data.decode("utf-8-sig")
    except UnicodeDecodeError:
        return data.decode("latin-1")


def is_stub(data: bytes) -> bool:
    """True for the publisher's '404 not found' HTML page saved under a data file name."""
    head = data.lstrip()[:20].lower()
    return len(data) <= STUB_MAX_BYTES and head.startswith(b"<!doctype html") and b"404" in data


def split_las_header_line(line: str) -> tuple[str, str, str, str]:
    """Split 'MNEM.UNIT  DATA : DESCRIPTION' into its four parts, all as raw strings.

    The mnemonic ends at the first dot, the unit runs to the next whitespace, and the
    description follows the last colon. Which of data/description holds the value
    differs between LAS versions; that is resolved in silver, not here.
    """
    head, colon, description = line.rpartition(":")
    if not colon:
        head, description = line, ""
    mnemonic, dot, rest = head.partition(".")
    if not dot:
        return "", "", head.strip(), description.strip()
    if rest[:1].isspace() or not rest:
        unit, data = "", rest
    else:
        unit, _, data = rest.partition(" ")
        if "\t" in unit:
            unit, _, tail = unit.partition("\t")
            data = tail + " " + data
    return mnemonic.strip(), unit.strip(), data.strip(), description.strip()


def parse_las(text: str) -> LasParsed:
    """Parse LAS 1.2 / 2.0 / 3.0 text. The data section is any section starting '~A'."""
    parsed = LasParsed()
    section, title, item_index, delimiter = "", "", 0, None
    for line_number, raw in enumerate(text.splitlines(), start=1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("~"):
            section, title, item_index = line[1:2].upper(), line, 0
            continue
        if section == "A":
            cells = line.split(delimiter) if delimiter else line.split()
            parsed.rows.append([cell.strip() for cell in cells])
            continue
        mnemonic, unit, data, description = split_las_header_line(line)
        parsed.header.append(
            {
                "section": section,
                "section_title": title,
                "item_index": item_index,
                "line_number": line_number,
                "mnemonic": mnemonic,
                "unit": unit,
                "data": data,
                "description": description,
                "raw_line": raw.rstrip(),
            }
        )
        item_index += 1
        if section == "V" and mnemonic.upper() == "DLM":
            delimiter = {"COMMA": ",", "TAB": "\t"}.get(data.upper())
    return parsed


def parse_production_csv(text: str) -> tuple[list[str], list[tuple[int, list[str]]]]:
    """Return (header, [(row_number, cells)]) skipping lines that are entirely empty."""
    reader = csv.reader(io.StringIO(text))
    header = [cell.strip() for cell in next(reader, [])]
    rows = [
        (number, row)
        for number, row in enumerate(reader, start=1)
        if any(cell.strip() for cell in row)
    ]
    return header, rows


# ---------------------------------------------------------------- walking landing


@dataclass
class Member:
    """One file found in landing: a landed file itself, or a file inside a zip."""

    member_path: str  # "" for a landed file that is not inside a zip
    file_name: str
    zip_depth: int
    size_bytes: int
    crc32: str | None
    sha256: str | None
    data: bytes | None  # content, when small enough to have been read
    is_archive: bool = False
    note: str = ""

    @property
    def extension(self) -> str:
        return PurePosixPath(self.file_name).suffix.lower()


def _extract_and_hash(zf: zipfile.ZipFile, info: zipfile.ZipInfo, dest: Path) -> str:
    digest = hashlib.sha256()
    with zf.open(info) as src, dest.open("wb") as out:
        while chunk := src.read(CHUNK_BYTES):
            digest.update(chunk)
            out.write(chunk)
    return digest.hexdigest()


def walk_zip(zf: zipfile.ZipFile, prefix: str, depth: int, scratch: Path) -> Iterator[Member]:
    """Yield every file in a zip, descending into nested zips via a scratch folder."""
    for info in zf.infolist():
        if info.is_dir():
            continue
        path = prefix + info.filename
        member = Member(
            member_path=path,
            file_name=PurePosixPath(info.filename).name,
            zip_depth=depth,
            size_bytes=info.file_size,
            crc32=f"{info.CRC:08x}",
            sha256=None,
            data=None,
        )
        if member.extension == ".zip" and depth < MAX_ZIP_DEPTH:
            extracted = scratch / f"nested_{depth}.zip"
            member.sha256 = _extract_and_hash(zf, info, extracted)
            try:
                if zipfile.is_zipfile(extracted):
                    with zipfile.ZipFile(extracted) as inner:
                        member.is_archive = True
                        yield member
                        yield from walk_zip(inner, path + MEMBER_SEP, depth + 1, scratch)
                else:
                    if info.file_size <= STUB_MAX_BYTES:
                        member.data = extracted.read_bytes()
                    if member.data is None or not is_stub(member.data):
                        member.note = "named .zip but is not a zip file"
                    yield member
            finally:
                extracted.unlink(missing_ok=True)
            continue
        if info.file_size <= HASH_LIMIT_BYTES or member.extension in {".las", ".csv"}:
            member.data = zf.read(info)
            member.sha256 = hashlib.sha256(member.data).hexdigest()
        yield member


def walk_landed_file(path: Path, manifest_row: dict[str, str], scratch: Path) -> Iterator[Member]:
    """Yield the members of one landed file (itself, if it is not a zip)."""
    # Only .zip files are walked; a .docx or .xlsx is technically a zip but is one file.
    if path.suffix.lower() == ".zip" and zipfile.is_zipfile(path):
        with zipfile.ZipFile(path) as zf:
            yield from walk_zip(zf, "", 1, scratch)
        return
    size = path.stat().st_size
    data = path.read_bytes() if size <= HASH_LIMIT_BYTES else None
    yield Member("", path.name, 0, size, None, manifest_row["sha256"], data)


# ---------------------------------------------------------------- writing


class DeltaWriter:
    """Overwrite a Delta table with the first batch and append the rest."""

    def __init__(self, path: Path, schema: pa.Schema) -> None:
        self.path, self.schema, self.rows, self._started = path, schema, 0, False

    def add(self, table: pa.Table) -> None:
        mode = "append" if self._started else "overwrite"
        extra = {} if self._started else {"schema_mode": "overwrite"}
        write_deltalake(str(self.path), table, mode=mode, **extra)
        self._started = True
        self.rows += table.num_rows

    def add_rows(self, rows: list[dict]) -> None:
        self.add(pa.Table.from_pylist(rows, schema=self.schema))

    def finish(self) -> None:
        if not self._started:  # still replace any older table with an empty one
            self.add(self.schema.empty_table())


def las_data_table(content_sha256: str, rows: list[list[str]]) -> pa.Table:
    row_numbers = [n for n, row in enumerate(rows, start=1) for _ in row]
    curve_indexes = [i for row in rows for i in range(len(row))]
    values = [value for row in rows for value in row]
    return pa.table(
        {
            "content_sha256": pa.array([content_sha256] * len(values), pa.string()),
            "row_number": pa.array(row_numbers, pa.int32()),
            "curve_index": pa.array(curve_indexes, pa.int32()),
            "value_raw": pa.array(values, pa.string()),
        },
        schema=LAS_DATA_SCHEMA,
    )


# ---------------------------------------------------------------- build


def build(root: Path = REPO_ROOT) -> dict[str, int]:
    """Rebuild all bronze tables from landing. Returns row counts per table."""
    landing = root / LANDING_DIR
    bronze = root / BRONZE_DIR
    manifest = read_manifest(landing / MANIFEST_NAME)
    loaded_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    writers = {
        "file_inventory": DeltaWriter(bronze / "file_inventory", INVENTORY_SCHEMA),
        "production_raw": DeltaWriter(bronze / "production_raw", PRODUCTION_SCHEMA),
        "las_file": DeltaWriter(bronze / "las_file", LAS_FILE_SCHEMA),
        "las_header": DeltaWriter(bronze / "las_header", LAS_HEADER_SCHEMA),
        "las_data": DeltaWriter(bronze / "las_data", LAS_DATA_SCHEMA),
    }
    inventory: list[dict] = []
    production: list[dict] = []
    las_files: list[dict] = []
    seen_content: set[str] = set()  # parsed files, so exact duplicates load once
    warnings: list[str] = []

    print(f"Building bronze from {len(manifest)} landed file(s) in {landing}")
    with tempfile.TemporaryDirectory(prefix="mseel_bronze_") as tmp:
        for row in manifest:
            landed = landing / row["relative_path"]
            if not landed.is_file():
                warnings.append(f"manifest row has no file: {row['relative_path']}")
                continue
            lineage = {
                "dataset": row["dataset"],
                "ingest_date": row["ingest_date"],
                "landing_sha256": row["sha256"],
            }
            count_before = len(inventory)
            for member in walk_landed_file(landed, row, Path(tmp)):
                stub = member.data is not None and is_stub(member.data)
                inventory.append(
                    {
                        "source": row["source"],
                        **lineage,
                        "landing_path": row["relative_path"],
                        "member_path": member.member_path,
                        "file_name": member.file_name,
                        "extension": member.extension,
                        "zip_depth": member.zip_depth,
                        "size_bytes": member.size_bytes,
                        "crc32": member.crc32,
                        "sha256": member.sha256,
                        "is_archive": member.is_archive,
                        "is_stub": stub,
                        "note": member.note,
                        "_loaded_at_utc": loaded_at,
                    }
                )
                if member.note:
                    warnings.append(f"{member.member_path}: {member.note}")
                if stub or member.data is None or member.sha256 in seen_content:
                    continue

                if member.extension == ".las":
                    seen_content.add(member.sha256)
                    parsed = parse_las(decode_text(member.data))
                    for item in parsed.header:
                        item["content_sha256"] = member.sha256
                    writers["las_header"].add_rows(parsed.header)
                    writers["las_data"].add(las_data_table(member.sha256, parsed.rows))
                    las_files.append(
                        {
                            "content_sha256": member.sha256,
                            "file_name": member.file_name,
                            "member_path": member.member_path,
                            **lineage,
                            "size_bytes": member.size_bytes,
                            "header_lines": len(parsed.header),
                            "curve_count": parsed.curve_count,
                            "data_rows": len(parsed.rows),
                            "bad_rows": parsed.bad_rows,
                            "_loaded_at_utc": loaded_at,
                        }
                    )
                    if parsed.bad_rows:
                        warnings.append(
                            f"{member.file_name}: {parsed.bad_rows} of {len(parsed.rows)} data "
                            f"rows do not have {parsed.curve_count} values"
                        )
                elif member.extension == ".csv" and row["dataset"] in PRODUCTION_DATASETS:
                    seen_content.add(member.sha256)
                    header, rows = parse_production_csv(decode_text(member.data))
                    if len(header) != 3:
                        warnings.append(
                            f"{member.member_path}: expected 3 columns, found {len(header)}; skipped"
                        )
                        continue
                    for number, cells in rows:
                        cells = (cells + ["", "", ""])[:3]
                        production.append(
                            {
                                "date_raw": cells[0],
                                "rate_raw": cells[1],
                                "cum_raw": cells[2],
                                "date_header": header[0],
                                "rate_header": header[1],
                                "cum_header": header[2],
                                "row_number": number,
                                "content_sha256": member.sha256,
                                "member_path": member.member_path,
                                **lineage,
                                "_loaded_at_utc": loaded_at,
                            }
                        )
            print(f"  read {len(inventory) - count_before:6,} file(s) from {landed.name}")

    writers["file_inventory"].add_rows(inventory)
    writers["production_raw"].add_rows(production)
    writers["las_file"].add_rows(las_files)
    for writer in writers.values():
        writer.finish()

    for warning in warnings:
        print(f"  WARNING  {warning}")
    counts = {name: writer.rows for name, writer in writers.items()}
    stubs = sum(1 for item in inventory if item["is_stub"])
    print(f"Wrote Delta tables to {bronze}:")
    for name, rows in counts.items():
        print(f"  {name:15} {rows:>12,} rows")
    print(f"Summary: {stubs:,} stub file(s) flagged / {len(warnings)} warning(s)")
    return counts


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Rebuild the bronze Delta tables from landing/.")
    parser.add_argument("--root", type=Path, default=REPO_ROOT, help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    build(args.root)
    return 0


if __name__ == "__main__":
    sys.exit(main())
