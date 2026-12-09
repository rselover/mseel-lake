"""Tests for ingest/bronze.py. Everything runs in a pytest temp directory."""

from __future__ import annotations

import io
import sys
import zipfile
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import pytest  # noqa: E402

pytest.importorskip("deltalake")

from deltalake import DeltaTable  # noqa: E402

import bronze  # noqa: E402
import land  # noqa: E402

STUB = (
    b"<!DOCTYPE html PUBLIC>\n<html><title>404 - File or directory not found.</title></html>"
)
GAS_CSV = b"Date,MIP-3H Gas (MCF),MIP-3H Cum Gas (MMCF)\n12/2/15,0,0\n12/3/15,125.5,0.1255\n,,\n"
LAS_20 = b"""~Version
 VERS.   2.0 : CWLS LOG ASCII STANDARD - VERSION 2.0
 WRAP.   NO  : One line per depth step
~Well
 STRT.FT  100.0 : START DEPTH
 WELL.    MIP 3H : WELL
 API .    47-061-01707 : API NUMBER
# a comment
~Curve
 DEPT.FT        : Depth
 GR  .GAPI      : Gamma Ray
~A
 100.0  55.1
 100.5  -999.25
 101.0
"""
LAS_12 = b"""~VERSION INFORMATION
 VERS.   1.2 :CWLS Log ASCII Standard - VERSION 1.2
~WELL INFORMATION
 WELL.   WELL: MIP 3H
~CURVE INFORMATION
 DEPT .F    :DEPTH
~A
 5.0
"""


def make_zip(files: dict[str, bytes]) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as zf:
        for name, data in files.items():
            zf.writestr(name, data)
    return buffer.getvalue()


def read(root: Path, table: str) -> list[dict]:
    return DeltaTable(str(root / "bronze" / table)).to_pyarrow_table(engine="datafusion").to_pylist()


@pytest.fixture
def lake(tmp_path: Path) -> Path:
    """A landing zone with one production zip (nested) and one log zip, plus a loose file."""
    gas_zip = make_zip({"data-3.csv": GAS_CSV})
    production = make_zip({"MIP_Production/gasdata.zip": gas_zip, "readme.txt": b"hello"})
    logs = make_zip(
        {
            "Logs/run1.las": LAS_20,
            "Logs/run1 copy.las": LAS_20,
            "Logs/old.las": LAS_12,
            "Logs/scan.dcm": STUB,
            "Logs/notes.csv": b"a,b\n1,2\n",
            "Logs/broken.zip": b"this is not a zip",
        }
    )
    inbox = tmp_path / "_inbox"
    for slug, name, data in [
        ("mseel-mip-production", "prod.zip", production),
        ("mseel-some-logs", "logs.zip", logs),
        ("mseel-some-logs", "readme.docx", b"not a zip"),
    ]:
        (inbox / slug).mkdir(parents=True, exist_ok=True)
        (inbox / slug / name).write_bytes(data)
    land.land(tmp_path, today=date(2026, 12, 8))
    return tmp_path


def test_inventory_lists_every_file_and_flags_stubs(lake: Path) -> None:
    bronze.build(lake)
    rows = read(lake, "file_inventory")
    by_path = {row["member_path"]: row for row in rows}

    assert set(by_path) == {
        "MIP_Production/gasdata.zip",
        "MIP_Production/gasdata.zip!/data-3.csv",
        "readme.txt",
        "Logs/run1.las",
        "Logs/run1 copy.las",
        "Logs/old.las",
        "Logs/scan.dcm",
        "Logs/notes.csv",
        "Logs/broken.zip",
        "",  # the loose readme.docx
    }
    assert [p for p, row in by_path.items() if row["is_stub"]] == ["Logs/scan.dcm"]
    assert [p for p, row in by_path.items() if row["is_archive"]] == ["MIP_Production/gasdata.zip"]
    nested = by_path["MIP_Production/gasdata.zip!/data-3.csv"]
    assert (nested["zip_depth"], nested["size_bytes"], nested["extension"]) == (2, len(GAS_CSV), ".csv")
    assert nested["dataset"] == "mseel-mip-production"
    assert by_path[""]["file_name"] == "readme.docx"
    assert by_path["Logs/broken.zip"]["note"] == "named .zip but is not a zip file"
    assert by_path["Logs/run1.las"]["sha256"] == by_path["Logs/run1 copy.las"]["sha256"]


def test_production_rows_keep_raw_strings_and_lineage(lake: Path) -> None:
    bronze.build(lake)
    rows = sorted(read(lake, "production_raw"), key=lambda row: row["row_number"])

    assert [(r["date_raw"], r["rate_raw"], r["cum_raw"]) for r in rows] == [
        ("12/2/15", "0", "0"),
        ("12/3/15", "125.5", "0.1255"),
    ]  # the all-empty line is dropped; the non-production notes.csv is not loaded
    assert rows[0]["rate_header"] == "MIP-3H Gas (MCF)"
    assert rows[0]["member_path"] == "MIP_Production/gasdata.zip!/data-3.csv"
    manifest = {row["dataset"]: row["sha256"] for row in land.read_manifest(lake / "landing" / "manifest.csv") if row["file_name"] == "prod.zip"}
    assert rows[0]["landing_sha256"] == manifest["mseel-mip-production"]


def test_las_is_parsed_once_per_distinct_content(lake: Path) -> None:
    bronze.build(lake)
    files = {row["file_name"]: row for row in read(lake, "las_file")}

    assert set(files) == {"run1.las", "old.las"}  # the exact copy is not loaded twice
    run1 = files["run1.las"]
    assert (run1["curve_count"], run1["data_rows"], run1["bad_rows"]) == (2, 3, 1)

    header = [r for r in read(lake, "las_header") if r["content_sha256"] == run1["content_sha256"]]
    items = {(r["section"], r["mnemonic"]): r for r in header}
    assert items[("W", "API")]["data"] == "47-061-01707"
    assert items[("W", "STRT")]["unit"] == "FT"
    assert items[("C", "GR")]["item_index"] == 1
    assert items[("C", "GR")]["description"] == "Gamma Ray"

    data = [r for r in read(lake, "las_data") if r["content_sha256"] == run1["content_sha256"]]
    values = {(r["row_number"], r["curve_index"]): r["value_raw"] for r in data}
    assert values == {(1, 0): "100.0", (1, 1): "55.1", (2, 0): "100.5", (2, 1): "-999.25", (3, 0): "101.0"}

    old = [r for r in read(lake, "las_header") if r["content_sha256"] == files["old.las"]["content_sha256"]]
    well = next(r for r in old if r["mnemonic"] == "WELL")
    assert (well["data"], well["description"]) == ("WELL", "MIP 3H")  # LAS 1.2 puts the value last


def test_rebuild_is_idempotent_and_never_touches_landing(lake: Path) -> None:
    def landing_state() -> dict[str, tuple[int, int]]:
        return {
            p.relative_to(lake).as_posix(): (p.stat().st_size, p.stat().st_mtime_ns)
            for p in (lake / "landing").rglob("*")
            if p.is_file()
        }

    before = landing_state()
    first = bronze.build(lake)
    second = bronze.build(lake)

    assert first == second
    assert len(read(lake, "production_raw")) == 2
    assert len(read(lake, "file_inventory")) == 10
    assert landing_state() == before


def test_parsers_handle_comma_delimited_las_and_colons() -> None:
    parsed = bronze.parse_las("~V\n DLM. COMMA : delimiter\n~C\n A. : a\n B. : b\n~Ascii\n1.0, 2.0\n")
    assert parsed.rows == [["1.0", "2.0"]]
    assert bronze.split_las_header_line("DATE.  12-Dec-2015 14:30 : Log date") == (
        "DATE", "", "12-Dec-2015 14:30", "Log date",
    )
    assert bronze.split_las_header_line("free text line") == ("", "", "free text line", "")
    assert bronze.is_stub(STUB) and not bronze.is_stub(b"<!DOCTYPE html> ok page")
