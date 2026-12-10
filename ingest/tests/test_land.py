"""Tests for ingest/land.py. Everything runs in a pytest temp directory."""

from __future__ import annotations

import csv
import os
import stat
import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import land  # noqa: E402

SLUG = "mseel-boggess-1h-well-data"
DAY = date(2026, 12, 8)
DEST_DIR = Path("landing") / "source=netl_edx" / f"dataset={SLUG}" / "ingest_date=2026-12-08"


def drop(root: Path, rel: str, content: bytes = b"well data", slug: str = SLUG) -> Path:
    """Put a file in the inbox, as the user would."""
    path = root / "_inbox" / slug / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)
    return path


def manifest_rows(root: Path) -> list[dict[str, str]]:
    with (root / "landing" / "manifest.csv").open(newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def snapshot(root: Path) -> dict[str, bytes]:
    return {p.relative_to(root).as_posix(): p.read_bytes() for p in root.rglob("*") if p.is_file()}


def test_lands_a_file(tmp_path: Path) -> None:
    src = drop(tmp_path, "Boggess_1H.zip", b"zip bytes")
    nested = drop(tmp_path, "logs/run 1.las", b"las bytes")

    summary = land.land(tmp_path, today=DAY, note="first pull")

    assert (summary.landed, summary.duplicates, summary.skipped, summary.errors) == (2, 0, 0, 0)
    dest = tmp_path / DEST_DIR / "Boggess_1H.zip"
    assert dest.read_bytes() == b"zip bytes"
    assert (tmp_path / DEST_DIR / "logs" / "run 1.las").read_bytes() == b"las bytes"
    assert not src.exists() and not nested.exists()
    assert not stat.S_IMODE(dest.stat().st_mode) & (stat.S_IWUSR | stat.S_IWGRP | stat.S_IWOTH)

    rows = manifest_rows(tmp_path)
    assert list(rows[0]) == land.MANIFEST_COLUMNS
    row = next(r for r in rows if r["file_name"] == "Boggess_1H.zip")
    assert row == {
        "source": "netl_edx",
        "dataset": SLUG,
        "ingest_date": "2026-12-08",
        "relative_path": f"source=netl_edx/dataset={SLUG}/ingest_date=2026-12-08/Boggess_1H.zip",
        "file_name": "Boggess_1H.zip",
        "size_bytes": "9",
        "sha256": land.sha256_of(dest),
        "source_url": f"https://edx.netl.doe.gov/dataset/{SLUG}",
        "landed_at_utc": row["landed_at_utc"],
        "notes": "first pull",
    }
    assert row["landed_at_utc"].endswith("Z")
    assert land.verify(tmp_path).ok


def test_duplicate_is_skipped_and_left_in_inbox(tmp_path: Path) -> None:
    drop(tmp_path, "a.zip", b"same")
    land.land(tmp_path, today=DAY)

    again = drop(tmp_path, "renamed.zip", b"same")
    summary = land.land(tmp_path, today=date(2026, 12, 9))

    assert (summary.landed, summary.duplicates) == (0, 1)
    assert again.exists()
    assert len(manifest_rows(tmp_path)) == 1
    assert not (tmp_path / "landing" / "source=netl_edx" / f"dataset={SLUG}" / "ingest_date=2026-12-09").exists()


def test_no_overwrite_on_path_collision(tmp_path: Path) -> None:
    drop(tmp_path, "a.zip", b"original")
    land.land(tmp_path, today=DAY)

    clash = drop(tmp_path, "a.zip", b"different")
    later = drop(tmp_path, "b.zip", b"after the clash")
    summary = land.land(tmp_path, today=DAY)

    assert (summary.landed, summary.errors) == (0, 1)
    assert (tmp_path / DEST_DIR / "a.zip").read_bytes() == b"original"
    assert clash.exists() and later.exists()  # run stopped, inbox untouched
    assert len(manifest_rows(tmp_path)) == 1


def test_cli_exits_1_on_path_collision(tmp_path: Path) -> None:
    # main() lands under today's date, so the first file must land on today's date too
    drop(tmp_path, "a.zip", b"original")
    land.land(tmp_path)
    drop(tmp_path, "a.zip", b"different")

    assert land.main(["--root", str(tmp_path)]) == 1


def test_same_name_on_a_later_date_gets_a_new_folder(tmp_path: Path) -> None:
    drop(tmp_path, "a.zip", b"v1")
    land.land(tmp_path, today=DAY)
    drop(tmp_path, "a.zip", b"v2")
    summary = land.land(tmp_path, today=date(2026, 12, 9))

    assert summary.landed == 1
    assert (tmp_path / DEST_DIR / "a.zip").read_bytes() == b"v1"
    assert len(manifest_rows(tmp_path)) == 2


def test_invalid_slug_and_loose_files_are_skipped(tmp_path: Path) -> None:
    bad = drop(tmp_path, "a.zip", slug="Bad_Slug")
    loose = tmp_path / "_inbox" / "loose.zip"
    loose.write_bytes(b"x")
    drop(tmp_path, ".DS_Store", b"junk")

    summary = land.land(tmp_path, today=DAY)

    assert (summary.landed, summary.skipped, summary.errors) == (0, 2, 0)
    assert bad.exists() and loose.exists()
    assert not (tmp_path / "landing").exists()


def test_dry_run_changes_nothing(tmp_path: Path) -> None:
    drop(tmp_path, "old.zip", b"old")
    land.land(tmp_path, today=DAY)
    drop(tmp_path, "new.zip", b"new")
    drop(tmp_path, "dupe.zip", b"old")
    before = snapshot(tmp_path)

    summary = land.land(tmp_path, dry_run=True, today=DAY)
    assert (summary.landed, summary.duplicates) == (1, 1)
    assert land.main(["--dry-run", "--root", str(tmp_path)]) == 0

    assert snapshot(tmp_path) == before


def test_verify_catches_problems(tmp_path: Path) -> None:
    drop(tmp_path, "a.zip", b"aaa")
    drop(tmp_path, "b.zip", b"bbb")
    land.land(tmp_path, today=DAY)
    assert land.main(["--verify", "--root", str(tmp_path)]) == 0

    tampered = tmp_path / DEST_DIR / "a.zip"
    os.chmod(tampered, stat.S_IREAD | stat.S_IWRITE)
    tampered.write_bytes(b"aaX")
    (tmp_path / DEST_DIR / "b.zip").unlink()
    (tmp_path / DEST_DIR / "stray.zip").write_bytes(b"hand-copied")
    before = snapshot(tmp_path)

    report = land.verify(tmp_path)

    prefix = f"source=netl_edx/dataset={SLUG}/ingest_date=2026-12-08/"
    assert report.hash_mismatches == [prefix + "a.zip"]
    assert report.missing_files == [prefix + "b.zip"]
    assert report.not_in_manifest == [prefix + "stray.zip"]
    assert land.main(["--verify", "--root", str(tmp_path)]) == 1
    assert snapshot(tmp_path) == before
