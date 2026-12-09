"""Land files from _inbox/ into the immutable landing zone.

    python ingest/land.py            # land everything in _inbox
    python ingest/land.py --dry-run  # show what would happen, change nothing
    python ingest/land.py --verify   # re-hash landing and compare to manifest

See CLAUDE.md for the full spec. Standard library only.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import os
import re
import shutil
import stat
import sys
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
INBOX_DIR = "_inbox"
LANDING_DIR = "landing"
MANIFEST_NAME = "manifest.csv"
SOURCE = "netl_edx"
SOURCE_URL_PREFIX = "https://edx.netl.doe.gov/dataset/"
MANIFEST_COLUMNS = [
    "source",
    "dataset",
    "ingest_date",
    "relative_path",
    "file_name",
    "size_bytes",
    "sha256",
    "source_url",
    "landed_at_utc",
    "notes",
]
SLUG_RE = re.compile(r"[a-z0-9-]+")
# Files the OS drops into folders on its own; never data, never landed.
OS_JUNK = {".DS_Store", "Thumbs.db", "desktop.ini"}
CHUNK_BYTES = 8 * 1024 * 1024
READ_ONLY = stat.S_IREAD | stat.S_IRGRP | stat.S_IROTH


class LandingError(Exception):
    """A problem that must stop the run (e.g. a path collision in landing)."""


@dataclass
class Summary:
    landed: int = 0
    duplicates: int = 0
    skipped: int = 0
    errors: int = 0


@dataclass
class VerifyReport:
    checked: int = 0
    not_in_manifest: list[str] = field(default_factory=list)
    missing_files: list[str] = field(default_factory=list)
    hash_mismatches: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not (self.not_in_manifest or self.missing_files or self.hash_mismatches)


# ---------------------------------------------------------------- helpers


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(CHUNK_BYTES):
            digest.update(chunk)
    return digest.hexdigest()


def is_valid_slug(slug: str) -> bool:
    return SLUG_RE.fullmatch(slug) is not None


def read_manifest(manifest: Path) -> list[dict[str, str]]:
    if not manifest.exists():
        return []
    with manifest.open(newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def append_manifest_row(manifest: Path, row: dict[str, str]) -> None:
    """Append one row; create the file with a header if it does not exist."""
    is_new = not manifest.exists()
    manifest.parent.mkdir(parents=True, exist_ok=True)
    with manifest.open("a", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=MANIFEST_COLUMNS, lineterminator="\n")
        if is_new:
            writer.writeheader()
        writer.writerow(row)


def data_files(folder: Path) -> list[Path]:
    """All regular files under folder (recursive), sorted, without OS junk."""
    return sorted(
        p
        for p in folder.rglob("*")
        if p.is_file() and not p.is_symlink() and p.name not in OS_JUNK
    )


def destination_rel(slug: str, ingest_date: str, rel: Path) -> Path:
    """Path of a landed file relative to landing/."""
    return (
        Path(f"source={SOURCE}") / f"dataset={slug}" / f"ingest_date={ingest_date}" / rel
    )


def copy_verified(src: Path, dest: Path, expected_sha: str) -> None:
    """Copy src to dest via a temp name, re-hash the copy, then set it read-only."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    partial = dest.with_name(dest.name + ".partial")
    shutil.copy2(src, partial)
    copied_sha = sha256_of(partial)
    if copied_sha != expected_sha:
        partial.unlink()
        raise LandingError(
            f"copy of {src} is corrupt (sha256 {copied_sha}, expected {expected_sha}); "
            "nothing was landed for this file"
        )
    if dest.exists():  # appeared while we were copying
        partial.unlink()
        raise LandingError(f"{dest} appeared during the copy; refusing to overwrite")
    partial.rename(dest)
    os.chmod(dest, READ_ONLY)


# ---------------------------------------------------------------- landing


def land_file(
    src: Path,
    slug: str,
    rel: Path,
    landing: Path,
    ingest_date: str,
    known: dict[str, str],
    summary: Summary,
    dry_run: bool,
    note: str,
) -> None:
    """Steps 2-7 of the spec for a single inbox file."""
    sha = sha256_of(src)
    size = src.stat().st_size

    if sha in known:
        print(f"  DUPLICATE  {slug}/{rel.as_posix()}  (already landed as {known[sha]})")
        summary.duplicates += 1
        return

    dest_rel = destination_rel(slug, ingest_date, rel)
    dest = landing / dest_rel
    if dest.exists():
        same = sha256_of(dest) == sha
        detail = (
            "with the same content but no manifest row; run --verify"
            if same
            else "with a different hash"
        )
        raise LandingError(f"{dest} already exists {detail}; refusing to overwrite")

    if dry_run:
        print(f"  WOULD LAND {slug}/{rel.as_posix()}  ({size:,} bytes)")
        print(f"             -> {LANDING_DIR}/{dest_rel.as_posix()}")
        summary.landed += 1
        return

    copy_verified(src, dest, sha)
    append_manifest_row(
        landing / MANIFEST_NAME,
        {
            "source": SOURCE,
            "dataset": slug,
            "ingest_date": ingest_date,
            "relative_path": dest_rel.as_posix(),
            "file_name": dest.name,
            "size_bytes": str(size),
            "sha256": sha,
            "source_url": SOURCE_URL_PREFIX + slug,
            "landed_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "notes": note,
        },
    )
    known[sha] = dest_rel.as_posix()
    src.unlink()  # only after the copy is verified and recorded
    print(f"  LANDED     {slug}/{rel.as_posix()}  ({size:,} bytes)")
    print(f"             -> {LANDING_DIR}/{dest_rel.as_posix()}")
    summary.landed += 1


def land(
    root: Path = REPO_ROOT,
    dry_run: bool = False,
    note: str = "",
    today: date | None = None,
) -> Summary:
    """Land every file under root/_inbox/<dataset-slug>/."""
    inbox = root / INBOX_DIR
    landing = root / LANDING_DIR
    summary = Summary()
    ingest_date = (today or date.today()).isoformat()

    if not inbox.is_dir():
        print(f"No inbox folder at {inbox}; nothing to do.")
        return summary

    known = {row["sha256"]: row["relative_path"] for row in read_manifest(landing / MANIFEST_NAME)}
    print(f"{'Dry run' if dry_run else 'Landing'} from {inbox} (ingest_date={ingest_date})")

    try:
        for entry in sorted(inbox.iterdir()):
            if entry.name in OS_JUNK:
                continue
            if not entry.is_dir():
                print(f"  SKIPPED    {entry.name}  (not inside a dataset-slug folder)")
                summary.skipped += 1
                continue
            files = data_files(entry)
            if not is_valid_slug(entry.name):
                print(
                    f"  SKIPPED    {entry.name}/  ({len(files)} file(s); invalid slug: "
                    "use lowercase letters, digits and hyphens)"
                )
                summary.skipped += len(files)
                continue
            for src in files:
                land_file(
                    src, entry.name, src.relative_to(entry), landing,
                    ingest_date, known, summary, dry_run, note,
                )
    except (LandingError, OSError) as exc:
        print(f"  ERROR      {exc}")
        print("Stopped; remaining inbox files were not processed.")
        summary.errors += 1

    verb = "would land" if dry_run else "landed"
    print(
        f"Summary: {verb} {summary.landed} / duplicates {summary.duplicates} / "
        f"skipped {summary.skipped} / errors {summary.errors}"
    )
    return summary


# ---------------------------------------------------------------- verify


def verify(root: Path = REPO_ROOT) -> VerifyReport:
    """Re-hash everything in landing/ and compare to the manifest. Changes nothing."""
    landing = root / LANDING_DIR
    manifest = landing / MANIFEST_NAME
    report = VerifyReport()
    expected = {row["relative_path"]: row["sha256"] for row in read_manifest(manifest)}

    on_disk: set[str] = set()
    if landing.is_dir():
        for path in data_files(landing):
            if path == manifest:
                continue
            rel = path.relative_to(landing).as_posix()
            on_disk.add(rel)
            report.checked += 1
            if rel not in expected:
                report.not_in_manifest.append(rel)
            elif sha256_of(path) != expected[rel]:
                report.hash_mismatches.append(rel)
    report.missing_files = sorted(set(expected) - on_disk)

    print(f"Verified {report.checked} file(s) in {landing} against {len(expected)} manifest row(s)")
    for label, items in (
        ("NOT IN MANIFEST", report.not_in_manifest),
        ("MISSING FILE   ", report.missing_files),
        ("HASH MISMATCH  ", report.hash_mismatches),
    ):
        for item in items:
            print(f"  {label}  {item}")
    print(
        f"Summary: not in manifest {len(report.not_in_manifest)} / "
        f"missing files {len(report.missing_files)} / "
        f"hash mismatches {len(report.hash_mismatches)}"
        + ("  -- OK" if report.ok else "  -- PROBLEMS FOUND")
    )
    return report


# ---------------------------------------------------------------- cli


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Land files from _inbox/ into landing/.")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true", help="show the plan, change nothing")
    mode.add_argument("--verify", action="store_true", help="re-hash landing and compare to manifest")
    parser.add_argument("--note", default="", help="text for the manifest 'notes' column")
    parser.add_argument("--root", type=Path, default=REPO_ROOT, help=argparse.SUPPRESS)
    args = parser.parse_args(argv)

    if args.verify:
        return 0 if verify(args.root).ok else 1
    return 1 if land(args.root, dry_run=args.dry_run, note=args.note).errors else 0


if __name__ == "__main__":
    sys.exit(main())
