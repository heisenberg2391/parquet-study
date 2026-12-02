"""Scan local Parquet files with the C++ reader and export a batch inventory."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import csv
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import NamedTemporaryFile

from geo_metadata import InvalidGeo, UnsupportedGeo, parse_geo

FILE_SUFFIXES = {".parquet", ".geoparquet"}
STATUSES = ("geoparquet", "plain_parquet", "invalid_geo", "unsupported_geo", "read_error")
ERROR_STATUSES = {"invalid_geo", "unsupported_geo", "read_error"}
CSV_FIELDS = (
    "path", "status", "file_bytes", "rows", "row_groups", "geo_version",
    "primary_column", "primary_encoding", "primary_geometry_types",
    "primary_crs_mode", "primary_crs", "primary_bbox", "error",
)


def _raise_walk_error(error):
    raise error


def discover_files(source):
    if source.is_file():
        return [source] if source.suffix.lower() in FILE_SUFFIXES else []
    if not source.is_dir():
        raise FileNotFoundError(f"Input does not exist or is not a regular file: {source}")

    files = []
    for directory, _, names in os.walk(source, onerror=_raise_walk_error):
        for name in names:
            path = Path(directory) / name
            if path.suffix.lower() in FILE_SUFFIXES and path.is_file():
                files.append(path)
    return sorted(files)


def read_worker(reader, path):
    result = subprocess.run(
        [str(reader), str(path)], capture_output=True, check=False, timeout=15
    )
    if result.returncode:
        detail = result.stderr.decode("utf-8", errors="replace").strip()
        raise ValueError(detail or f"C++ reader exited with code {result.returncode}")
    return json.loads(result.stdout)


def inspect_file(reader, path, root):
    record = {"path": path.relative_to(root).as_posix()}
    try:
        raw = read_worker(reader, path)
        parquet = {
            "file_bytes": raw["file_bytes"],
            "version": raw["parquet_version"],
            "rows": raw["rows"],
            "row_groups": raw["row_groups"],
            "columns": [bytes.fromhex(name).decode("utf-8") for name in raw["columns_hex"]],
            "created_by": (
                bytes.fromhex(raw["writer_hex"]).decode("utf-8")
                if raw["writer_hex"] is not None else None
            ),
        }
        geo_present = raw["geo_present"]
        geo_hex = raw["geo_hex"]
        geo_bytes = bytes.fromhex(geo_hex) if geo_hex is not None else None
    except subprocess.TimeoutExpired:
        return dict(record, status="read_error", error="C++ reader exceeded 15 seconds")
    except (OSError, ValueError, KeyError, TypeError) as exc:
        return dict(record, status="read_error", error=str(exc))

    record["parquet"] = parquet
    if not geo_present:
        return dict(record, status="plain_parquet")
    try:
        geo = parse_geo(geo_bytes, parquet["columns"])
    except InvalidGeo as exc:
        return dict(record, status="invalid_geo", error=str(exc))
    except UnsupportedGeo as exc:
        return dict(record, status="unsupported_geo", error=str(exc))
    return dict(record, status="geoparquet", geo=geo)


def csv_row(record):
    row = {key: record.get(key) for key in ("path", "status", "error")}
    parquet = record.get("parquet", {})
    row.update({key: parquet.get(key) for key in ("file_bytes", "rows", "row_groups")})
    if "geo" in record:
        geo = record["geo"]
        primary = geo["columns"][geo["primary_column"]]
        crs = primary["crs"]
        if isinstance(crs, dict):
            crs = json.dumps(crs, separators=(",", ":"))
        row.update(
            geo_version=geo["version"],
            primary_column=geo["primary_column"],
            primary_encoding=primary["encoding"],
            primary_geometry_types=";".join(primary["geometry_types"]),
            primary_crs_mode=primary["crs_mode"],
            primary_crs=crs,
            primary_bbox=json.dumps(primary["bbox"]) if primary["bbox"] is not None else None,
        )
    return row


def write_reports(output, summary, records):
    output.mkdir(parents=True, exist_ok=True)
    staged = {}
    try:
        for name in ("inventory.json", "inventory.csv"):
            with NamedTemporaryFile(
                mode="w", encoding="utf-8", errors="backslashreplace", newline="",
                dir=output, prefix=f".{name}.", delete=False,
            ) as handle:
                staged[name] = Path(handle.name)
                if name.endswith(".json"):
                    json.dump({"summary": summary, "files": records}, handle, indent=2)
                    handle.write("\n")
                else:
                    writer = csv.DictWriter(handle, fieldnames=CSV_FIELDS)
                    writer.writeheader()
                    writer.writerows(csv_row(record) for record in records)
        for name, temporary in staged.items():
            temporary.replace(output / name)
    finally:
        for temporary in staged.values():
            temporary.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path, help="A local Parquet file or directory")
    parser.add_argument("--reader", required=True, type=Path, help="Built parquet_footer executable")
    parser.add_argument("--out-dir", required=True, type=Path, help="Destination for both reports")
    parser.add_argument("--workers", type=int, default=4, help="Maximum concurrent readers (default: 4)")
    parser.add_argument("--strict", action="store_true", help="Exit 1 if any file has a problem")
    args = parser.parse_args()
    if args.workers < 1:
        parser.error("--workers must be at least 1")

    reader = args.reader.absolute()
    if not reader.is_file() or not os.access(reader, os.X_OK):
        parser.error(f"C++ reader is missing or is not executable: {reader}")
    source = args.source.absolute()
    try:
        files = discover_files(source)
        if not files:
            parser.error("No .parquet or .geoparquet files found")
        root = source if source.is_dir() else source.parent
        with ThreadPoolExecutor(max_workers=min(args.workers, len(files))) as pool:
            records = list(pool.map(lambda path: inspect_file(reader, path, root), files))
        counts = Counter(record["status"] for record in records)
        summary = {"files": len(files), **{status: counts[status] for status in STATUSES}}
        write_reports(args.out_dir, summary, records)
    except OSError as exc:
        parser.exit(2, f"Inventory: {exc}\n")

    statuses = ", ".join(f"{status}={counts[status]}" for status in STATUSES)
    print(f"Scanned {len(files)} file(s). {statuses}.")
    print(f"Reports: {args.out_dir / 'inventory.json'} and {args.out_dir / 'inventory.csv'}")
    return int(args.strict and any(counts[status] for status in ERROR_STATUSES))


if __name__ == "__main__":
    sys.exit(main())
