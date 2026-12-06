"""Committed POS loyalty extracts the identity job reads.

The daily POS step writes one file of distinct loyalty ids per date under a
new run directory, then replaces one manifest only after every requested date
has succeeded. The hourly job reads that manifest and no other files. A POS
date the manifest does not cover blocks identity publication.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
from collections.abc import Iterable
from pathlib import Path
from urllib.parse import unquote, urlparse
from urllib.request import url2pathname

_DT_DIR = re.compile(r"dt=(\d{4}-\d{2}-\d{2})")
_REMOTE = ("s3://", "s3a://", "hdfs://", "wasb://", "abfs://", "gs://")


def pos_roots_beside(loyalty_path: str) -> tuple[str, str]:
    """Resolve the standard sales and returns roots beside the extract."""
    parent, _, _ = loyalty_path.rstrip("/\\").replace("\\", "/").rpartition("/")
    prefix = f"{parent}/" if parent else ""
    return f"{prefix}pos_transactions", f"{prefix}pos_returns"


def parse_s3_uri(uri: str) -> tuple[str, str]:
    parsed = urlparse(uri)
    if parsed.scheme not in {"s3", "s3a"} or not parsed.netloc:
        raise ValueError(f"Expected s3://bucket/prefix URI, got: {uri}")
    prefix = parsed.path.strip("/")
    return parsed.netloc, f"{prefix}/" if prefix else ""


def _digest(path: Path) -> str:
    sha = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            sha.update(block)
    return sha.hexdigest()


def source_files(root: str, s3=None) -> dict[str, str]:
    """Exact Parquet file set and content or object version under data/dt=."""
    local = local_path(root)
    if local is not None:
        return {
            path.relative_to(local).as_posix(): _digest(path)
            for path in sorted(local.glob("data/dt=*/*.parquet")) if path.is_file()
        }
    bucket, prefix = parse_s3_uri(root)
    if s3 is None:
        import boto3

        s3 = boto3.client("s3")
    files = {}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=f"{prefix}data/"):
        for item in page.get("Contents", []):
            key = item["Key"]
            relative = key[len(prefix):]
            if not re.fullmatch(r"data/dt=\d{4}-\d{2}-\d{2}/[^/]+\.parquet", relative):
                continue
            head = s3.head_object(Bucket=bucket, Key=key)
            # Historical objects uploaded before versioning may have a null version.
            files[relative] = str(head.get("VersionId") or "null") + ":" + head["ETag"]
    return files


def delivery_sources(sales_root: str, returns_root: str, s3=None) -> dict[str, dict[str, str]]:
    return {"sales": source_files(sales_root, s3), "returns": source_files(returns_root, s3)}


def source_dates(files: Iterable[str]) -> set[str]:
    return partition_dates_from_names(path.split("/")[1] for path in files)


def source_digest(files: dict[str, str]) -> str:
    return hashlib.sha256(json.dumps(files, sort_keys=True).encode("utf-8")).hexdigest()


def validate_delivery(manifest: dict | None, observed: dict[str, dict[str, str]]) -> str:
    """Return the checked publication id, or fail before releasing derived data."""
    if manifest is None and not any(observed.values()):
        return "empty"
    recorded = manifest.get("sources") if manifest else None
    if recorded is None:
        raise ValueError("No validated POS delivery manifest. Publish the sales and returns first.")
    for kind in ("sales", "returns"):
        current = observed[kind]
        expected = recorded[kind]
        changed = {
            path for path in current.keys() | expected.keys()
            if current.get(path) != expected.get(path)
        }
        if changed:
            days = ", ".join(sorted(source_dates(changed)))
            raise ValueError(f"POS {kind} changed since delivery {manifest['run_id']}: {days}")
    sales_dates = source_dates(observed["sales"])
    require_committed_coverage(sales_dates, manifest)
    if set(manifest["dates"]) - sales_dates:
        raise ValueError("POS delivery has loyalty files for dates without sales files")
    return manifest["run_id"]


def read_s3_delivery(loyalty_root: str, s3) -> dict | None:
    bucket, prefix = parse_s3_uri(loyalty_root)
    try:
        obj = s3.get_object(Bucket=bucket, Key=f"{prefix}manifest")
    except s3.exceptions.NoSuchKey:
        return None
    with obj["Body"] as body:
        return parse_manifest(json.load(body))


def _main() -> None:
    parser = argparse.ArgumentParser(description="Validate the currently published S3 POS delivery.")
    parser.add_argument("--sales", required=True)
    parser.add_argument("--returns")
    parser.add_argument("--loyalty")
    parser.add_argument("--print-sales-digest", action="store_true")
    parser.add_argument("--expected-run")
    args = parser.parse_args()
    if args.print_sales_digest:
        print(source_digest(source_files(args.sales)))
        return
    if not args.returns or not args.loyalty:
        parser.error("--returns and --loyalty are required when validating a delivery")
    import boto3

    s3 = boto3.client("s3")
    manifest = read_s3_delivery(args.loyalty, s3)
    run = validate_delivery(manifest, delivery_sources(args.sales, args.returns, s3))
    if args.expected_run is not None and run != args.expected_run:
        raise ValueError(f"POS delivery changed from {args.expected_run} to {run} during the run")
    print(run)


def partition_dates_from_names(names) -> set[str]:
    """``dt=YYYY-MM-DD`` directory names, ignoring anything else."""
    dates: set[str] = set()
    for name in names:
        leaf = str(name).rstrip("/\\").replace("\\", "/").rsplit("/", 1)[-1]
        match = _DT_DIR.fullmatch(leaf)
        if match:
            dates.add(match.group(1))
    return dates


def dates_without_loyalty(pos_dates, loyalty_dates) -> list[str]:
    """POS dates that have no committed loyalty file, oldest first."""
    return sorted(set(pos_dates) - set(loyalty_dates))


def pos_data_path_beside(loyalty_path: str) -> str:
    """POS ``data`` directory next to a ``pos_loyalty_ids`` root, or ``""``."""
    needle = "pos_loyalty_ids"
    if needle not in loyalty_path:
        return ""
    sibling = loyalty_path.replace(needle, "pos_transactions", 1).rstrip("/\\")
    return sibling + "/data"


def parse_manifest(payload: dict) -> dict:
    """Reject a manifest whose dates, files, or paths are not usable."""
    if not isinstance(payload, dict):
        raise ValueError("loyalty manifest must be an object")
    files = payload.get("files")
    dates = payload.get("dates")
    run_id = payload.get("run_id")
    if not isinstance(files, list) or not isinstance(dates, list) or not run_id:
        raise ValueError("loyalty manifest is missing run_id, dates, or files")
    seen: list[str] = []
    for entry in files:
        if not isinstance(entry, dict):
            raise ValueError("loyalty manifest entry is invalid")
        day = entry.get("date")
        relative = entry.get("relative_path")
        if not isinstance(day, str) or not day or not isinstance(relative, str):
            raise ValueError("loyalty manifest entry is invalid")
        parts = relative.replace("\\", "/").split("/")
        if not relative or any(part in {"", ".", ".."} for part in parts):
            raise ValueError("loyalty manifest path escapes the extract root")
        seen.append(day)
    if set(seen) != set(dates):
        raise ValueError("loyalty manifest dates do not match its files")
    if "sources" in payload:
        sources = payload["sources"]
        if not isinstance(sources, dict) or sources.keys() != {"sales", "returns"}:
            raise ValueError("POS delivery requires sales and returns source versions")
        for files in sources.values():
            if not isinstance(files, dict) or any(
                not re.fullmatch(r"data/dt=\d{4}-\d{2}-\d{2}/[^/]+\.parquet", path)
                or not isinstance(version, str) or not version
                for path, version in files.items()
            ):
                raise ValueError("Invalid POS delivery file or version")
    return payload


def merge_manifest(previous: dict | None, updates: list[tuple[str, str]], run_id: str) -> dict:
    """New files replace their dates. Every other committed date stays."""
    by_date: dict[str, list[str]] = {}
    if previous:
        for entry in previous["files"]:
            by_date.setdefault(entry["date"], []).append(entry["relative_path"])
    replaced = {day for day, _relative in updates}
    for day in replaced:
        by_date.pop(day, None)
    for day, relative in updates:
        by_date.setdefault(day, []).append(relative)
    dates = sorted(by_date)
    files = [
        {"date": day, "relative_path": relative}
        for day in dates
        for relative in by_date[day]
    ]
    return parse_manifest({"run_id": run_id, "dates": dates, "files": files})


def require_committed_coverage(pos_dates, manifest: dict | None) -> None:
    """Fail when a POS date has no file in the committed manifest."""
    covered = set(manifest["dates"]) if manifest is not None else set()
    missing = dates_without_loyalty(pos_dates, covered)
    if missing:
        raise ValueError(
            "POS dates have no committed loyalty extract; identity publication blocked: "
            + ", ".join(missing)
        )


def resolve_files(root: str, manifest: dict) -> list[str]:
    """Absolute paths for the files a manifest commits, in manifest order."""
    base = root.rstrip("/\\")
    paths: list[str] = []
    for entry in manifest["files"]:
        relative = entry["relative_path"].replace("\\", "/")
        if "://" in base:
            paths.append(base + "/" + relative)
        else:
            paths.append(str(Path(base) / relative))
    return paths


def extract_file_versions(root: str, manifest: dict, s3=None) -> dict[str, str]:
    """Identify the exact immutable extract objects without listing current POS."""
    relative_paths = [entry["relative_path"].replace("\\", "/") for entry in manifest["files"]]
    local = local_path(root)
    if local is not None:
        return {relative: _digest(local / relative) for relative in relative_paths}
    if not relative_paths:
        return {}
    bucket, prefix = parse_s3_uri(root)
    if s3 is None:
        import boto3

        s3 = boto3.client("s3")
    versions = {}
    for relative in relative_paths:
        head = s3.head_object(Bucket=bucket, Key=f"{prefix}{relative}")
        versions[relative] = f"{head.get('VersionId') or 'null'}:{head['ETag']}"
    return versions


def local_path(uri: str) -> Path | None:
    """Local filesystem path, or ``None`` when ``uri`` is a remote store."""
    text = uri.strip()
    if text.startswith("file:"):
        return Path(url2pathname(unquote(urlparse(text).path)))
    if text.startswith(_REMOTE) or "://" in text:
        return None
    return Path(text)


def local_partition_dates(uri: str) -> set[str] | None:
    """Date partitions under a local ``data`` directory.

    ``None`` means the URI is remote and the caller must list it another way.
    A missing local directory is an empty set.
    """
    root = local_path(uri)
    if root is None:
        return None
    if not root.is_dir():
        return set()
    return partition_dates_from_names(child.name for child in root.iterdir() if child.is_dir())


def local_parquet_bytes(uri: str) -> int | None:
    """Bytes of local Parquet files under ``uri``. ``None`` when it is remote."""
    root = local_path(uri)
    if root is None:
        return None
    if not root.exists():
        return 0
    if root.is_file():
        return root.stat().st_size if root.name.endswith(".parquet") else 0
    return sum(path.stat().st_size for path in root.rglob("*.parquet") if path.is_file())


if __name__ == "__main__":
    _main()
