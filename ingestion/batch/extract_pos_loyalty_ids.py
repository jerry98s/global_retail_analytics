"""Commit one distinct loyalty-id file per POS date.

Files for a run land under ``run=<id>/`` first. The ``manifest`` is replaced
only after every requested date has been written, and it keeps previously
committed dates that this run did not touch. A failure deletes the new run
and leaves the previous manifest in place, so a reader never sees a mix of
old and new dates.

Layouts::

  <pos-dir>/data/dt=<YYYY-MM-DD>/*.parquet
  <output-dir>/run=<id>/dt=<YYYY-MM-DD>/part-00000.parquet
  <output-dir>/manifest

Blank and whitespace-only loyalty ids are dropped. A requested date with no
POS Parquet file fails. An empty POS file is a committed day with no loyalty
ids.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import re
import shutil
import uuid
from contextlib import closing
from datetime import date, datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from spark.identity_resolution.pos_loyalty import (
    MANIFEST_VERSION,
    delivery_digest,
    delivery_sources,
    file_digest,
    merge_manifest,
    parse_manifest,
    parse_s3_uri,
    s3_object_version,
    source_dates,
    source_digest,
    validate_delivery,
    verify_committed_files,
)

_ISO_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
MANIFEST_NAME = "manifest"


def new_run_id() -> str:
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    return f"{stamp}-{uuid.uuid4().hex[:8]}"


def parse_dates(text: str) -> list[str]:
    """Comma-separated YYYY-MM-DD dates, in order, with duplicates removed."""
    seen: list[str] = []
    for raw in text.split(","):
        day = raw.strip()
        if not day:
            continue
        if not _ISO_DATE.match(day):
            raise ValueError(f"date must be YYYY-MM-DD, got {day!r}")
        try:
            date.fromisoformat(day)
        except ValueError as exc:
            raise ValueError(f"date is not a real date: {day!r}") from exc
        if day not in seen:
            seen.append(day)
    if not seen:
        raise ValueError("at least one YYYY-MM-DD date is required")
    return seen


def distinct_loyalty_table(table: pa.Table) -> pa.Table:
    """Trimmed, non-blank ``loyalty_id`` values, sorted, one column."""
    if "loyalty_id" not in table.column_names:
        raise ValueError("POS partition has no loyalty_id column")
    found: set[str] = set()
    for value in table.column("loyalty_id").to_pylist():
        if value is None:
            continue
        text = str(value).strip()
        if text:
            found.add(text)
    return pa.table({"loyalty_id": pa.array(sorted(found), type=pa.string())})


def _read_local_partition(part_dir: Path, versions: dict[str, str] | None = None) -> pa.Table:
    files = sorted(path for path in part_dir.glob("*.parquet") if path.is_file())
    if not files:
        raise FileNotFoundError(f"POS partition missing: {part_dir}")
    tables = []
    for path in files:
        if versions is None:
            table = pq.read_table(path, columns=["loyalty_id"])
        else:
            body = path.read_bytes()
            relative = path.relative_to(part_dir.parent.parent).as_posix()
            if hashlib.sha256(body).hexdigest() != versions.get(relative):
                raise ValueError(f"POS source changed while extracting loyalty IDs: {path}")
            table = pq.read_table(io.BytesIO(body), columns=["loyalty_id"])
        tables.append(table)
    return pa.concat_tables(tables)


def _read_local_manifest(root: Path) -> dict | None:
    path = root / MANIFEST_NAME
    if not path.is_file():
        return None
    return parse_manifest(json.loads(path.read_text(encoding="utf-8")))


def _commit_local_manifest(root: Path, run_dir: Path, payload: dict) -> None:
    temporary = run_dir / "manifest.tmp"
    temporary.write_text(json.dumps(payload), encoding="utf-8")
    os.replace(temporary, root / MANIFEST_NAME)


def _publication_dates(
    dates: list[str], previous: dict | None, sources: dict[str, dict[str, str]],
) -> list[str]:
    """Bootstrap older sales once, then publish changes only for requested dates."""
    sales = source_dates(sources["sales"])
    for kind, delivered in (("sales", sales), ("returns", source_dates(sources["returns"]))):
        missing = sorted(set(dates) - delivered)
        if missing:
            raise FileNotFoundError(f"POS {kind} delivery missing for {', '.join(missing)}")
    if previous is None or "sources" not in previous:
        return sorted(sales)
    for kind, current in sources.items():
        recorded = previous["sources"][kind]
        changed = {path for path in recorded.keys() | current.keys() if recorded.get(path) != current.get(path)}
        other_days = source_dates(changed) - set(dates)
        if other_days:
            raise ValueError(f"POS {kind} changed outside this delivery: {', '.join(sorted(other_days))}")
    # A legacy manifest has no verifiable historical files. Rebuild them once
    # from the validated sales snapshot and preserve date-scoped updates after.
    return dates if previous.get("format_version") == MANIFEST_VERSION else sorted(sales)


def _committed_manifest(previous: dict | None, updates: list[dict], run_id: str, sources: dict | None) -> dict:
    payload = merge_manifest(previous, updates, run_id)
    if sources is not None:
        payload.update(
            format_version=MANIFEST_VERSION,
            sources=sources,
            source_batch_id=delivery_digest(sources),
            published_at=datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
        )
    return parse_manifest(payload)


def extract_local(
    pos_dir: str | Path, dates: list[str], output_dir: str | Path, *,
    returns_dir: str | Path | None = None,
    expected_sales_digest: str | None = None,
) -> dict:
    """Extract ``dates`` and commit the manifest. Returns the committed manifest."""
    source = Path(pos_dir)
    root = Path(output_dir)
    root.mkdir(parents=True, exist_ok=True)
    previous = _read_local_manifest(root)
    sources = None
    if returns_dir is not None:
        sources = delivery_sources(str(source), str(returns_dir))
        if expected_sales_digest is not None and source_digest(sources["sales"]) != expected_sales_digest:
            raise ValueError("POS sales changed since returns generation")
        dates = _publication_dates(dates, previous, sources)
        if previous and "sources" not in previous:
            previous = None
    elif previous and "sources" in previous:
        raise ValueError("Pass --returns-dir to update a validated POS delivery")
    run_id = new_run_id()
    run_dir = root / f"run={run_id}"
    created = False
    try:
        run_dir.mkdir()
        created = True
        updates: list[dict] = []
        for txn_date in dates:
            versions = sources["sales"] if sources is not None else None
            table = distinct_loyalty_table(_read_local_partition(source / "data" / f"dt={txn_date}", versions))
            part_dir = run_dir / f"dt={txn_date}"
            part_dir.mkdir()
            path = part_dir / "part-00000.parquet"
            pq.write_table(table, path, compression="snappy")
            updates.append({
                "date": txn_date, "relative_path": path.relative_to(root).as_posix(),
                "row_count": table.num_rows, "sha256": file_digest(path),
            })
        payload = _committed_manifest(previous, updates, run_id, sources)
        if sources is not None:
            verify_committed_files(str(root), payload)
            validate_delivery(payload, delivery_sources(str(source), str(returns_dir)))
            (run_dir / MANIFEST_NAME).write_text(json.dumps(payload), encoding="utf-8")
        _commit_local_manifest(root, run_dir, payload)
    except Exception:
        if created:
            shutil.rmtree(run_dir, ignore_errors=True)
        raise
    return payload


def _s3_parquet_keys(client, bucket: str, prefix: str) -> list[str]:
    keys: list[str] = []
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        keys.extend(
            item["Key"]
            for item in page.get("Contents", [])
            if item["Key"].endswith(".parquet")
        )
    return sorted(keys)


def _read_s3_partition(
    client, bucket: str, prefix: str, txn_date: str, versions: dict[str, str] | None = None,
) -> pa.Table:
    part = f"{prefix}data/dt={txn_date}/"
    keys = _s3_parquet_keys(client, bucket, part)
    if not keys:
        raise FileNotFoundError(f"POS partition missing: s3://{bucket}/{part}")
    tables = []
    for key in keys:
        response = client.get_object(Bucket=bucket, Key=key)
        with closing(response["Body"]) as stream:
            body = stream.read()
        if versions is not None and s3_object_version(response) != versions.get(key[len(prefix):]):
            raise ValueError(f"POS source changed while extracting loyalty IDs: s3://{bucket}/{key}")
        tables.append(pq.read_table(io.BytesIO(body), columns=["loyalty_id"]))
    return pa.concat_tables(tables)


def _missing_object(exc: Exception) -> bool:
    if isinstance(exc, KeyError):
        return True
    response = getattr(exc, "response", None)
    if isinstance(response, dict):
        return response.get("Error", {}).get("Code") in {"NoSuchKey", "404", "NotFound"}
    return False


def _read_s3_manifest(client, bucket: str, key: str) -> dict | None:
    try:
        with closing(client.get_object(Bucket=bucket, Key=key)["Body"]) as stream:
            body = stream.read()
    except Exception as exc:
        if _missing_object(exc):
            return None
        raise
    return parse_manifest(json.loads(body))


def _put_parquet(client, bucket: str, key: str, table: pa.Table) -> str:
    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression="snappy")
    body = buffer.getvalue()
    client.put_object(Bucket=bucket, Key=key, Body=body)
    return hashlib.sha256(body).hexdigest()


def extract_s3(
    pos_s3: str, output_s3: str, dates: list[str], client=None, *, returns_s3: str | None = None,
    expected_sales_digest: str | None = None,
) -> dict:
    """Extract ``dates`` and commit the manifest. Returns the committed manifest.

    New objects are removed if a later date fails, and the previous manifest
    is left untouched.
    """
    if client is None:
        import boto3

        client = boto3.client("s3")
    source_bucket, source_prefix = parse_s3_uri(pos_s3)
    target_bucket, target_prefix = parse_s3_uri(output_s3)
    manifest_key = f"{target_prefix}{MANIFEST_NAME}"
    previous = _read_s3_manifest(client, target_bucket, manifest_key)
    sources = None
    if returns_s3 is not None:
        sources = delivery_sources(pos_s3, returns_s3, client)
        if expected_sales_digest is not None and source_digest(sources["sales"]) != expected_sales_digest:
            raise ValueError("POS sales changed since returns generation")
        dates = _publication_dates(dates, previous, sources)
        if previous and "sources" not in previous:
            previous = None
    elif previous and "sources" in previous:
        raise ValueError("Pass --returns-s3 to update a validated POS delivery")
    run_id = new_run_id()
    uploaded: list[str] = []
    committing = False
    try:
        updates: list[dict] = []
        for txn_date in dates:
            table = distinct_loyalty_table(
                _read_s3_partition(
                    client, source_bucket, source_prefix, txn_date,
                    sources["sales"] if sources is not None else None,
                )
            )
            relative = f"run={run_id}/dt={txn_date}/part-00000.parquet"
            key = f"{target_prefix}{relative}"
            sha = _put_parquet(client, target_bucket, key, table)
            uploaded.append(key)
            updates.append({"date": txn_date, "relative_path": relative, "row_count": table.num_rows, "sha256": sha})
        payload = _committed_manifest(previous, updates, run_id, sources)
        if sources is not None:
            verify_committed_files(output_s3, payload, s3=client)
            validate_delivery(payload, delivery_sources(pos_s3, str(returns_s3), client))
            client.put_object(
                Bucket=target_bucket, Key=f"{target_prefix}run={run_id}/{MANIFEST_NAME}",
                Body=json.dumps(payload).encode("utf-8"),
            )
        # If the final request times out, it may have committed. Retain its immutable files.
        committing = True
        client.put_object(Bucket=target_bucket, Key=manifest_key, Body=json.dumps(payload).encode("utf-8"))
    except Exception:
        if not committing:
            for key in uploaded:
                client.delete_object(Bucket=target_bucket, Key=key)
        raise
    return payload


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Write distinct POS loyalty ids, one Parquet file per date."
    )
    parser.add_argument("--dates", required=True, help="Comma-separated YYYY-MM-DD dates.")
    parser.add_argument("--pos-dir", help="Local POS bronze directory (parent of data/dt=).")
    parser.add_argument("--output-dir", help="Local directory for the loyalty extract.")
    parser.add_argument("--pos-s3", help="S3 prefix of the POS bronze partitions.")
    parser.add_argument("--output-s3", help="S3 prefix for the loyalty extract.")
    parser.add_argument("--returns-dir", help="Local returns root for a validated delivery.")
    parser.add_argument("--returns-s3", help="S3 returns root for a validated delivery.")
    parser.add_argument("--expected-sales-digest", help="S3 sales snapshot used to generate returns.")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    try:
        dates = parse_dates(args.dates)
    except ValueError as exc:
        raise SystemExit(str(exc)) from exc
    if bool(args.pos_dir) == bool(args.pos_s3):
        raise SystemExit("Pass exactly one of --pos-dir or --pos-s3.")
    if args.pos_dir:
        if not args.output_dir:
            raise SystemExit("--pos-dir writes with --output-dir.")
        committed = extract_local(
            args.pos_dir, dates, args.output_dir, returns_dir=args.returns_dir,
            expected_sales_digest=args.expected_sales_digest,
        )
    else:
        if not args.output_s3:
            raise SystemExit("--pos-s3 writes with --output-s3.")
        committed = extract_s3(
            args.pos_s3, args.output_s3, dates, returns_s3=args.returns_s3,
            expected_sales_digest=args.expected_sales_digest,
        )
    print(
        f"committed loyalty extract {committed['run_id']} "
        f"dates={','.join(committed['dates'])}"
    )


if __name__ == "__main__":
    main()
