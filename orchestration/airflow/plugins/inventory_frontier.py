"""After the finance publish, record which inventory run is live (ADR-012).

The daily Spark run writes ``<consumer root>/inventory_frontier/run=<id>.json``
with its cutoff and the Kafka offset each partition is proven through. Once
the WAP publish has committed ``control.inventory_publication``, this copies
that run's file to ``published.json``, where the next Spark run starts. A run
whose audit failed is never promoted, so it is never a starting point.

The names match ``spark/identity_resolution/kafka_frontier.py``. Kept free of
Airflow imports so the rule is unit-testable offline.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any, Callable
from urllib.parse import urlparse

FRONTIER_DIR = "inventory_frontier"
PUBLISHED_FRONTIER = "published.json"
PUBLICATION_SQL = "SELECT inventory_run_id, closed_hour_exclusive FROM control.inventory_publication"

Reader = Callable[[str], "bytes | None"]
Writer = Callable[[str, bytes], None]


def published_inventory_run(rows: list[tuple[Any, ...]]) -> str | None:
    """The run id in live ``control.inventory_publication``; None before the first publish."""
    if not rows:
        return None
    if len(rows) != 1:
        raise ValueError(f"control.inventory_publication must have one row, found {len(rows)}")
    run_id = rows[0][0]
    return None if run_id is None else str(run_id)


def reconcile_frontier(rows: list[tuple[Any, ...]], read: Reader, write: Writer) -> str:
    """Reconcile only to live Gold, including a commit whose pointer promotion was interrupted."""
    run_id = published_inventory_run(rows)
    pointer = f"{FRONTIER_DIR}/{PUBLISHED_FRONTIER}"
    published = read(pointer)
    if run_id is None:
        if published is not None:
            raise ValueError("Inventory frontier exists without matching live control; restore live inventory state")
        return "no published inventory run"
    candidate = f"{FRONTIER_DIR}/run={run_id}.json"
    body = read(candidate)
    if body is None and published is not None and json.loads(published).get("inventory_run_id") == run_id:
        body = published
    if body is None:
        raise FileNotFoundError(f"Published inventory run {run_id} has no frontier file {candidate}")
    document = json.loads(body)
    if document.get("inventory_run_id") != run_id:
        raise ValueError(f"{candidate} does not describe run {run_id}")
    if len(rows[0]) == 2 and (
        "closed_hour_exclusive" not in document or document["closed_hour_exclusive"] != rows[0][1]
    ):
        raise ValueError(f"{candidate} does not match the live inventory cutoff")
    if run_id and not isinstance(document.get("end_offsets"), dict):
        raise ValueError(f"{candidate} does not contain partition end offsets")
    if published != body:
        write(pointer, body)
    return f"published inventory frontier is run {run_id}"


def local_store(root: Path) -> tuple[Reader, Writer]:
    """Files under the local consumer export root. Writes replace the file in one rename."""
    def read(key: str) -> bytes | None:
        path = root / key
        return path.read_bytes() if path.exists() else None

    def write(key: str, body: bytes) -> None:
        path = root / key
        staging = path.with_name(path.name + ".tmp")
        staging.write_bytes(body)
        os.replace(staging, path)

    return read, write


def s3_store(root_uri: str, client: Any) -> tuple[Reader, Writer]:
    """Objects under an ``s3://`` (or ``s3a://``) consumer export root."""
    parsed = urlparse(root_uri)
    if parsed.scheme not in {"s3", "s3a"} or not parsed.netloc:
        raise ValueError(f"Not an S3 export root: {root_uri}")
    bucket = parsed.netloc
    prefix = parsed.path.strip("/")

    def key_for(key: str) -> str:
        return f"{prefix}/{key}" if prefix else key

    def read(key: str) -> bytes | None:
        try:
            return client.get_object(Bucket=bucket, Key=key_for(key))["Body"].read()
        except client.exceptions.NoSuchKey:
            return None

    def write(key: str, body: bytes) -> None:
        client.put_object(Bucket=bucket, Key=key_for(key), Body=body, ContentType="application/json")

    return read, write


def reconcile_from_live(conn: Any, dialect: str, read: Reader, write: Writer) -> str:
    if __package__:
        from .wap_publish import _query, _table_exists
    else:
        from wap_publish import _query, _table_exists

    rows = (
        _query(conn, PUBLICATION_SQL, (), dialect)
        if conn is not None and _table_exists(conn, "control", "inventory_publication", dialect)
        else []
    )
    return reconcile_frontier(rows, read, write)


def promote_published_frontier_task(**_: Any) -> str:
    """Repair before Spark and promote after WAP using the live Redshift control row."""
    import boto3
    from airflow.models import Variable

    from wap_publish import _connect_redshift

    root = Variable.get("silver_iceberg_warehouse").rstrip("/") + "/consumer_current"
    read, write = s3_store(root, boto3.client("s3"))
    conn = _connect_redshift()
    try:
        return reconcile_from_live(conn, "redshift", read, write)
    finally:
        conn.close()
