"""Snapshot-safe plain-Parquet exports for readers outside the Iceberg catalog.

Spectrum cannot read Iceberg metadata, and globbing a table's ``data/`` dir
returns files from superseded or uncommitted snapshots. Each export therefore
writes a fresh run directory, then replaces one manifest object listing exactly
that run's files::

    <root>/<name>/run=<utc timestamp>/part-*.parquet
    <root>/<name>/manifest            (Redshift Spectrum manifest JSON)

Spectrum external tables use ``LOCATION '<root>/<name>/manifest'``. A single
object write is atomic for one table. Old run directories are retained until
coordinated maintenance proves no reader or retained execution needs them.
"""
from __future__ import annotations

import json
import os
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import url2pathname
from uuid import uuid4

from pyspark.sql import DataFrame, SparkSession

MANIFEST = "manifest"


def new_run_id() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ") + "-" + uuid4().hex


def _hadoop_path(spark: SparkSession, uri: str):
    return spark._jvm.org.apache.hadoop.fs.Path(uri)


def _spectrum_url(uri: str) -> str:
    return "s3://" + uri[len("s3a://"):] if uri.startswith("s3a://") else uri


def publish(frame: DataFrame, root: str, name: str, run_id: str, *, activate: bool = True) -> str:
    """Write ``frame`` as a new run of export ``name``; returns the run dir.

    Every row carries ``export_run_id`` (appended last, so positional Spectrum
    columns keep their order). Exports from one Spark job share a run id, so a
    reader can prove it combined one consistent run.
    """
    from pyspark.sql import functions as F

    spark = frame.sparkSession
    base_uri = f"{root.rstrip('/')}/{name}"
    run_uri = f"{base_uri}/run={run_id}"
    frame.withColumn("export_run_id", F.lit(run_id)).write.mode("errorifexists").parquet(run_uri)

    if activate:
        activate_export(spark, root, name, export_entries(spark, run_uri))
    return run_uri


def export_entries(spark: SparkSession, run_uri: str) -> list[dict]:
    path = _hadoop_path(spark, run_uri)
    fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
    return [
        {
            "url": _spectrum_url(status.getPath().toString()),
            "mandatory": True,
            "meta": {"content_length": int(status.getLen())},
        }
        for status in sorted(fs.listStatus(path), key=lambda item: item.getPath().getName())
        if status.getPath().getName().endswith(".parquet")
    ]


def activate_export(spark: SparkSession, root: str, name: str, files: list[dict]) -> None:
    _write_current(spark, f"{root.rstrip('/')}/{name}/{MANIFEST}", {"entries": files})


def publish_release(
    spark: SparkSession, root: str, stream: str, run_id: str, outputs: list[dict], *, lineage: dict | None = None
) -> None:
    """Single pointer for readers that can consume a complete stream release."""
    uri = f"{root.rstrip('/')}/releases/{stream}.json"
    _write_current(spark, uri, {
        "execution_id": run_id, "exports": {item["name"]: item["files"] for item in outputs},
        "published_at": datetime.now(timezone.utc).isoformat(),
        "validation_status": "passed",
        **({"lineage": lineage} if lineage is not None else {}),
    })


def read_release(spark: SparkSession, root: str, stream: str) -> dict | None:
    uri = f"{root.rstrip('/')}/releases/{stream}.json"
    local = _local_manifest_path(uri)
    if local is not None:
        try:
            return json.loads(local.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return None
    path = _hadoop_path(spark, uri)
    if not path.getFileSystem(spark._jsc.hadoopConfiguration()).exists(path):
        return None
    return json.loads("\n".join(spark.sparkContext.textFile(uri).collect()))


def _local_manifest_path(uri: str) -> Path | None:
    parsed = urlsplit(uri)
    if parsed.scheme == "file" and parsed.netloc in {"", "localhost"}:
        return Path(url2pathname(parsed.path))
    if not parsed.scheme or (os.name == "nt" and len(parsed.scheme) == 1):
        return Path(uri)
    return None


def _write_current(spark: SparkSession, uri: str, document: dict) -> None:
    data = json.dumps(document).encode("utf-8")
    path = _local_manifest_path(uri)
    if path is not None:
        # Local readers must not observe a truncated pointer during replacement.
        path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as staged:
            temp = Path(staged.name)
            try:
                staged.write(data)
            except BaseException:
                staged.close()
                temp.unlink(missing_ok=True)
                raise
        try:
            os.replace(temp, path)
        finally:
            temp.unlink(missing_ok=True)
        return
    path = _hadoop_path(spark, uri)
    out = path.getFileSystem(spark._jsc.hadoopConfiguration()).create(path, True)
    try:
        out.write(bytearray(data))
    finally:
        out.close()


def current_files(spark: SparkSession, root: str, name: str) -> list[str]:
    """Files the manifest currently points at (for readers and tests)."""
    uri = f"{root.rstrip('/')}/{name}/{MANIFEST}"
    path = _local_manifest_path(uri)
    # Older Hadoop LocalFileSystem writes can leave a checksum sidecar for
    # the previous pointer. Read the atomically replaced local file directly.
    text = path.read_text(encoding="utf-8") if path is not None else "\n".join(
        spark.sparkContext.textFile(uri).collect()
    )
    return [entry["url"] for entry in json.loads(text)["entries"]]


def read_current(spark: SparkSession, root: str, name: str) -> DataFrame:
    return spark.read.parquet(*current_files(spark, root, name))
