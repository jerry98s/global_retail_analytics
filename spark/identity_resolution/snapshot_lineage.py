"""Resolve catalog-backed Iceberg inputs once and read by snapshot, never by head."""
from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any
from uuid import UUID

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


_FQN = re.compile(r"[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*){2}")
_REF = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]*")
_MAX_SNAPSHOT_ID = (1 << 63) - 1
# Only settings that identify a catalog backend; never serialize connection config.
_CATALOG_IDENTITY_OPTIONS = (
    "", ".type", ".catalog-impl", ".warehouse", ".uri", ".glue.id", ".glue.endpoint",
    ".client.region",
)


@dataclass(frozen=True)
class SnapshotDescriptor:
    """Serializable evidence for the catalog pointer and snapshot selected."""

    table_fqn: str
    dataset_identity: str
    catalog_identity: str
    snapshot_id: int | None
    snapshot_committed_at: str | None
    metadata_location: str
    pinned_at: str


class SnapshotSelectionError(RuntimeError):
    """A catalog table or requested snapshot could not be verified."""


def _validate_table(table_fqn: str) -> str:
    if not isinstance(table_fqn, str) or not _FQN.fullmatch(table_fqn):
        raise ValueError("Iceberg table must be a catalog.namespace.table of simple identifiers")
    return table_fqn.split(".", 1)[0]


def _validate_snapshot_id(snapshot_id: int | None) -> None:
    if snapshot_id is not None and (
        type(snapshot_id) is not int or not 0 <= snapshot_id <= _MAX_SNAPSHOT_ID
    ):
        raise ValueError("Iceberg snapshot ID must be a nonnegative signed 64-bit integer")


def _catalog_identity(spark: SparkSession, alias: str) -> str:
    prefix = f"spark.sql.catalog.{alias}"
    options = [spark.conf.get(prefix + option, None) for option in _CATALOG_IDENTITY_OPTIONS]
    return f"{alias}:{hashlib.sha256(json.dumps(options).encode()).hexdigest()}"


def _load_metadata(spark: SparkSession, table_fqn: str, alias: str) -> tuple[Any, Any]:
    try:
        util = spark._jvm.org.apache.iceberg.spark.Spark3Util
        resolved = util.catalogAndIdentifier(spark._jsparkSession, table_fqn)
        if resolved.catalog().name() != alias:
            raise SnapshotSelectionError(f"Iceberg catalog {alias!r} is not registered")
        # Refresh the loaded Iceberg table before taking one immutable metadata view.
        table = util.loadIcebergTable(spark._jsparkSession, table_fqn)
        table.refresh()
        metadata = table.operations().current()
    except SnapshotSelectionError:
        raise
    except Exception as exc:
        raise SnapshotSelectionError(f"Could not load Iceberg table {table_fqn}; see the catalog error") from exc
    if metadata is None or not metadata.metadataFileLocation():
        raise SnapshotSelectionError(f"Iceberg table {table_fqn} has no committed metadata")
    return table, metadata


def _dataset_identity(metadata: Any, table_fqn: str) -> str:
    try:
        return str(UUID(metadata.uuid()))
    except (ValueError, AttributeError, TypeError) as exc:
        raise SnapshotSelectionError(f"Iceberg table {table_fqn} has no valid table UUID") from exc


def _find_snapshot(metadata: Any, snapshot_id: int, table_fqn: str) -> Any:
    snapshot = metadata.snapshot(snapshot_id)
    if snapshot is None:
        raise SnapshotSelectionError(
            f"Iceberg snapshot {snapshot_id} is missing, expired, or does not belong to {table_fqn}"
        )
    return snapshot


def _iso_utc(value: datetime) -> str:
    return value.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _snapshot_committed_at(snapshot: Any) -> str:
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    return _iso_utc(epoch + timedelta(milliseconds=snapshot.timestampMillis()))


def resolve_snapshot(
    spark: SparkSession,
    table_fqn: str,
    requested_snapshot_id: int | None = None,
    requested_snapshot_ref: str | None = None,
) -> SnapshotDescriptor:
    """Pin the table's current snapshot, a retained snapshot ID, or a branch/tag."""
    alias = _validate_table(table_fqn)
    if requested_snapshot_id is not None and requested_snapshot_ref is not None:
        raise ValueError("Specify either an Iceberg snapshot ID or a ref, not both")
    _validate_snapshot_id(requested_snapshot_id)
    if requested_snapshot_ref is not None and (
        not isinstance(requested_snapshot_ref, str) or not _REF.fullmatch(requested_snapshot_ref)
    ):
        raise ValueError("Iceberg snapshot ref must be a simple branch or tag name")

    catalog_identity = _catalog_identity(spark, alias)
    _, metadata = _load_metadata(spark, table_fqn, alias)
    dataset_identity = _dataset_identity(metadata, table_fqn)
    if requested_snapshot_ref is not None:
        ref = metadata.ref(requested_snapshot_ref)
        if ref is None:
            raise SnapshotSelectionError(
                f"Iceberg snapshot ref {requested_snapshot_ref!r} is missing or expired on {table_fqn}"
            )
        snapshot = _find_snapshot(metadata, ref.snapshotId(), table_fqn)
    elif requested_snapshot_id is not None:
        snapshot = _find_snapshot(metadata, requested_snapshot_id, table_fqn)
    else:
        snapshot = metadata.currentSnapshot()
        if snapshot is None and not metadata.snapshots().isEmpty():
            raise SnapshotSelectionError(f"Iceberg table {table_fqn} has snapshots but no current snapshot")

    return SnapshotDescriptor(
        table_fqn=table_fqn,
        dataset_identity=dataset_identity,
        catalog_identity=catalog_identity,
        snapshot_id=snapshot.snapshotId() if snapshot is not None else None,
        snapshot_committed_at=_snapshot_committed_at(snapshot) if snapshot is not None else None,
        metadata_location=metadata.metadataFileLocation(),
        pinned_at=_iso_utc(datetime.now(timezone.utc)),
    )


def _require_same_dataset(metadata: Any, descriptor: SnapshotDescriptor) -> None:
    actual_uuid = _dataset_identity(metadata, descriptor.table_fqn)
    if actual_uuid != descriptor.dataset_identity:
        raise SnapshotSelectionError(
            f"Iceberg table UUID changed for {descriptor.table_fqn}: "
            f"expected {descriptor.dataset_identity}, found {actual_uuid}"
        )


def _bound_table(spark: SparkSession, descriptor: SnapshotDescriptor) -> Any:
    table_fqn = descriptor.table_fqn
    alias = _validate_table(table_fqn)
    _validate_snapshot_id(descriptor.snapshot_id)
    if _catalog_identity(spark, alias) != descriptor.catalog_identity:
        raise SnapshotSelectionError(f"Iceberg catalog identity changed for {table_fqn}")
    table, metadata = _load_metadata(spark, table_fqn, alias)
    _require_same_dataset(metadata, descriptor)

    snapshot_id = descriptor.snapshot_id
    if snapshot_id is not None:
        # A retained ID survives both appends and removal of old metadata JSON.
        # Verify it against today's catalog pointer before constructing the read.
        snapshot = _find_snapshot(metadata, snapshot_id, table_fqn)
        if _snapshot_committed_at(snapshot) != descriptor.snapshot_committed_at:
            raise SnapshotSelectionError(f"Iceberg snapshot {snapshot_id} changed on {table_fqn}")
    location = metadata.metadataFileLocation() if snapshot_id is not None else descriptor.metadata_location

    # Keep the catalog's own FileIO (e.g. S3FileIO for Glue) and avoid a second
    # name lookup by Spark. An empty pin also needs its original metadata/schema.
    iceberg = spark._jvm.org.apache.iceberg
    try:
        operations = iceberg.StaticTableOperations(location, table.io(), table.locationProvider())
        bound_metadata = operations.current()
    except Exception as exc:
        raise SnapshotSelectionError(f"Could not read pinned Iceberg metadata for {table_fqn}: {location}") from exc
    _require_same_dataset(bound_metadata, descriptor)
    if snapshot_id is None:
        if not bound_metadata.snapshots().isEmpty():
            raise SnapshotSelectionError(f"Pinned Iceberg metadata for {table_fqn} is not empty")
    else:
        _find_snapshot(bound_metadata, snapshot_id, table_fqn)
    return iceberg.BaseTable(operations, table_fqn)


def _read_bound(spark: SparkSession, table: Any, snapshot_id: int | None) -> DataFrame:
    from pyspark.sql import DataFrame

    jvm = spark._jvm
    spark_table = jvm.org.apache.iceberg.spark.source.SparkTable(table, False)
    if snapshot_id is not None:
        spark_table = spark_table.copyWithSnapshotId(snapshot_id)
    # Spark 3.4's V2 relation accepts the exact Iceberg Table object already
    # checked above, so lazily executing the DataFrame cannot load a new head.
    sql = jvm.org.apache.spark.sql
    empty = jvm.scala.Option.empty()
    relation = sql.execution.datasources.v2.DataSourceV2Relation.create(
        spark_table, empty, empty, sql.util.CaseInsensitiveStringMap.empty(),
    )
    return DataFrame(sql.Dataset.ofRows(spark._jsparkSession, relation), spark)


def read_snapshot(spark: SparkSession, descriptor: SnapshotDescriptor) -> DataFrame:
    """Read the selected Iceberg snapshot (or the pinned empty table schema)."""
    table = _bound_table(spark, descriptor)
    frame = _read_bound(spark, table, descriptor.snapshot_id)
    return frame.limit(0) if descriptor.snapshot_id is None else frame


def snapshot_bytes(spark: SparkSession, descriptor: SnapshotDescriptor) -> int:
    """Sum live data and delete file sizes for the selected snapshot."""
    table = _bound_table(spark, descriptor)
    if descriptor.snapshot_id is None:
        return 0
    iceberg = spark._jvm.org.apache.iceberg
    files = iceberg.MetadataTableUtils.createMetadataTableInstance(table, iceberg.MetadataTableType.FILES)
    row = _read_bound(spark, files, descriptor.snapshot_id).selectExpr(
        "coalesce(sum(file_size_in_bytes), 0) as bytes",
    ).first()
    return int(row.bytes)
