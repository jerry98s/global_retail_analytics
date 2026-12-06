"""Snapshot selection and replay checks without PySpark or a catalog."""
from dataclasses import FrozenInstanceError, asdict, replace
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from spark.identity_resolution import snapshot_lineage as lineage

pytestmark = pytest.mark.unit

FQN = "bronze_catalog.bronze.inventory_records"
UUID = "c5520be3-b0cb-40d0-b039-9055f4caee55"
OTHER_UUID = "7c6f7a16-b683-49fe-8316-82cb31633b3d"


def _snapshot(snapshot_id, committed_ms):
    return SimpleNamespace(snapshotId=lambda: snapshot_id, timestampMillis=lambda: committed_ms)


FIRST = _snapshot(7001, 1234)
SECOND = _snapshot(7002, 5678)


def _metadata(version, current, retained, *, refs=None, uuid=UUID):
    return SimpleNamespace(
        uuid=lambda: uuid,
        metadataFileLocation=lambda: f"file:/warehouse/metadata/v{version}.metadata.json",
        currentSnapshot=lambda: current,
        snapshots=lambda: SimpleNamespace(isEmpty=lambda: not retained),
        snapshot=retained.get,
        ref=(refs or {}).get,
    )


@pytest.fixture
def catalog(monkeypatch):
    conf = {"spark.sql.catalog.bronze_catalog.warehouse": "file:/warehouse"}
    table = SimpleNamespace(io=Mock(), locationProvider=Mock())
    state = SimpleNamespace(
        current=_metadata(1, FIRST, {7001: FIRST}, refs={"saved-tag": FIRST}),
        conf=conf,
        metadata_by_location={},
    )
    static_ops = Mock(side_effect=lambda location, *_: SimpleNamespace(
        current=lambda: state.metadata_by_location[location],
    ))
    bound_table = Mock()
    files = Mock()
    iceberg = SimpleNamespace(
        StaticTableOperations=static_ops,
        BaseTable=bound_table,
        MetadataTableUtils=SimpleNamespace(createMetadataTableInstance=files),
        MetadataTableType=SimpleNamespace(FILES="FILES"),
    )
    state.spark = SimpleNamespace(
        conf=conf, _jvm=SimpleNamespace(org=SimpleNamespace(apache=SimpleNamespace(iceberg=iceberg))),
    )
    state.static_ops, state.bound_table, state.files = static_ops, bound_table, files

    def load(spark, table_fqn, alias):
        assert spark is state.spark and table_fqn == FQN and alias == "bronze_catalog"
        state.metadata_by_location[state.current.metadataFileLocation()] = state.current
        return table, state.current

    state.load = Mock(side_effect=load)
    monkeypatch.setattr(lineage, "_load_metadata", state.load)
    state.read = Mock()
    monkeypatch.setattr(lineage, "_read_bound", state.read)
    return state


@pytest.mark.parametrize("table_fqn", [
    None, "bronze.table", "cat.one.two.table", "cat .bronze.table", "cat.bronze.`table`",
    "cat.bronze.table\n", "cat.bronze.table;DROP TABLE x",
])
def test_rejects_non_simple_table_names_before_touching_spark(table_fqn):
    with pytest.raises(ValueError, match="catalog.namespace.table"):
        lineage.resolve_snapshot(None, table_fqn)


@pytest.mark.parametrize("kwargs", [
    {"requested_snapshot_id": True}, {"requested_snapshot_id": -1},
    {"requested_snapshot_id": 1 << 63}, {"requested_snapshot_id": "7001"},
    {"requested_snapshot_ref": ""}, {"requested_snapshot_ref": "bad ref"},
    {"requested_snapshot_ref": "saved-tag\n"}, {"requested_snapshot_ref": object()},
    {"requested_snapshot_id": 7001, "requested_snapshot_ref": "saved-tag"},
])
def test_rejects_invalid_or_ambiguous_snapshot_selectors_before_touching_spark(kwargs):
    with pytest.raises(ValueError, match="snapshot"):
        lineage.resolve_snapshot(None, FQN, **kwargs)


def test_latest_uses_current_pointer_and_exposes_a_frozen_serializable_descriptor(catalog):
    catalog.current = _metadata(3, FIRST, {7001: FIRST, 7002: SECOND})
    result = lineage.resolve_snapshot(catalog.spark, FQN)
    assert asdict(result) == {
        "table_fqn": FQN,
        "dataset_identity": UUID,
        "catalog_identity": result.catalog_identity,
        "snapshot_id": 7001,
        "snapshot_committed_at": "1970-01-01T00:00:01.234Z",
        "metadata_location": "file:/warehouse/metadata/v3.metadata.json",
        "pinned_at": result.pinned_at,
    }
    assert result.catalog_identity.startswith("bronze_catalog:")
    assert result.pinned_at.endswith("Z")
    assert datetime.fromisoformat(result.pinned_at.replace("Z", "+00:00")).utcoffset().total_seconds() == 0
    with pytest.raises(FrozenInstanceError):
        result.snapshot_id = 7002


def test_explicit_id_and_ref_select_noncurrent_snapshot(catalog):
    catalog.current = _metadata(2, SECOND, {7001: FIRST, 7002: SECOND}, refs={"saved-tag": FIRST})
    by_id = lineage.resolve_snapshot(catalog.spark, FQN, requested_snapshot_id=7001)
    by_ref = lineage.resolve_snapshot(catalog.spark, FQN, requested_snapshot_ref="saved-tag")
    assert by_id.snapshot_id == by_ref.snapshot_id == 7001
    assert by_id.snapshot_committed_at == by_ref.snapshot_committed_at
    assert lineage.resolve_snapshot(catalog.spark, FQN).snapshot_id == 7002


def test_zero_is_an_id_not_an_empty_pin(catalog):
    zero = _snapshot(0, 0)
    catalog.current = _metadata(1, zero, {0: zero})
    result = lineage.resolve_snapshot(catalog.spark, FQN, requested_snapshot_id=0)
    assert result.snapshot_id == 0
    assert lineage.read_snapshot(catalog.spark, result) is catalog.read.return_value
    catalog.read.assert_called_once_with(catalog.spark, catalog.bound_table.return_value, 0)


def test_missing_or_dangling_selectors_fail_closed(catalog):
    catalog.current = _metadata(1, SECOND, {7002: SECOND}, refs={"stale-tag": FIRST})
    with pytest.raises(lineage.SnapshotSelectionError, match="7001.*missing, expired.*inventory_records"):
        lineage.resolve_snapshot(catalog.spark, FQN, requested_snapshot_id=7001)
    with pytest.raises(lineage.SnapshotSelectionError, match="7001.*missing, expired"):
        lineage.resolve_snapshot(catalog.spark, FQN, requested_snapshot_ref="stale-tag")
    with pytest.raises(lineage.SnapshotSelectionError, match="unknown-tag.*missing or expired"):
        lineage.resolve_snapshot(catalog.spark, FQN, requested_snapshot_ref="unknown-tag")


def test_only_truly_empty_latest_has_no_snapshot(catalog):
    catalog.current = _metadata(0, None, {})
    empty = lineage.resolve_snapshot(catalog.spark, FQN)
    assert empty.snapshot_id is None and empty.snapshot_committed_at is None
    with pytest.raises(lineage.SnapshotSelectionError, match="missing, expired"):
        lineage.resolve_snapshot(catalog.spark, FQN, requested_snapshot_id=7001)
    catalog.current = _metadata(1, None, {7001: FIRST})
    with pytest.raises(lineage.SnapshotSelectionError, match="snapshots but no current"):
        lineage.resolve_snapshot(catalog.spark, FQN)


@pytest.mark.parametrize("uuid", [None, "", "warehouse-table-name"])
def test_missing_or_invalid_table_uuid_is_not_synthesized(catalog, uuid):
    catalog.current = _metadata(1, FIRST, {7001: FIRST}, uuid=uuid)
    with pytest.raises(lineage.SnapshotSelectionError, match="no valid table UUID"):
        lineage.resolve_snapshot(catalog.spark, FQN)


def test_same_alias_with_a_different_backend_changes_catalog_identity(catalog):
    first = lineage.resolve_snapshot(catalog.spark, FQN)
    assert lineage.resolve_snapshot(catalog.spark, FQN).catalog_identity == first.catalog_identity
    catalog.conf["spark.sql.catalog.bronze_catalog.warehouse"] = "file:/other"
    assert lineage.resolve_snapshot(catalog.spark, FQN).catalog_identity != first.catalog_identity
    with pytest.raises(lineage.SnapshotSelectionError, match="catalog identity changed"):
        lineage.read_snapshot(catalog.spark, first)


def test_read_and_sizing_use_pinned_id_after_append_and_ref_move(catalog):
    first = lineage.resolve_snapshot(catalog.spark, FQN, requested_snapshot_ref="saved-tag")
    catalog.current = _metadata(2, SECOND, {7001: FIRST, 7002: SECOND}, refs={"saved-tag": SECOND})
    catalog.metadata_by_location.clear()  # Original metadata JSON no longer retained.
    result = lineage.read_snapshot(catalog.spark, first)
    assert result is catalog.read.return_value
    catalog.read.assert_called_once_with(catalog.spark, catalog.bound_table.return_value, 7001)
    catalog.read.return_value.selectExpr.return_value.first.return_value = SimpleNamespace(bytes=123)
    assert lineage.snapshot_bytes(catalog.spark, first) == 123
    catalog.files.assert_called_once_with(catalog.bound_table.return_value, "FILES")
    catalog.read.assert_called_with(catalog.spark, catalog.files.return_value, 7001)
    assert catalog.static_ops.call_args.args[0] == catalog.current.metadataFileLocation()


def test_empty_read_keeps_original_metadata_after_the_first_append(catalog):
    catalog.current = _metadata(0, None, {})
    empty = lineage.resolve_snapshot(catalog.spark, FQN)
    catalog.current = _metadata(1, FIRST, {7001: FIRST})
    assert lineage.read_snapshot(catalog.spark, empty) is catalog.read.return_value.limit.return_value
    catalog.read.return_value.limit.assert_called_once_with(0)
    assert lineage.snapshot_bytes(catalog.spark, empty) == 0
    assert catalog.static_ops.call_args.args[0] == empty.metadata_location


@pytest.mark.parametrize("operation", [lineage.read_snapshot, lineage.snapshot_bytes])
def test_rereads_reject_expired_ids_and_recreated_tables(catalog, operation):
    first = lineage.resolve_snapshot(catalog.spark, FQN)
    catalog.current = _metadata(2, SECOND, {7002: SECOND})
    with pytest.raises(lineage.SnapshotSelectionError, match="7001.*missing, expired"):
        operation(catalog.spark, first)
    catalog.current = _metadata(1, FIRST, {7001: FIRST}, uuid=OTHER_UUID)
    with pytest.raises(lineage.SnapshotSelectionError, match="table UUID changed"):
        operation(catalog.spark, first)
    catalog.read.assert_not_called()


def test_reread_rejects_incorrect_recorded_commit_timestamp(catalog):
    first = lineage.resolve_snapshot(catalog.spark, FQN)
    corrupt = replace(first, snapshot_committed_at="1970-01-01T00:00:00.000Z")
    with pytest.raises(lineage.SnapshotSelectionError, match="7001 changed"):
        lineage.read_snapshot(catalog.spark, corrupt)


def test_missing_catalog_table_preserves_the_loader_error():
    alias = "bronze_catalog"
    failure = OSError("no such table")
    util = SimpleNamespace(
        catalogAndIdentifier=lambda *_: SimpleNamespace(
            catalog=lambda: SimpleNamespace(name=lambda: alias),
        ),
        loadIcebergTable=Mock(side_effect=failure),
    )
    iceberg = SimpleNamespace(spark=SimpleNamespace(Spark3Util=util))
    spark = SimpleNamespace(
        conf={}, _jsparkSession=object(),
        _jvm=SimpleNamespace(org=SimpleNamespace(apache=SimpleNamespace(iceberg=iceberg))),
    )
    with pytest.raises(lineage.SnapshotSelectionError, match=f"Could not load Iceberg table {FQN}") as exc:
        lineage.resolve_snapshot(spark, FQN)
    assert exc.value.__cause__ is failure
