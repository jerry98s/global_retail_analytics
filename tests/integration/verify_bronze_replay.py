"""Run with spark-submit; --iceberg also needs the Iceberg 1.4.3 runtime."""
import io
import json
import sys
import tempfile
from contextlib import redirect_stdout
from datetime import datetime, timezone
from pathlib import Path
from shutil import copyfile
from typing import Callable
from uuid import UUID

from pyspark.sql import DataFrame, SparkSession, functions as F

from spark.identity_resolution.canonical_events import (
    canonicalize, offset_gaps, partition_coverage, promote_events, write_exports)
from spark.identity_resolution.consumer_exports import new_run_id, read_current
from spark.identity_resolution.snapshot_lineage import (
    SnapshotDescriptor, SnapshotSelectionError, read_snapshot, resolve_snapshot, snapshot_bytes,
)


_REFERENCE_INVENTORY = (
    (100, 1, "20 09:10", "20 09:10", -5),
    (101, 2, "20 09:25", "20 09:25", 10),
    (102, 1, "20 09:10", "20 09:30", -5),
    (103, 3, "20 10:05", "20 10:05", -3),
    (104, 5, "21 11:05", "21 11:05", -2),
    (105, 4, "20 09:45", "21 12:10", 4),
    (106, 7, "21 12:15", "21 12:15", -8),
    (107, 6, "22 08:10", "22 08:10", 3),
)


def _inventory_record(offset: int, label: int, occurred: str, arrived: str, delta: int) -> tuple:
    ts = datetime.fromisoformat(f"2026-11-{arrived}:00").replace(tzinfo=timezone.utc)
    payload = {
        "event_id": str(UUID(int=label)),
        "event_time": f"2026-11-{occurred.replace(' ', 'T')}:00Z",
        "product_id": "PROD-0001",
        "store_id": "STORE-001",
        "qty_delta": delta,
        "event_type": "receipt" if delta > 0 else "sale_deduction",
        "schema_version": "2.0.0",
        "is_late": label == 4,
    }
    if offset != 106:
        payload["scanner_id"] = "SCANNER-01"
    return (json.dumps(payload).encode(), b"reference", "test-v1",
            "inventory.events.v1", 0, offset, ts, ts, ts.date())


def verify_reference_inventory(raw: DataFrame) -> DataFrame:
    """Canonical R2 sees the late +4 and quarantines the missing-scanner -8."""
    accepted, quarantined, duplicates = canonicalize(raw, "inventory")
    assert raw.count() == 7
    assert accepted.count() == accepted.select("event_id").distinct().count() == 5
    assert [(r.kafka_offset, r.error_reason) for r in quarantined.collect()] == [(106, "missing_scanner_id")]
    assert [(r.kafka_offset, r.duplicate_kind) for r in duplicates.collect()] == [(102, "business_duplicate")]
    hourly = accepted.groupBy(F.date_format("event_time", "yyyyMMddHH").alias("hour")).agg(
        F.sum("qty_delta").alias("delta")
    ).orderBy("hour").collect()
    assert [(row.hour, row.delta) for row in hourly] == [("2026112009", 9), ("2026112010", -3), ("2026112111", -2)]
    print("PASS: reference inventory R2 captured 7, accepted 5, duplicated 1, quarantined 1")
    return accepted


def _daily_balances(canonical: DataFrame) -> dict[str, int]:
    # The same 115-unit opening balance as the isolated warehouse reference test.
    balance = 115
    result = {}
    for row in canonical.groupBy("event_date").agg(F.sum("qty_delta").alias("delta")).orderBy("event_date").collect():
        balance += row.delta
        result[row.event_date.isoformat()] = balance
    return result


def _expect_unavailable(select: Callable[[], object], expected: str) -> None:
    try:
        select()
    except SnapshotSelectionError as exc:
        assert expected in str(exc), str(exc)
    else:
        raise AssertionError(f"Unavailable Iceberg input {expected!r} unexpectedly resolved")


def _inventory_promotion(
    spark: SparkSession, output: str, root: Path, pin: SnapshotDescriptor, metrics: tuple[int, ...],
) -> DataFrame:
    with redirect_stdout(io.StringIO()) as capture:
        outputs = promote_events(
            spark, "replay_input", output, (root / output / "exports").as_uri(),
            streams=("inventory",), pins={"inventory": pin},
        )
    print(capture.getvalue(), end="")
    logged = [json.loads(line) for line in capture.getvalue().splitlines() if line.startswith("{")]
    assert len(logged) == 1, logged
    fields = ("stream", "bronze_snapshot_id", "input_rows", "input_bytes",
              "canonical_rows", "invalid_rows", "duplicate_rows", "payload_conflict_rows")
    assert tuple(logged[0][field] for field in fields) == ("inventory", pin.snapshot_id, *metrics), logged
    return outputs["inventory"]


def verify_iceberg_inventory(spark: SparkSession, root: Path, clickstream: DataFrame) -> None:
    """Fixture labels 901–903 denote real Iceberg-generated snapshot IDs."""
    for catalog in ("replay_input", "replay_live", "replay_isolated", "replay_rebuild"):
        spark.conf.set(f"spark.sql.catalog.{catalog}", "org.apache.iceberg.spark.SparkCatalog")
        spark.conf.set(f"spark.sql.catalog.{catalog}.type", "hadoop")
        spark.conf.set(f"spark.sql.catalog.{catalog}.warehouse", (root / catalog / "warehouse").as_uri())
    spark.sql("CREATE NAMESPACE replay_input.bronze")
    table = "replay_input.bronze.inventory_records"
    click_table = "replay_input.bronze.clickstream_records"
    clickstream.writeTo(click_table).using("iceberg").create()
    click_pin = resolve_snapshot(spark, click_table)
    click_exports = (root / "replay_live" / "exports").as_uri()
    outputs = promote_events(spark, "replay_input", "replay_live", click_exports, streams=("clickstream",))
    assert outputs["clickstream"].count() == read_current(spark, click_exports, "clickstream_events").count() == 2
    assert resolve_snapshot(spark, click_table).snapshot_id == click_pin.snapshot_id

    def batch(rows: tuple) -> DataFrame:
        return spark.createDataFrame([_inventory_record(*row) for row in rows], clickstream.schema)

    pins: dict[int, SnapshotDescriptor] = {}
    expected_bytes = {}
    for label, rows in zip((901, 902, 903), (_REFERENCE_INVENTORY[:4], _REFERENCE_INVENTORY[4:7],
                                             _REFERENCE_INVENTORY[7:])):
        writer = batch(rows).coalesce(1).writeTo(table)
        if label == 901:
            writer.using("iceberg").partitionedBy("ingestion_date").create()
        else:
            writer.append()
        pins[label] = resolve_snapshot(spark, table)
        # Capture the Iceberg metadata-table answer separately at each actual head.
        expected_bytes[label] = spark.sql(f"SELECT sum(file_size_in_bytes) AS bytes FROM {table}.files").first().bytes
        if label == 901:
            spark.sql(f"ALTER TABLE {table} CREATE TAG original_run AS OF VERSION {pins[label].snapshot_id}")
    assert len({pin.snapshot_id for pin in pins.values()}) == 3
    assert 0 < expected_bytes[901] < expected_bytes[902] < expected_bytes[903]
    print("Fixture labels -> actual Iceberg snapshot IDs:", {label: pin.snapshot_id for label, pin in pins.items()})

    # A real Parquet file beside committed data is not part of any Iceberg snapshot.
    staged = root / "uncommitted"
    batch(((108, 99, "22 08:11", "22 08:11", 1000),)).coalesce(1).write.parquet(staged.as_uri())
    (staged_file,) = staged.glob("part-*.parquet")
    orphan = root / "replay_input" / "warehouse" / "bronze" / "inventory_records" / "data" / "uncommitted.parquet"
    copyfile(staged_file, orphan)
    assert spark.read.parquet(orphan.as_uri()).first().kafka_offset == 108

    history = f"SELECT snapshot_id, parent_id FROM {table}.snapshots ORDER BY snapshot_id"
    bronze_before = spark.sql(history).collect()
    for label, expected_offsets in ((901, range(100, 104)), (902, range(100, 107)), (903, range(100, 108))):
        assert {row.kafka_offset for row in read_snapshot(spark, pins[label]).select("kafka_offset").collect()} == set(
            expected_offsets
        )
        assert snapshot_bytes(spark, pins[label]) == expected_bytes[label]

    tagged = resolve_snapshot(spark, table, requested_snapshot_ref="original_run")
    assert tagged.snapshot_id == pins[901].snapshot_id != pins[903].snapshot_id
    assert spark.sql(f"SELECT type FROM {table}.refs WHERE name = 'original_run'").first().type == "TAG"
    assert snapshot_bytes(spark, tagged) == expected_bytes[901]
    assert read_snapshot(spark, tagged).count() == 4
    historical = resolve_snapshot(spark, table, requested_snapshot_id=pins[902].snapshot_id)
    assert historical.snapshot_id == pins[902].snapshot_id
    historical_raw = read_snapshot(spark, historical)
    late = historical_raw.filter("kafka_offset = 105").select("ingestion_date", "_file").first()
    assert late.ingestion_date.isoformat() == "2026-11-21"
    assert "ingestion_date=2026-11-21/" in late["_file"]
    restated = verify_reference_inventory(historical_raw)
    assert _daily_balances(restated) == {"2026-11-20": 121, "2026-11-21": 119}
    receipt = restated.filter("kafka_offset = 105").select("event_id", "event_date", "is_late").first()
    assert (receipt.event_id, receipt.event_date.isoformat(), receipt.is_late) == (str(UUID(int=4)), "2026-11-20", True)

    current_metrics = (8, expected_bytes[903], 6, 1, 1, 0)
    current = _inventory_promotion(spark, "replay_live", root, pins[903], current_metrics)
    assert _daily_balances(current) == {"2026-11-20": 121, "2026-11-21": 119, "2026-11-22": 122}
    names = ("inventory_events", "inventory_quarantine", "inventory_duplicates", "inventory_offset_gaps")
    live_dir = root / "replay_live" / "exports"

    def live_output_state() -> tuple:
        silver_snapshots = [resolve_snapshot(spark, f"replay_live.silver.{name}").snapshot_id for name in names]
        export_files = {file.relative_to(live_dir): file.read_bytes() for file in live_dir.rglob("*") if file.is_file()}
        return silver_snapshots, export_files

    live_before = live_output_state()
    original = _inventory_promotion(spark, "replay_isolated", root, pins[901], (4, expected_bytes[901], 3, 0, 1, 0))
    assert _daily_balances(original) == {"2026-11-20": 117}
    isolated_exports = (root / "replay_isolated" / "exports").as_uri()
    assert _daily_balances(read_current(spark, isolated_exports, "inventory_events")) == {"2026-11-20": 117}
    assert live_output_state() == live_before

    _inventory_promotion(spark, "replay_rebuild", root, resolve_snapshot(spark, table), current_metrics)
    rebuild_exports = (root / "replay_rebuild" / "exports").as_uri()
    for name in names:
        live_rows = sorted(spark.table(f"replay_live.silver.{name}").toJSON().collect())
        assert sorted(spark.table(f"replay_rebuild.silver.{name}").toJSON().collect()) == live_rows
        assert sorted(read_current(spark, rebuild_exports, name).drop("export_run_id").toJSON().collect()) == live_rows
    assert live_output_state() == live_before
    assert spark.sql(history).collect() == bronze_before

    # Actual Iceberg maintenance, confined to this temporary warehouse. Compare
    # every raw field and the accepted ledger, and reopen the tagged input.
    raw_before = read_snapshot(spark, pins[903]).orderBy("kafka_offset").collect()
    rewritten = spark.sql(
        "CALL replay_input.system.rewrite_data_files("
        "table => 'bronze.inventory_records', options => map('rewrite-all','true'))"
    ).first()
    assert rewritten.rewritten_data_files_count > 0
    compacted = resolve_snapshot(spark, table)
    assert compacted.snapshot_id != pins[903].snapshot_id
    raw_after = read_snapshot(spark, compacted)
    assert raw_after.orderBy("kafka_offset").collect() == raw_before
    assert _daily_balances(canonicalize(raw_after, "inventory")[0]) == {
        "2026-11-20": 121, "2026-11-21": 119, "2026-11-22": 122,
    }
    assert read_snapshot(spark, tagged).count() == 4

    # Drop a real ref and expire a real, untagged historical snapshot.
    spark.sql(f"ALTER TABLE {table} DROP TAG original_run")
    _expect_unavailable(lambda: resolve_snapshot(spark, table, requested_snapshot_ref="original_run"), "original_run")
    iceberg = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, table)
    iceberg.expireSnapshots().expireSnapshotId(historical.snapshot_id).cleanExpiredFiles(False).commit()
    _expect_unavailable(
        lambda: resolve_snapshot(spark, table, requested_snapshot_id=historical.snapshot_id),
        str(historical.snapshot_id),
    )
    _expect_unavailable(lambda: read_snapshot(spark, historical), str(historical.snapshot_id))
    _expect_unavailable(lambda: snapshot_bytes(spark, historical), str(historical.snapshot_id))
    print("PASS: Iceberg historical replay 117, late restatement 121/119, current/rebuild 122; isolated outputs")


def main():
    builder = (SparkSession.builder.master('local[2]').appName('bronze-replay-test')
               .config('spark.sql.shuffle.partitions', '2'))
    if '--iceberg' in sys.argv:
        builder.config('spark.sql.extensions', 'org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions')
    spark = builder.getOrCreate()
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    schema = ('raw_payload binary, raw_key binary, source_system string, kafka_topic string, '
              'kafka_partition int, kafka_offset long, kafka_timestamp timestamp, '
              'ingested_at timestamp, ingestion_date date')
    now = datetime(2026, 9, 17)

    def record(offset, value):
        return (value, b'key', 'test-v1', 'clicks', 0, offset, now, now, now.date())

    def event(event_id, time='2026-09-17T00:00:00Z'):
        return json.dumps(dict(event_id=event_id, event_time=time, event_type='page_view',
            session_id='s', client_id='c', platform='web', app_version='1.0.0',
            schema_version='1.0.0', properties={})).encode()

    rows = [record(1, event('E1')), record(1, event('E1')), record(2, event('E1')),
            record(3, b'{broken'), record(4, b'\xff'), record(5, None),
            record(6, event('late', '2001-01-01T00:00:00Z'))]
    try:
        raw = spark.createDataFrame(rows, schema)
        canonical, invalid, duplicates = canonicalize(raw, 'clickstream')
        assert raw.count() == 7
        assert canonical.count() == 2
        assert invalid.count() == 3
        assert duplicates.count() == 2
        assert {r.error_reason for r in invalid.collect()} == {'invalid_json', 'invalid_utf8', 'tombstone'}
        # The first delivery wins; later identical copies are retries.
        assert canonical.filter("event_id = 'E1'").first().kafka_offset == 1
        assert {r.duplicate_kind for r in duplicates.collect()} == {'transport_replay', 'business_duplicate'}
        assert {r.canonical_transport.kafka_offset for r in duplicates.collect()} == {1}
        # Inventory uses the same transport/business separation, without a TTL.
        def inv_event(qty, time='2001-01-01T00:00:00Z'):
            return json.dumps(dict(event_id='0806905c-5179-4839-a900-b9382cfa1350', event_time=time,
                store_id='STORE-001', product_id='PROD-0001', qty_delta=qty, event_type='sale_deduction',
                scanner_id='SCANNER-01', schema_version='2.0.0')).encode()
        inv = inv_event(-3)
        conflict = inv_event(97, '2001-01-01T00:01:00Z')
        inv_raw = spark.createDataFrame(
            [record(10, inv), record(11, inv), record(12, b'{}'), record(13, conflict)], schema)
        inv_events, inv_bad, inv_dup = canonicalize(inv_raw, 'inventory')
        assert (inv_events.count(), inv_bad.count(), inv_dup.count()) == (1, 1, 2)
        assert inv_events.first().qty_delta == -3
        # A different payload under the same event_id is audited, never counted.
        assert {(r.kafka_offset, r.duplicate_kind) for r in inv_dup.collect()} == {
            (11, 'business_duplicate'), (13, 'payload_conflict')}
        # Contiguous offsets have no gap; a lost record is reported with its Kafka-time range.
        assert offset_gaps(inv_raw).count() == 0
        gap = offset_gaps(inv_raw.filter('kafka_offset != 11')).collect()
        assert [(g.last_offset_before, g.first_offset_after, g.missing_offsets) for g in gap] == [(10, 12, 1)]
        # Every partition reports its captured offset range, including the
        # quarantined and duplicate records canonical events leave out.
        later = datetime(2026, 9, 17, 1)
        two = inv_raw.unionByName(spark.createDataFrame(
            [(inv, b'key', 'test-v1', 'clicks', 1, 4, later, later, later.date())], schema))
        coverage = {c.kafka_partition: (c.first_offset, c.last_offset, c.first_kafka_ts, c.last_kafka_ts)
                    for c in partition_coverage(two).collect()}
        assert coverage == {0: (10, 13, now, now), 1: (4, 4, later, later)}
        if '--iceberg' not in sys.argv:
            verify_reference_inventory(
                spark.createDataFrame([_inventory_record(*row) for row in _REFERENCE_INVENTORY[:7]], schema),
            )
        # Repartitioning and replaying the same snapshot cannot change winners.
        again, _, _ = canonicalize(raw.repartition(3), 'clickstream')
        assert {(r.event_id, r.kafka_offset) for r in again.collect()} == {('E1', 1), ('late', 6)}
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve().as_uri()
            first_run = new_run_id()
            write_exports(canonical, invalid, duplicates, root, 'clickstream', first_run)
            exported = read_current(spark, root, 'clickstream_events')
            assert {r.export_run_id for r in exported.select('export_run_id').collect()} == {first_run}
            # A changed business policy/input must replace previous output.
            second, bad2, dup2 = canonicalize(raw.filter('kafka_offset = 6'), 'clickstream')
            write_exports(second, bad2, dup2, root, 'clickstream', new_run_id())
            assert read_current(spark, root, 'clickstream_events').count() == 1
            assert read_current(spark, root, 'clickstream_quarantine').count() == 0
            assert read_current(spark, root, 'clickstream_duplicates').count() == 0
        # Original byte payloads, including undecodable values, survived unchanged.
        assert [(r.kafka_offset, bytes(r.raw_payload) if r.raw_payload is not None else None)
                for r in raw.orderBy('kafka_offset').collect()] == [(r[5], r[0]) for r in rows]
        print('PASS: Bronze replay, reconciliation, deterministic dedup and replacement exports')
        if '--iceberg' in sys.argv:
            with tempfile.TemporaryDirectory() as tmp:
                verify_iceberg_inventory(spark, Path(tmp).resolve(), raw)
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
