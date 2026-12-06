"""Run with spark-submit; no Kafka, AWS, or GraphFrames needed."""
import json
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from uuid import UUID

from pyspark.sql import SparkSession, functions as F

from spark.identity_resolution.canonical_events import (
    canonicalize, offset_gaps, partition_coverage, promote_events, write_exports)
from spark.identity_resolution.consumer_exports import new_run_id, read_current


def verify_reference_inventory(spark, schema):
    """Canonical R2 sees the late +4 and quarantines the missing-scanner -8."""
    records = []
    for offset, label, occurred, arrived, delta in (
        (100, 1, "20 09:10", "20 09:10", -5),
        (101, 2, "20 09:25", "20 09:25", 10),
        (102, 1, "20 09:10", "20 09:30", -5),
        (103, 3, "20 10:05", "20 10:05", -3),
        (104, 5, "21 11:05", "21 11:05", -2),
        (105, 4, "20 09:45", "21 12:10", 4),
        (106, 7, "21 12:15", "21 12:15", -8),
    ):
        ts = datetime.fromisoformat(f"2026-11-{arrived}:00").replace(tzinfo=timezone.utc)
        payload = {
            "event_id": str(UUID(int=label)),
            "event_time": f"2026-11-{occurred.replace(' ', 'T')}:00Z",
            "product_id": "PROD-0001",
            "store_id": "STORE-001",
            "qty_delta": delta,
            "event_type": "receipt" if delta > 0 else "sale_deduction",
            "schema_version": "2.0.0",
        }
        if offset != 106:
            payload["scanner_id"] = "SCANNER-01"
        records.append((json.dumps(payload).encode(), b"reference", "test-v1",
                        "inventory.events.v1", 0, offset, ts, ts, ts.date()))

    raw = spark.createDataFrame(records, schema)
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


def main():
    spark = (SparkSession.builder.master('local[2]').appName('bronze-replay-test')
             .config('spark.sql.shuffle.partitions', '2').getOrCreate())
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
        verify_reference_inventory(spark, schema)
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
                root = Path(tmp).resolve().as_uri()
                spark.conf.set('spark.sql.catalog.replay', 'org.apache.iceberg.spark.SparkCatalog')
                spark.conf.set('spark.sql.catalog.replay.type', 'hadoop')
                spark.conf.set('spark.sql.catalog.replay.warehouse', root + '/warehouse')
                spark.sql('CREATE NAMESPACE replay.bronze')
                raw.writeTo('replay.bronze.clickstream_records').using('iceberg').create()
                inv_raw.writeTo('replay.bronze.inventory_records').using('iceberg').create()
                before = spark.sql('SELECT snapshot_id FROM replay.bronze.clickstream_records.snapshots').collect()
                for _ in range(2):
                    outputs = promote_events(spark, 'replay', 'replay', root + '/consumer_current')
                    assert outputs['clickstream'].count() == 2
                    assert outputs['inventory'].count() == 1
                    assert read_current(spark, root + '/consumer_current', 'clickstream_events').count() == 2
                    assert read_current(spark, root + '/consumer_current', 'inventory_offset_gaps').count() == 0
                    # Partition coverage is written by the job from the Kafka frontier, not here.
                assert spark.table('replay.bronze.clickstream_records').count() == 7
                assert spark.sql('SELECT snapshot_id FROM replay.bronze.clickstream_records.snapshots').collect() == before
                print('PASS: pinned Iceberg snapshots, repeat promotion, no Bronze mutations')
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
