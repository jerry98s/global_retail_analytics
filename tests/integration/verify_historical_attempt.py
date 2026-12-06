"""Verify the historical Spark entrypoint against a real temporary Iceberg lake."""
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from spark.identity_resolution import identity_resolution_job as job
from spark.identity_resolution.canonical_events import canonicalize
from spark.identity_resolution.execution_manifest import ExecutionRegistry
from spark.identity_resolution.kafka_frontier import PartitionFrontier
from verify_bronze_replay import _REFERENCE_INVENTORY, _daily_balances, _inventory_record

_SCHEMA = (
    "raw_payload binary, raw_key binary, source_system string, kafka_topic string, "
    "kafka_partition int, kafka_offset long, kafka_timestamp timestamp, ingested_at timestamp, ingestion_date date"
)


def main():
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp)
        uri = root.resolve().as_uri()
        common = [
            "identity_resolution_job.py", "--mode", "inventory", "--bronze-warehouse", uri,
            "--silver-warehouse", uri, "--local", "--master", "local[2]",
            "--checkpoint-dir", uri + "/checkpoints", "--retain-input-days", "1",
        ]
        with patch.object(sys, "argv", common):
            spark = job._build_session(job._parse_args())
        try:
            spark.conf.set("spark.sql.shuffle.partitions", "2")
            spark.sql(f"CREATE NAMESPACE {job.BRONZE_CATALOG}.bronze")
            table = f"{job.BRONZE_CATALOG}.bronze.inventory_records"
            frame = spark.createDataFrame([_inventory_record(*row) for row in _REFERENCE_INVENTORY], _SCHEMA)
            frame.where("kafka_offset <= 103").writeTo(table).using("iceberg").partitionedBy("ingestion_date").create()
            scheduled = common + [
                "--execution-id", "INV-R1", "--logical-date", "2026-11-21",
                "--kafka-bootstrap-servers", "unused", "--inventory-partitions", "1",
                "--inventory-bronze-catchup-seconds", "0",
            ]
            frozen_time = datetime(2026, 11, 21, 2, 15, tzinfo=timezone.utc)
            with patch.object(job, "_build_session", return_value=spark), patch.object(spark, "stop"):
                with patch.object(job, "_sample_coverage", return_value=job.CoverageInputs(
                    {0: PartitionFrontier(0, 100, 104)},
                    job.PublishedFrontier("prior", 2026112001, {0: 100}, []),
                    frozen_time, "inventory.events.v1", 1, 60, 3600, frozenset(),
                )), patch.object(sys, "argv", scheduled):
                    job.main()
            registry = ExecutionRegistry(uri + "/execution_registry")
            original = registry.read("INV-R1", "inputs")
            original_id = original["inputs"][0]["version_id"]
            original_done = registry.read("INV-R1", "completed")
            assert original_done["inventory_cutoff"]["closed_hour_exclusive"] == 2026112101
            assert _daily_balances(spark.table(job.SILVER_CATALOG + ".silver.inventory_events")) == {"2026-11-20": 117}

            frame.where("kafka_offset > 103").writeTo(table).append()
            marker = root / "consumer_current" / "inventory_frontier" / "published.json"
            marker.write_text('{"inventory_run_id":"unchanged"}', encoding="utf-8")
            live = (root / "consumer_current" / "releases" / "inventory.json").read_bytes()
            historical = common + [
                "--run-mode", "replay", "--execution-id", "REPLAY-R1",
                "--replay-of-execution-id", "INV-R1", "--inventory-snapshot-id", original_id,
                "--consumer-parquet-root", uri + "/consumer_current",
            ]
            # Use a new Spark session so the replay's isolated Silver catalog
            # cannot reuse the live catalog instance cached in the first session.
            with patch.object(sys, "argv", historical):
                args = job._parse_args()
            replay_spark = spark.newSession()
            for catalog, warehouse in ((job.BRONZE_CATALOG, uri),
                                       (job.SILVER_CATALOG, uri + "/historical_runs/run=REPLAY-R1/iceberg")):
                replay_spark.conf.set(f"spark.sql.catalog.{catalog}", "org.apache.iceberg.spark.SparkCatalog")
                replay_spark.conf.set(f"spark.sql.catalog.{catalog}.type", "hadoop")
                replay_spark.conf.set(f"spark.sql.catalog.{catalog}.warehouse", warehouse)
            replay_spark.conf.set("spark.sql.shuffle.partitions", "2")
            replay_spark.conf.set("spark.sql.session.timeZone", "UTC")

            def open_replay(prepared):
                assert prepared.mode == args.mode and prepared.run_mode == "replay"
                assert prepared.silver_warehouse.endswith("/historical_runs/run=REPLAY-R1/iceberg")
                assert prepared.consumer_parquet_root.endswith("/historical_runs/run=REPLAY-R1/exports")
                assert prepared.checkpoint_dir.endswith("/historical_runs/run=REPLAY-R1/checkpoints")
                return replay_spark

            with patch.object(sys, "argv", historical), patch.object(job, "_build_session", open_replay), \
                    patch.object(replay_spark, "stop"), patch.object(
                        job, "_sample_coverage", side_effect=AssertionError("replay attempted today's frontier")
                    ):
                job.main()
            replay = registry.read("REPLAY-R1", "inputs")
            done = registry.read("REPLAY-R1", "completed")
            assert replay["replay_of_execution_id"] == "INV-R1"
            assert replay["inputs"][0]["version_id"] == original_id
            assert replay["coverage_inputs"] == original["coverage_inputs"]
            assert done["original_coverage_matches"] is True
            assert done["canonical_comparison"] == {
                "status": "matched", "canonical": {"inventory": {"removed_rows": 0, "added_rows": 0}},
            }
            assert _daily_balances(replay_spark.table(job.SILVER_CATALOG + ".silver.inventory_events")) == {
                "2026-11-20": 117,
            }
            assert marker.read_text(encoding="utf-8") == '{"inventory_run_id":"unchanged"}'
            assert (root / "consumer_current" / "releases" / "inventory.json").read_bytes() == live
            assert all("/historical_runs/run=REPLAY-R1/" in item["export"] for item in done["outputs"])

            # Interrupt after inputs (and their ref) are durable, before the
            # first canonical write. This attempt must remain replayable but
            # incomplete, and its ID must not be reusable for a new selection.
            failed = [arg if arg != "REPLAY-R1" else "REPLAY-INTERRUPTED" for arg in historical]
            with patch.object(sys, "argv", failed), patch.object(job, "_build_session", return_value=replay_spark), \
                    patch.object(replay_spark, "stop"), patch.object(
                        job, "promote_events", side_effect=RuntimeError("canonicalization interrupted")
                    ) as promote:
                try:
                    job.main()
                except RuntimeError as exc:
                    assert str(exc) == "canonicalization interrupted"
                else:
                    raise AssertionError("an interrupted attempt reported success")
                try:
                    job.main()
                except FileExistsError:
                    pass
                else:
                    raise AssertionError("an interrupted attempt was rebound")
                assert promote.call_count == 1
            interrupted = registry.read("REPLAY-INTERRUPTED", "inputs")
            assert interrupted["inputs"][0]["version_id"] == original_id
            assert registry.completed("REPLAY-INTERRUPTED") is None
            assert (root / "consumer_current" / "releases" / "inventory.json").read_bytes() == live

            untagged = [arg if arg != "REPLAY-R1" else "REPLAY-TAG-FAILED" for arg in historical]
            with patch.object(sys, "argv", untagged), patch.object(job, "_build_session", return_value=replay_spark), \
                    patch.object(replay_spark, "stop"), patch.object(
                        replay_spark, "sql", side_effect=RuntimeError("tag commit interrupted")
                    ) as tag_sql, patch.object(job, "promote_events") as promote:
                try:
                    job.main()
                except RuntimeError as exc:
                    assert str(exc) == "tag commit interrupted"
                else:
                    raise AssertionError("a failed tag let an unprotected run process input")
                assert "CREATE TAG " in tag_sql.call_args.args[0]
                promote.assert_not_called()
            assert registry.read("REPLAY-TAG-FAILED", "inputs")["inputs"][0]["version_id"] == original_id
            assert registry.completed("REPLAY-TAG-FAILED") is None

            latest = canonicalize(job.read_snapshot(spark, job.resolve_snapshot(spark, table)), "inventory")[0]
            impact = job._record_restatement_impact(
                {"inventory": latest},
                SimpleNamespace(business_date_from="2026-11-20", business_date_to="2026-11-20"),
                uri + "/historical_runs/run=RESTATE-R1/exports", "RESTATE-R1",
            )
            (affected,) = spark.read.parquet(impact["inventory"]["export"]).collect()
            assert (affected.store_id, affected.product_id, affected.in_range_event_count) == (
                "STORE-001", "PROD-0001", 4,
            )
            assert _daily_balances(latest) == {"2026-11-20": 121, "2026-11-21": 119, "2026-11-22": 122}
            print("PASS: real historical Spark entrypoint reuses the recorded cutoff and cannot overwrite live exports")
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
