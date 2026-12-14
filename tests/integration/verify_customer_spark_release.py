"""Use the real hourly entrypoint to validate and replay a grouped identity release."""

import hashlib
import json
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch
from uuid import UUID

from spark.identity_resolution import identity_resolution_job as job
from spark.identity_resolution.customer_keys import legacy_customer_key
from spark.identity_resolution.execution_manifest import CustomerKeyRevisions, ExecutionRegistry
from spark.identity_resolution.pos_loyalty import MANIFEST_VERSION, delivery_digest, file_digest
from verify_historical_attempt import _SCHEMA


def _record(event_number, minute, event_type, account, properties):
    observed = datetime(2026, 11, 23, 10, minute, tzinfo=timezone.utc)
    raw = json.dumps({
        "event_id": str(UUID(int=event_number)), "event_type": event_type,
        "event_time": observed.isoformat(), "session_id": "producer-si-a1", "session_instance_id": "si-a1",
        "client_id": "web-a", "customer_id": account, "platform": "web", "app_version": "1.0.0",
        "schema_version": "1.3.0", "properties": properties,
    }).encode()
    return (raw, None, "test-clickstream", "clickstream.events.v1", 0, event_number, observed,
            observed, observed.date())


def _publish_pos_evidence(spark, root):
    relative = "run=POS-023/dt=2026-11-23/part-00000.parquet"
    staging = root / "loyalty-source"
    spark.createDataFrame([("L1001",), ("L2002",)], "loyalty_id string").coalesce(1).write.parquet(staging.as_uri())
    target = root / "pos_loyalty_ids" / relative
    target.parent.mkdir(parents=True)
    next(staging.glob("part-*.parquet")).replace(target)
    digest = file_digest(target)
    sources = {"sales": {"data/dt=2026-11-23/input.parquet": digest}, "returns": {}}
    manifest = {
        "format_version": MANIFEST_VERSION, "run_id": "POS-023", "source_batch_id": delivery_digest(sources),
        "published_at": "2026-11-23T09:00:00Z", "dates": ["2026-11-23"], "sources": sources,
        "files": [{"date": "2026-11-23", "relative_path": relative, "row_count": 2, "sha256": digest}],
    }
    (root / "pos_loyalty_ids" / "manifest").write_text(json.dumps(manifest), encoding="utf-8")


def main():
    with tempfile.TemporaryDirectory(prefix="c360-spark-release-") as temp:
        root = Path(temp)
        uri = root.resolve().as_uri()
        common = [
            "identity_resolution_job.py", "--mode", "hourly", "--bronze-warehouse", uri,
            "--silver-warehouse", uri, "--local", "--master", "local[2]",
            "--checkpoint-dir", uri + "/checkpoints", "--retain-input-days", "0",
            "--pos-loyalty-path", (root / "pos_loyalty_ids").as_uri(),
        ]
        with patch.object(sys, "argv", common):
            spark = job._build_session(job._parse_args())
        try:
            spark.conf.set("spark.sql.shuffle.partitions", "2")
            spark.sql(f"CREATE NAMESPACE {job.BRONZE_CATALOG}.bronze")
            table = f"{job.BRONZE_CATALOG}.bronze.clickstream_records"
            spark.createDataFrame([
                _record(1, 0, "product_view", None, {"product_id": "PROD-0001"}),
                # This claim must not override authority evidence.
                _record(2, 1, "login", "C1001", {"loyalty_id": "L2002", "loyalty_link_verified": True}),
                _record(3, 3, "checkout", "C1001", {"order_id": "ORDER-ABCDEF123456", "cart_value": 95.00}),
                _record(4, 4, "logout", "C1001", {}),
            ], _SCHEMA).writeTo(table).using("iceberg").create()
            _publish_pos_evidence(spark, root)
            # Start from a legacy grouped release. One previous representative
            # is already dormant in the incoming Bronze/relationship inputs.
            legacy = ("loyalty:L1001", "loyalty:L2002", "loyalty:L-dormant")
            export_root = uri + "/consumer_current"
            previous = spark.createDataFrame([(node,) for node in legacy], "component_rep_node string")
            path = job.publish(previous, export_root, "identity_resolution", "ID-LEGACY")
            job.publish_release(spark, export_root, "clickstream", "ID-LEGACY", [{
                "name": "identity_resolution", "files": job.export_entries(spark, path),
            }])
            trusted = json.dumps({
                "schema_version": "1.0.0", "source": "local-loyalty-authority",
                "manifest_version": 1, "events": [{
                    "event_id": "E101", "effective_at": "2026-11-20T08:00:00Z", "operation": "verify",
                    "relationship": {"customer_id": "C1001", "loyalty_id": "L1001", "revision": 1},
                }],
            }).encode()
            authority = root / "identity-link-v1.json"
            authority.write_bytes(trusted)
            pin = hashlib.sha256(trusted).hexdigest()

            def execute(extra, session=spark):
                def open_session(args):
                    session.sparkContext.setCheckpointDir(args.checkpoint_dir)
                    return session

                with patch.object(sys, "argv", common + extra), patch.object(job, "_build_session", open_session), \
                        patch.object(session, "stop"):
                    job.main()

            authority_args = ["--identity-link-manifest", authority.as_uri(), "--identity-link-sha256", pin]
            execute(["--execution-id", "ID-R25", *authority_args])
            registry = ExecutionRegistry(uri + "/execution_registry")
            completion = registry.read("ID-R25", "completed")
            key_revisions = CustomerKeyRevisions(uri + "/customer_key_registry")
            live_keys = key_revisions.head()
            pointer = root / "consumer_current" / "releases" / "clickstream.json"
            live = pointer.read_bytes()
            release = json.loads(live)
            assert release["execution_id"] == "ID-R25"
            assert release["lineage"]["pos_loyalty_manifest_run_id"] == "POS-023"
            assert release["lineage"]["customer_key_registry_generation"] == live_keys[0] == 1
            assert live_keys[1]["loyalty:L-dormant"] == legacy_customer_key("loyalty:L-dormant")
            assert len(release["exports"]) == 8
            assert all("/run=ID-R25/" in entry["url"] for entries in release["exports"].values() for entry in entries)
            observed = spark.table(job.OUTPUT_TABLE).select("identifier_value", "customer_key").collect()
            keys = {row.identifier_value: row.customer_key for row in observed}
            assert keys["C1001"] == keys["L1001"] != keys["L2002"]

            spark.createDataFrame([_record(5, 6, "page_view", "C-new", {})], _SCHEMA).writeTo(table).append()
            with patch.object(job, "promote_events", side_effect=RuntimeError("injected candidate failure")):
                try:
                    execute(["--execution-id", "ID-R26", *authority_args])
                except RuntimeError as err:
                    assert str(err) == "injected candidate failure"
                else:
                    raise AssertionError("candidate failure reported success")
            assert registry.completed("ID-R26") is None
            assert pointer.read_bytes() == live
            assert job.resolve_snapshot(spark, table).snapshot_id != release["lineage"]["bronze_clickstream_snapshot_id"]

            replay = spark.newSession()
            for catalog, warehouse in ((job.BRONZE_CATALOG, uri),
                                       (job.SILVER_CATALOG, uri + "/historical_runs/run=ID-REPLAY/iceberg")):
                replay.conf.set(f"spark.sql.catalog.{catalog}", "org.apache.iceberg.spark.SparkCatalog")
                replay.conf.set(f"spark.sql.catalog.{catalog}.type", "hadoop")
                replay.conf.set(f"spark.sql.catalog.{catalog}.warehouse", warehouse)
            replay.conf.set("spark.sql.shuffle.partitions", "2")
            replay.conf.set("spark.sql.session.timeZone", "UTC")
            execute(["--run-mode", "replay", "--execution-id", "ID-REPLAY", "--replay-of-execution-id", "ID-R25"],
                    replay)
            replayed = registry.read("ID-REPLAY", "completed")
            assert replayed["identity_comparison"] == "matched"
            assert replayed["canonical_comparison"]["status"] == "matched"
            assert all("/historical_runs/run=ID-REPLAY/" in output["export"] for output in replayed["outputs"])
            assert replayed["identity_lineage"]["customer_key_assignment_sha256"] == (
                completion["identity_lineage"]["customer_key_assignment_sha256"]
            )
            assert pointer.read_bytes() == live and key_revisions.head() == live_keys
            print("PASS: grouped Customer 360 release, client claim excluded, failure retained prior, exact isolated replay")
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
