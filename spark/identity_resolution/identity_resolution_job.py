"""Spark + GraphFrames identity-resolution job (ADR-003, ADR-010).

Promotes raw Bronze into canonical Silver, then reads canonical clickstream
(Iceberg) and POS loyalty IDs (Parquet), builds the identity graph, runs
GraphFrames connected components, and writes:

- ``silver.identity_resolution`` — one row per customer_id / loyalty_id with
  customer_key / confidence / method (dbt reads this as a source;
  ``int_identity_resolution`` is a thin view over it).
- ``silver.identity_edges`` — the verified loyalty links that merged.
- ``silver.loyalty_link_claims`` — every login that named a loyalty card,
  verified or not (audit).
- ``silver.device_session_associations`` — signed-in intervals per device and
  session instance (attribution only; never graph edges).

POS input is the committed loyalty-id manifest
(``ingestion/batch/extract_pos_loyalty_ids.py``). The job reads only the
files that manifest names. A POS date the manifest does not cover fails the
run before any identity table is written.

The business rules live in ``graph_logic.py`` and are shared with the dbt
seed fixture generator — this job mirrors them in DataFrame/GraphFrames
operations.

Modes: `hourly` (clickstream and identity),
`inventory` (canonical inventory and Kafka coverage, no identity), `all`
(both; local stack only). Airflow submits hourly and inventory through
`orchestration/airflow/plugins/spark_steps.py` and never submits `all`.

Cloud (EMR, on `main`) — hourly from the marketing DAG, inventory from the
warehouse DAG:

    spark-submit \
      --packages org.apache.iceberg:iceberg-spark-runtime-3.4_2.12:1.4.3,graphframes:graphframes:0.8.3-spark3.4-s_2.12,org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1 \
      identity_resolution_job.py --mode hourly \
      --bronze-warehouse s3://<bucket>-bronze/iceberg \
      --silver-warehouse s3://<bucket>-silver/iceberg \
      --pos-loyalty-path s3://<bucket>-bronze/iceberg/bronze/pos_loyalty_ids/ \
      --checkpoint-dir s3://<bucket>-checkpoints/graphframes/

Local (laptop, local-testing-version stack):

    .\\scripts\\local\\run_local_stack.ps1 -Task spark -SparkMode all

    (Docker image retail-analytics/spark-identity:3.4.1; warehouse
     file:///tmp/iceberg via the compose bind-mount.)
"""

from __future__ import annotations

import argparse
import hashlib
import json
import platform
import sys
import time
from dataclasses import asdict, replace
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlparse

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

try:
    from .canonical_events import log_stage, promote_events
    from .consumer_exports import export_entries, new_run_id, publish, publish_release
    from .execution_manifest import ExecutionRegistry
    from .kafka_frontier import (
        PublishedFrontier,
        kafka_client_properties,
        parse_acknowledged_loss,
        read_frontiers,
        read_published_frontier,
        write_inventory_coverage,
    )
    from .pos_loyalty import (
        delivery_sources,
        extract_file_versions,
        local_partition_dates,
        local_path,
        parse_manifest,
        partition_dates_from_names,
        pos_data_path_beside,
        pos_roots_beside,
        require_committed_coverage,
        resolve_files,
        validate_delivery,
    )
    from .replay_inputs import CoverageInputs, isolated_paths, validate_intent
    from .snapshot_lineage import read_snapshot, resolve_snapshot
except ImportError:
    from canonical_events import log_stage, promote_events
    from consumer_exports import export_entries, new_run_id, publish, publish_release
    from execution_manifest import ExecutionRegistry
    from kafka_frontier import (
        PublishedFrontier,
        kafka_client_properties,
        parse_acknowledged_loss,
        read_frontiers,
        read_published_frontier,
        write_inventory_coverage,
    )
    from pos_loyalty import (
        delivery_sources,
        extract_file_versions,
        local_partition_dates,
        local_path,
        parse_manifest,
        partition_dates_from_names,
        pos_data_path_beside,
        pos_roots_beside,
        require_committed_coverage,
        resolve_files,
        validate_delivery,
    )
    from replay_inputs import CoverageInputs, isolated_paths, validate_intent
    from snapshot_lineage import read_snapshot, resolve_snapshot

try:  # package import in tests; script import under spark-submit
    from .graph_logic import (
        CONFIDENCE_ANCHOR,
        CONFIDENCE_CUSTOMER_STANDALONE,
        CONFIDENCE_LOYALTY_MATCH,
        EDGE_VERIFIED_LOYALTY_LINK,
        END_LAST_EVENT,
        END_LOGOUT,
        EVIDENCE_SIGNED_IN_SESSION,
        EVIDENCE_VERIFIED_LOGIN,
        METHOD_COMPONENT_ANCHOR,
        METHOD_CUSTOMER_STANDALONE,
        METHOD_LOYALTY_MATCH,
        METHOD_LOYALTY_MEMBER,
        PREFIX_CUSTOMER,
        PREFIX_LOYALTY,
    )
except ImportError:  # pragma: no cover - spark-submit script mode
    from graph_logic import (
        CONFIDENCE_ANCHOR,
        CONFIDENCE_CUSTOMER_STANDALONE,
        CONFIDENCE_LOYALTY_MATCH,
        EDGE_VERIFIED_LOYALTY_LINK,
        END_LAST_EVENT,
        END_LOGOUT,
        EVIDENCE_SIGNED_IN_SESSION,
        EVIDENCE_VERIFIED_LOGIN,
        METHOD_COMPONENT_ANCHOR,
        METHOD_CUSTOMER_STANDALONE,
        METHOD_LOYALTY_MATCH,
        METHOD_LOYALTY_MEMBER,
        PREFIX_CUSTOMER,
        PREFIX_LOYALTY,
    )

BRONZE_CATALOG = "iceberg_bronze"
SILVER_CATALOG = "iceberg_silver"
OUTPUT_TABLE = f"{SILVER_CATALOG}.silver.identity_resolution"
EDGES_TABLE = f"{SILVER_CATALOG}.silver.identity_edges"
CLAIMS_TABLE = f"{SILVER_CATALOG}.silver.loyalty_link_claims"
ASSOCIATIONS_TABLE = f"{SILVER_CATALOG}.silver.device_session_associations"


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="GraphFrames identity resolution")
    parser.add_argument('--mode', choices=('all', 'hourly', 'inventory'), default='all',
                        help='all: local full run. hourly: clickstream and identity. '
                             'inventory: daily canonical inventory and Kafka coverage')
    parser.add_argument('--canonical-only', action='store_true',
                        help='Build canonical Silver and audit tables; skip identity/POS')
    parser.add_argument('--run-mode', choices=('scheduled', 'replay', 'restate', 'full_rebuild'),
                        default='scheduled')
    parser.add_argument('--execution-id', help='Unique attempt ID; an already registered ID cannot run again')
    parser.add_argument('--logical-run-id', help='Scheduler run key shared by separate attempts')
    parser.add_argument('--logical-date', help='Original logical processing date in YYYY-MM-DD')
    parser.add_argument('--git-sha', help='Deployment Git revision, if known')
    parser.add_argument('--replay-of-execution-id', default='')
    parser.add_argument('--business-date-from', default='')
    parser.add_argument('--business-date-to', default='')
    parser.add_argument('--execution-registry', help='Defaults to <silver-warehouse>/execution_registry')
    parser.add_argument('--retain-input-days', type=int,
                        help='Override the snapshot tag window (zero disables tags)')
    for stream in ('inventory', 'clickstream'):
        selector = parser.add_mutually_exclusive_group()
        selector.add_argument(f'--{stream}-snapshot-id', type=int)
        selector.add_argument(f'--{stream}-snapshot-ref')
    for layer in ('bronze', 'silver'):
        parser.add_argument(f'--{layer}-catalog-type', choices=('hadoop', 'glue'), default='hadoop')
        parser.add_argument(f'--{layer}-glue-id', help='Optional Glue catalog account ID')
    parser.add_argument('--kafka-bootstrap-servers',
                        help='Kafka brokers for the inventory coverage frontier (required for all and inventory)')
    parser.add_argument('--kafka-security-protocol', default='PLAINTEXT',
                        help='PLAINTEXT (local Docker) or SASL_SSL (MSK)')
    parser.add_argument('--kafka-sasl-mechanism', default='AWS_MSK_IAM',
                        help='SASL mechanism when --kafka-security-protocol is SASL_SSL')
    parser.add_argument('--acknowledge-kafka-loss', default='',
                        help='Comma-separated inventory partitions whose offsets expired from Kafka '
                             'before Bronze captured them; this run accepts the loss')
    parser.add_argument('--inventory-topic', default='inventory.events.v1',
                        help='Inventory topic (ingestion/kafka/topics.py TOPIC_INVENTORY)')
    parser.add_argument('--inventory-partitions', type=int, default=12,
                        help='Expected inventory partitions (PARTITIONS_BY_TOPIC)')
    parser.add_argument('--inventory-watermark-seconds', type=int, default=60,
                        help='Flink watermark delay used to age the cutoff')
    parser.add_argument('--inventory-lateness-seconds', type=int, default=3600,
                        help='How long an event_time may precede its Kafka arrival')
    parser.add_argument('--inventory-bronze-catchup-seconds', type=int, default=45,
                        help='Allow a Bronze checkpoint to commit after sampling Kafka offsets')
    parser.add_argument("--bronze-warehouse", required=True,
                        help="Iceberg Hadoop catalog warehouse holding bronze.*_records")
    parser.add_argument("--silver-warehouse", required=True,
                        help="Iceberg Hadoop catalog warehouse for silver.identity_* output")
    parser.add_argument("--pos-loyalty-path",
                        help="Committed POS loyalty extract root (manifest plus run directories)")
    parser.add_argument("--checkpoint-dir", default="/tmp/graphframes-checkpoints",
                        help="GraphFrames checkpoint dir (S3 on EMR, local path otherwise)")
    parser.add_argument(
        "--consumer-parquet-root",
        default=None,
        help=(
            "Snapshot-safe plain-Parquet export root used by Spectrum/DuckDB. "
            "Defaults to <silver-warehouse>/consumer_current."
        ),
    )
    parser.add_argument("--master", default=None,
                        help="Spark master override (default: yarn on EMR, local[*] with --local)")
    parser.add_argument("--local", action="store_true",
                        help="Laptop mode: local[*] master, file:// warehouses")
    return parser.parse_args()


def _build_session(args: argparse.Namespace) -> SparkSession:
    builder = (
        SparkSession.builder.appName("identity-resolution-graphframes")
        .config(f"spark.sql.catalog.{BRONZE_CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{BRONZE_CATALOG}.warehouse", args.bronze_warehouse)
        .config(f"spark.sql.catalog.{SILVER_CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{SILVER_CATALOG}.warehouse", args.silver_warehouse)
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    )
    for catalog, layer in ((BRONZE_CATALOG, "bronze"), (SILVER_CATALOG, "silver")):
        prefix = f"spark.sql.catalog.{catalog}"
        if getattr(args, f"{layer}_catalog_type") == "glue":
            builder = builder.config(f"{prefix}.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
            builder = builder.config(f"{prefix}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
            glue_id = getattr(args, f"{layer}_glue_id")
            if glue_id:
                builder = builder.config(f"{prefix}.glue.id", glue_id)
        else:
            builder = builder.config(f"{prefix}.type", "hadoop")
    if args.local:
        builder = builder.master(args.master or "local[*]")
    elif args.master:
        builder = builder.master(args.master)
    spark = builder.getOrCreate()
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    spark.sparkContext.setCheckpointDir(args.checkpoint_dir)
    return spark


def _clean(value: Column) -> Column:
    """Spark expression matching graph_logic.normalize_identifier."""
    trimmed = F.trim(value.cast("string"))
    return F.when(F.length(trimmed) > 0, trimmed)


def _signed_in_v13(clickstream: DataFrame) -> DataFrame:
    """Signed-in v1.3 events: client, session instance and account all present."""
    return (
        clickstream.select(
            F.col("event_id"),
            F.col("event_type"),
            F.col("event_time"),
            F.col("properties"),
            _clean(F.col("client_id")).alias("client_id"),
            _clean(F.col("session_instance_id")).alias("session_instance_id"),
            _clean(F.col("customer_id")).alias("customer_id"),
        )
        .filter(
            F.col("client_id").isNotNull()
            & F.col("session_instance_id").isNotNull()
            & F.col("customer_id").isNotNull()
        )
    )


def loyalty_claims(clickstream: DataFrame) -> DataFrame:
    """Mirror of graph_logic.loyalty_claims."""
    return (
        _signed_in_v13(clickstream)
        .filter(F.col("event_type") == "login")
        .withColumn("loyalty_id", _clean(F.get_json_object("properties", "$.loyalty_id")))
        .filter(F.col("loyalty_id").isNotNull())
        .select(
            "event_id",
            "event_time",
            "client_id",
            "session_instance_id",
            "customer_id",
            "loyalty_id",
            # from_json, not get_json_object: the string "true" is not verification.
            F.coalesce(
                F.from_json("properties", "loyalty_link_verified boolean").getField("loyalty_link_verified"),
                F.lit(False),
            ).alias("is_verified"),
        )
    )


def build_edges(claims: DataFrame) -> DataFrame:
    """Mirror of graph_logic.build_edges: one edge per verified (loyalty, account)."""
    return (
        claims.filter(F.col("is_verified"))
        .groupBy("loyalty_id", "customer_id")
        .agg(
            F.min("event_time").alias("first_verified_at"),
            F.max("event_time").alias("last_verified_at"),
            F.min(F.struct("event_time", "event_id")).getField("event_id").alias("evidence_event_id"),
        )
        .select(
            F.concat(F.lit(PREFIX_LOYALTY), F.col("loyalty_id")).alias("src"),
            F.concat(F.lit(PREFIX_CUSTOMER), F.col("customer_id")).alias("dst"),
            F.lit(EDGE_VERIFIED_LOYALTY_LINK).alias("edge_type"),
            "first_verified_at",
            "last_verified_at",
            "evidence_event_id",
        )
    )


def build_vertices(clickstream: DataFrame, pos: DataFrame, edges: DataFrame) -> DataFrame:
    """POS loyalty IDs, verified-link loyalty IDs and clickstream accounts."""
    pos_loyalty = (
        pos.select(_clean(F.col("loyalty_id")).alias("loyalty_id"))
        .filter(F.col("loyalty_id").isNotNull())
        .select(F.concat(F.lit(PREFIX_LOYALTY), F.col("loyalty_id")).alias("node"))
    )
    linked_loyalty = edges.select(F.col("src").alias("node"))
    customers = (
        clickstream.select(_clean(F.col("customer_id")).alias("customer_id"))
        .filter(F.col("customer_id").isNotNull())
        .select(F.concat(F.lit(PREFIX_CUSTOMER), F.col("customer_id")).alias("node"))
    )
    return pos_loyalty.unionByName(linked_loyalty).unionByName(customers).distinct()


def device_session_associations(clickstream: DataFrame) -> DataFrame:
    """Mirror of graph_logic.device_session_associations."""
    signed_in = _signed_in_v13(clickstream)
    keys = ["client_id", "session_instance_id", "customer_id"]
    intervals = signed_in.groupBy(*keys).agg(
        F.min("event_time").alias("valid_from"),
        F.max("event_time").alias("last_event_at"),
        F.max(F.when(F.col("event_type") == "logout", F.col("event_time"))).alias("logout_at"),
        F.max((F.col("event_type") == "login").cast("int")).alias("has_login"),
        F.count(F.lit(1)).alias("event_count"),
    )
    accounts = signed_in.groupBy("client_id", "session_instance_id").agg(
        F.countDistinct("customer_id").alias("accounts_in_instance")
    )
    return (
        intervals.join(accounts, ["client_id", "session_instance_id"])
        .select(
            *keys,
            "valid_from",
            F.coalesce("logout_at", "last_event_at").alias("valid_to"),
            F.when(F.col("logout_at").isNotNull(), F.lit(END_LOGOUT))
            .otherwise(F.lit(END_LAST_EVENT)).alias("end_reason"),
            F.when(F.col("has_login") == 1, F.lit(EVIDENCE_VERIFIED_LOGIN))
            .otherwise(F.lit(EVIDENCE_SIGNED_IN_SESSION)).alias("evidence"),
            "event_count",
            (F.col("accounts_in_instance") > 1).alias("is_ambiguous"),
        )
    )


def _consumer_root(args: argparse.Namespace) -> str:
    root = args.consumer_parquet_root or (
        args.silver_warehouse.rstrip("/") + "/consumer_current"
    )
    parsed = urlparse(root)
    if parsed.scheme and parsed.scheme not in {"file", "s3", "s3a"}:
        raise ValueError(f"Unsupported consumer Parquet URI scheme: {parsed.scheme}")
    return root.rstrip("/")


def write_consumer_exports(
    resolution: DataFrame,
    edges: DataFrame,
    claims: DataFrame,
    associations: DataFrame,
    root: str,
    run_id: str | None = None,
) -> None:
    """Publish the identity outputs as snapshot-safe exports (consumer_exports)."""
    run_id = run_id or new_run_id()
    publish(resolution, root, "identity_resolution", run_id)
    publish(edges, root, "identity_edges", run_id)
    publish(claims, root, "loyalty_link_claims", run_id)
    publish(associations, root, "device_session_associations", run_id)


def _customer_key(node: Column) -> Column:
    """Spark form of graph_logic.customer_key."""
    digest = F.conv(F.md5(node).substr(1, 8), 16, 10).cast("bigint")
    return F.abs(F.pmod(digest, F.lit(100_000_000))) + 1


def assign_resolution(spark: SparkSession, vertices: DataFrame, edges: DataFrame) -> DataFrame:
    """GraphFrames connected components + confidence/method assignment.

    Mirrors graph_logic.assign_resolution: component representative is the
    min node by priority (loyalty < customer), customer_key is the
    deterministic md5 formula shared with dbt's generate_customer_key.
    """
    from graphframes import GraphFrame

    graph = GraphFrame(vertices.select(F.col("node").alias("id")), edges.select("src", "dst"))
    components = graph.connectedComponents().withColumnRenamed("id", "node")

    sort_keyed = components.withColumn(
        "sort_key",
        F.when(F.col("node").startswith(PREFIX_LOYALTY), F.concat(F.lit("1:"), F.col("node")))
        .when(F.col("node").startswith(PREFIX_CUSTOMER), F.concat(F.lit("2:"), F.col("node")))
        .otherwise(F.concat(F.lit("9:"), F.col("node"))),
    )
    reps = sort_keyed.groupBy("component").agg(F.min("sort_key").alias("rep_sort_key"))
    resolved = (
        sort_keyed.join(reps, "component")
        .withColumn("component_rep_node", F.expr("substring(rep_sort_key, 3)"))
        .withColumn(
            "component_rep_type",
            F.when(F.col("rep_sort_key").startswith("1:"), F.lit("loyalty_id"))
            .otherwise(F.lit("customer_id")),
        )
        .withColumn(
            "identifier_type",
            F.when(F.col("node").startswith(PREFIX_LOYALTY), F.lit("loyalty_id"))
            .otherwise(F.lit("customer_id")),
        )
        .withColumn("identifier_value", F.expr("substring(node, instr(node, ':') + 1)"))
    )

    is_loyalty = F.col("identifier_type") == "loyalty_id"
    rep_is_loyalty = F.col("component_rep_type") == "loyalty_id"
    return (
        resolved
        .withColumn("customer_key", _customer_key(F.col("component_rep_node")))
        .withColumn(
            "confidence_score",
            F.when(is_loyalty, F.lit(CONFIDENCE_ANCHOR))
            .when(rep_is_loyalty, F.lit(CONFIDENCE_LOYALTY_MATCH))
            .otherwise(F.lit(CONFIDENCE_CUSTOMER_STANDALONE))
            .cast("decimal(5,4)"),
        )
        .withColumn(
            "resolution_method",
            F.when(is_loyalty & (F.col("node") == F.col("component_rep_node")), F.lit(METHOD_COMPONENT_ANCHOR))
            .when(is_loyalty, F.lit(METHOD_LOYALTY_MEMBER))
            .when(rep_is_loyalty, F.lit(METHOD_LOYALTY_MATCH))
            .otherwise(F.lit(METHOD_CUSTOMER_STANDALONE)),
        )
        .withColumn("computed_at", F.current_timestamp())
        .select(
            "identifier_type",
            "identifier_value",
            "customer_key",
            "confidence_score",
            "resolution_method",
            "component_rep_node",
            "component_rep_type",
            "computed_at",
        )
    )


def _streams_for(mode: str) -> tuple[str, ...]:
    if mode == 'hourly':
        return ('clickstream',)
    if mode == 'inventory':
        return ('inventory',)
    return ('clickstream', 'inventory')


def _previous_cutoff(spark: SparkSession, root: str) -> PublishedFrontier | None:
    """Read only the frontier reconciled with committed Gold by the runner."""
    published = read_published_frontier(spark, root)
    if published is None:
        print('inventory frontier: first publish, checking coverage from offset zero', flush=True)
    else:
        print(f'inventory frontier: published run {published.run_id}, cutoff '
              f'{published.closed_hour_exclusive}', flush=True)
    return published


def _hadoop_path(spark: SparkSession, uri: str):
    return spark._jvm.org.apache.hadoop.fs.Path(uri)


def _hadoop_fs(spark: SparkSession, uri: str):
    path = _hadoop_path(spark, uri)
    return path, path.getFileSystem(spark._jsc.hadoopConfiguration())


def _hadoop_partition_dates(spark: SparkSession, uri: str) -> set[str]:
    path, fs = _hadoop_fs(spark, uri)
    if not fs.exists(path):
        return set()
    names = [
        status.getPath().getName()
        for status in fs.listStatus(path)
        if status.isDirectory()
    ]
    return partition_dates_from_names(names)


def _partition_dates(spark: SparkSession, uri: str) -> set[str]:
    local = local_partition_dates(uri)
    if local is not None:
        return local
    return _hadoop_partition_dates(spark, uri)


def _hadoop_text(spark: SparkSession, uri: str) -> str | None:
    path, fs = _hadoop_fs(spark, uri)
    if not fs.exists(path):
        return None
    rows = spark.sparkContext.wholeTextFiles(uri).collect()
    if not rows:
        return None
    return rows[0][1]


def _read_manifest(spark: SparkSession, loyalty_path: str) -> dict | None:
    uri = loyalty_path.rstrip("/\\") + "/manifest"
    local = local_path(uri)
    if local is not None:
        if not local.is_file():
            return None
        return parse_manifest(json.loads(local.read_text(encoding="utf-8")))
    text = _hadoop_text(spark, uri)
    if text is None:
        return None
    return parse_manifest(json.loads(text))


def pin_loyalty(spark: SparkSession, loyalty_path: str, historical: dict | None = None) -> tuple[list[str], dict]:
    """Validate current delivery, or verify historical extract object versions."""
    manifest = parse_manifest(historical) if historical is not None else _read_manifest(spark, loyalty_path)
    if historical is None:
        pos_path = pos_data_path_beside(loyalty_path)
        if pos_path:
            require_committed_coverage(_partition_dates(spark, pos_path), manifest)
            validate_delivery(manifest, delivery_sources(*pos_roots_beside(loyalty_path)))
        elif manifest is None:
            raise ValueError(f"loyalty extract has no committed manifest: {loyalty_path}")
    if manifest is None:
        manifest = {"run_id": "empty", "dates": [], "files": []}
    versions = extract_file_versions(loyalty_path, manifest)
    if historical is not None and historical.get("pinned_file_versions") != versions:
        raise ValueError("Historical loyalty extract files no longer match their pinned versions")
    paths = resolve_files(loyalty_path, manifest)
    through = max(manifest["dates"], default=None)
    expected_day = datetime.now(timezone.utc).date() - timedelta(days=1)
    stale = through is not None and date.fromisoformat(through) < expected_day
    print(json.dumps({
        "stage": "pos_loyalty_input",
        "status": "complete_stale" if stale else "complete",
        "run_id": manifest["run_id"],
        "coverage_through": through,
        "file_count": len(paths),
    }), flush=True)
    return paths, {**manifest, "pinned_file_versions": versions}


def _file_bytes(spark: SparkSession, uri: str) -> int:
    local = local_path(uri)
    if local is not None:
        return local.stat().st_size if local.is_file() else 0
    path, fs = _hadoop_fs(spark, uri)
    return int(fs.getFileStatus(path).getLen())


def _loyalty_frame(spark: SparkSession, paths: list[str]) -> tuple[DataFrame, int]:
    nbytes = sum(_file_bytes(spark, path) for path in paths)
    if not paths:
        return spark.createDataFrame([], schema="loyalty_id string"), 0
    return spark.read.parquet(*paths), nbytes


def _sample_coverage(spark: SparkSession, args: argparse.Namespace) -> CoverageInputs:
    if not args.kafka_bootstrap_servers:
        raise ValueError('--kafka-bootstrap-servers is required when inventory coverage is written')
    if args.inventory_bronze_catchup_seconds < 0:
        raise ValueError('--inventory-bronze-catchup-seconds must be nonnegative')
    started = datetime.now(timezone.utc)
    previous = _previous_cutoff(spark, _consumer_root(args))
    client_properties = kafka_client_properties(args.kafka_security_protocol, args.kafka_sasl_mechanism)
    frontiers = read_frontiers(
        spark, args.kafka_bootstrap_servers, args.inventory_topic, args.inventory_partitions, client_properties
    )
    previous_ends = previous.end_offsets if previous else {}
    if args.inventory_bronze_catchup_seconds and any(
        frontier.sampled_end_offset is not None
        and frontier.sampled_end_offset > previous_ends.get(partition, 0)
        for partition, frontier in frontiers.items()
    ):
        print(f'inventory frontier: allowing {args.inventory_bronze_catchup_seconds}s for Bronze checkpoint commits',
              flush=True)
        time.sleep(args.inventory_bronze_catchup_seconds)
    return CoverageInputs(
        frontiers, previous, started, args.inventory_topic, args.inventory_partitions,
        args.inventory_watermark_seconds, args.inventory_lateness_seconds,
        parse_acknowledged_loss(args.acknowledge_kafka_loss, args.inventory_partitions),
    )


def _select_raw(spark, args, stream, recorded):
    source = f'{BRONZE_CATALOG}.bronze.{stream}_records'
    snapshot_id = getattr(args, f'{stream}_snapshot_id')
    snapshot_ref = getattr(args, f'{stream}_snapshot_ref')
    if recorded is None:
        return resolve_snapshot(spark, source, snapshot_id, snapshot_ref)
    if recorded["dataset_fqn"] != source or recorded["version_type"] != "ICEBERG_SNAPSHOT":
        raise ValueError(f'Original attempt did not record the expected {source} input')
    original_id = int(recorded["version_id"]) if recorded["version_id"] is not None else None
    if snapshot_ref or (snapshot_id is not None and snapshot_id != original_id):
        raise ValueError(f'Replay selector conflicts with the original {stream} input')
    pinned = resolve_snapshot(spark, source, original_id)
    if pinned.dataset_identity != recorded["dataset_identity"]:
        raise ValueError(f'{source} has been replaced; its Iceberg UUID does not match the recorded input')
    if original_id is None:
        # A table with no snapshot at the time supplied the empty input; do not
        # turn today's head into that historical input.
        original_pin = recorded["snapshot"]
        pinned = replace(pinned, snapshot_id=None, snapshot_committed_at=None,
                         metadata_location=original_pin["metadata_location"])
    return pinned


def _runtime_evidence(spark: SparkSession, git_sha: str | None) -> dict:
    digests = {Path(__file__).name: hashlib.sha256(Path(__file__).read_bytes()).hexdigest()}
    for name in ('canonical_events', 'event_contract', 'graph_logic', 'kafka_frontier',
                 'snapshot_lineage', 'pos_loyalty', 'replay_inputs', 'execution_manifest', 'consumer_exports'):
        module = sys.modules.get(f'{__package__}.{name}') or sys.modules.get(name)
        if module is not None and getattr(module, '__file__', None):
            digests[name + '.py'] = hashlib.sha256(Path(module.__file__).read_bytes()).hexdigest()
    return {"git_sha": git_sha, "spark": spark.version, "python": platform.python_version(),
            "java": spark._jvm.java.lang.System.getProperty("java.version"),
            "iceberg": spark._jvm.org.apache.iceberg.IcebergBuild.version(), "code_sha256": digests,
            "event_contract_sha256": digests.get("event_contract.py")}


def _retain_days(args, stream) -> int:
    if args.retain_input_days is not None:
        return args.retain_input_days
    if args.bronze_catalog_type == "glue" or local_path(args.bronze_warehouse) is not None:
        return 90 if stream == "inventory" and args.run_mode == "scheduled" else 7
    return 0


def _compare_canonical(spark, events, original_completion) -> dict:
    from pyspark.errors import AnalysisException

    if original_completion is None:
        return {"status": "no_original_completion"}
    original = {item["name"]: item["files"] for item in original_completion["outputs"]}
    counts = {}
    unavailable = []
    for stream, current in events.items():
        files = original.get(f"{stream}_events")
        if not files:
            raise ValueError(f"Original attempt did not record the canonical {stream} export files")
        try:
            prior = spark.read.parquet(*(entry["url"] for entry in files)).select(*current.columns)
        except AnalysisException as exc:
            if exc.getErrorClass() != "PATH_NOT_FOUND":
                raise
            unavailable.append(stream)
            continue
        counts[stream] = {
            "removed_rows": prior.exceptAll(current).count(),
            "added_rows": current.exceptAll(prior).count(),
        }
    differs = any(any(delta.values()) for delta in counts.values())
    status = "different" if differs else ("original_exports_missing" if unavailable else "matched")
    return {"status": status, "canonical": counts, **({"unavailable_streams": unavailable} if unavailable else {})}


def _record_restatement_impact(events, args, root: str, run_id: str) -> dict:
    impact = {}
    for stream, current in events.items():
        affected = current.where(F.col("event_date").between(args.business_date_from, args.business_date_to))
        keys = ["store_id", "product_id"] if stream == "inventory" else ["session_instance_id"]
        rows = affected.groupBy(*keys).agg(
            F.min("event_date").alias("recalculate_from_business_date"),
            F.max("event_date").alias("last_in_range_business_date"),
            F.count("*").alias("in_range_event_count"),
        )
        uri = f"{root.rstrip('/')}/restate_impact/{stream}"
        rows.withColumn("execution_id", F.lit(run_id)).write.mode("errorifexists").parquet(uri)
        impact[stream] = {"export": uri, "entity_keys": keys}
    return impact


def _run(spark, args, run_id, registry, original, streams, run_identity, loyalty_files, loyalty_manifest,
         original_completion=None) -> None:
    original_roles = {item["input_role"]: item for item in original["inputs"]} if original else {}
    coverage = None
    if 'inventory' in streams:
        if original and original["coverage_inputs"] is not None:
            coverage = CoverageInputs.from_document(original["coverage_inputs"])
        elif args.run_mode == 'scheduled':
            coverage = _sample_coverage(spark, args)
    pins = {
        stream: _select_raw(spark, args, stream, original_roles[f'raw_{stream}'] if original else None)
        for stream in streams
    }
    now = datetime.now(timezone.utc)
    inputs = []
    for stream, pin in pins.items():
        days = _retain_days(args, stream)
        retained = days > 0 and pin.snapshot_id is not None
        inputs.append({
            "input_role": f"raw_{stream}", "dataset_fqn": pin.table_fqn, "dataset_identity": pin.dataset_identity,
            "version_type": "ICEBERG_SNAPSHOT",
            "version_id": str(pin.snapshot_id) if pin.snapshot_id is not None else None,
            "snapshot_committed_at": pin.snapshot_committed_at, "pinned_at": pin.pinned_at,
            "retention_until": (now + timedelta(days=days)).isoformat() if retained else None,
            "snapshot_ref": "gra_" + hashlib.sha256(run_id.encode()).hexdigest() if retained else None,
            "snapshot": asdict(pin),
        })
    if loyalty_manifest is not None:
        inputs.append({
            "input_role": "loyalty_evidence", "dataset_fqn": "bronze.pos_loyalty_ids",
            "dataset_identity": args.pos_loyalty_path, "version_type": "PARQUET_MANIFEST",
            "version_id": loyalty_manifest["run_id"], "snapshot_committed_at": loyalty_manifest.get("published_at"),
            "pinned_at": args.loyalty_pinned_at, "retention_until": None, "manifest": loyalty_manifest,
        })
    runtime = _runtime_evidence(spark, args.git_sha)
    registry.write(run_id, "inputs", {
        "schema_version": 1, "execution_id": run_id, "run_mode": args.run_mode, "spark_mode": args.mode,
        "logical_run_id": args.logical_run_id or run_id,
        "logical_date": original["logical_date"] if original else args.logical_date,
        "replay_of_execution_id": args.replay_of_execution_id or None,
        "business_date_from": args.business_date_from or None, "business_date_to": args.business_date_to or None,
        "canonical_only": args.canonical_only, "inputs": inputs, "runtime": runtime,
        "coverage_inputs": coverage.document() if coverage else None,
        "output_root": _consumer_root(args), "silver_warehouse": args.silver_warehouse,
        "historical_warehouse_references": "not_pinned",
    })
    for stream, input_row in zip(pins, inputs):
        if ref := input_row["snapshot_ref"]:
            spark.sql(f"ALTER TABLE {input_row['dataset_fqn']} CREATE TAG {ref} "
                      f"AS OF VERSION {pins[stream].snapshot_id} RETAIN {_retain_days(args, stream)} DAYS")
    root = _consumer_root(args)
    events = promote_events(
        spark, BRONZE_CATALOG, SILVER_CATALOG, root, run_id, streams=streams, pins=pins,
    )
    names = [f'{stream}_{suffix}' for stream in streams for suffix in ('events', 'quarantine', 'duplicates')]
    cutoff = None
    if 'inventory' in streams:
        names.append('inventory_offset_gaps')
    if coverage:
        cutoff = write_inventory_coverage(
            spark,
            raw=read_snapshot(spark, pins['inventory']),
            snapshot_id=pins['inventory'].snapshot_id,
            frontiers=coverage.frontiers,
            topic=coverage.topic,
            expected_partitions=coverage.expected_partitions,
            watermark_seconds=coverage.watermark_seconds,
            lateness_seconds=coverage.lateness_seconds,
            run_started=coverage.run_started,
            run_id=run_id,
            silver_catalog=SILVER_CATALOG,
            root=root,
            previous=coverage.previous,
            acknowledged_loss=coverage.acknowledged_loss,
        )
        names.extend(('inventory_partition_coverage', 'inventory_cutoff'))
    original_cutoff = original_completion.get("inventory_cutoff") if original_completion else None
    coverage_matches = None
    if original_cutoff is not None:
        original_values = {key: value for key, value in original_cutoff.items() if key != "inventory_run_id"}
        coverage_matches = cutoff is not None and all(cutoff.get(k) == v for k, v in original_values.items())
        if not coverage_matches:
            raise RuntimeError("Historical coverage diverged from the original cutoff; isolated outputs are unaudited")
    comparison = _compare_canonical(spark, events, original_completion) if original else None
    impact = _record_restatement_impact(events, args, root, run_id) if args.run_mode == "restate" else None
    if run_identity:
        started = time.perf_counter()
        clickstream = events['clickstream']
        pos, pos_bytes = _loyalty_frame(spark, loyalty_files)
        claims = loyalty_claims(clickstream)
        edges = build_edges(claims)
        vertices = build_vertices(clickstream, pos, edges)
        resolution = assign_resolution(spark, vertices, edges)
        associations = device_session_associations(clickstream)
        identity = ((OUTPUT_TABLE, resolution), (EDGES_TABLE, edges),
                    (CLAIMS_TABLE, claims), (ASSOCIATIONS_TABLE, associations))
        for table, frame in identity:
            frame.writeTo(table).using("iceberg").createOrReplace()
            names.append(table.rsplit('.', 1)[1])
        write_consumer_exports(resolution, edges, claims, associations, root, run_id)
        log_stage("identity", started, input_bytes=pos_bytes)
    outputs = []
    for name in names:
        export = f"{root.rstrip('/')}/{name}/run={run_id}"
        outputs.append({
            "name": name, "export": export, "files": export_entries(spark, export),
            "iceberg": asdict(resolve_snapshot(spark, f"{SILVER_CATALOG}.silver.{name}")),
        })
    registry.write(run_id, "completed", {
        "schema_version": 1, "execution_id": run_id, "completed_at": datetime.now(timezone.utc).isoformat(),
        "validation": "spark_reconciled", "publication": "not_a_gold_receipt",
        "inventory_cutoff": cutoff, "original_coverage_matches": coverage_matches,
        "canonical_comparison": comparison, "restatement_impact": impact,
        "outputs": outputs, "run_mode": args.run_mode,
    })
    if "inventory" in streams:
        publish_release(spark, root, "inventory", run_id,
                        [item for item in outputs if item["name"].startswith("inventory_")])
    if run_identity:
        publish_release(spark, root, "clickstream", run_id,
                        [item for item in outputs if not item["name"].startswith("inventory_")])


def main() -> None:
    args = _parse_args()
    run_id = args.execution_id or new_run_id()
    ExecutionRegistry.key(run_id, "inputs")
    validate_intent(args.run_mode, args.replay_of_execution_id, args.business_date_from, args.business_date_to)
    if args.run_mode == "restate":
        args.business_date_from = date.fromisoformat(args.business_date_from).isoformat()
        args.business_date_to = date.fromisoformat(args.business_date_to).isoformat()
    args.logical_date = date.fromisoformat(args.logical_date).isoformat() if args.logical_date else \
        datetime.now(timezone.utc).date().isoformat()
    registry = ExecutionRegistry(args.execution_registry or f"{args.silver_warehouse.rstrip('/')}/execution_registry")
    original = registry.read(args.replay_of_execution_id, "inputs") if args.run_mode == "replay" else None
    original_completion = registry.completed(args.replay_of_execution_id) if original else None
    if original:
        args.mode, args.canonical_only = original["spark_mode"], original["canonical_only"]
    streams = _streams_for(args.mode)
    for stream in ('clickstream', 'inventory'):
        selected = getattr(args, f'{stream}_snapshot_id') is not None or getattr(args, f'{stream}_snapshot_ref')
        if selected and (stream not in streams or args.run_mode in {'scheduled', 'restate'}):
            raise ValueError("Explicit snapshot selectors are for replay and isolated rebuilds only")
    if args.retain_input_days is not None and args.retain_input_days < 0:
        raise ValueError("--retain-input-days must be nonnegative")
    if args.bronze_catalog_type == "hadoop" and local_path(args.bronze_warehouse) is None and args.retain_input_days:
        raise ValueError("Do not tag a remote HadoopCatalog without a coordinated commit protocol")
    if args.run_mode != "scheduled":
        if local_path(args.silver_warehouse) is None:
            raise ValueError("Historical attempts currently require a separate local filesystem output warehouse")
        # Do not honor output overrides: they could point at a live root.
        args.silver_warehouse, args.consumer_parquet_root, args.checkpoint_dir = isolated_paths(
            args.silver_warehouse, run_id
        )
        args.silver_catalog_type = "hadoop"
    run_identity = 'clickstream' in streams and not args.canonical_only
    evidence = next((row for row in original["inputs"] if row["input_role"] == "loyalty_evidence"), None) \
        if original else None
    if run_identity and original:
        if evidence is None:
            raise ValueError("Original attempt has no recorded POS loyalty evidence")
        args.pos_loyalty_path = evidence["dataset_identity"]
    if run_identity and not args.pos_loyalty_path:
        raise ValueError('--pos-loyalty-path is required unless --canonical-only or --mode inventory is set')
    spark = _build_session(args)
    try:
        if args.run_mode != "scheduled":
            master = spark.sparkContext.master
            if master != "local" and not master.startswith("local["):
                raise ValueError("Historical outputs require a local Spark master and a shared local filesystem")
        args.loyalty_pinned_at = datetime.now(timezone.utc).isoformat()
        loyalty_files, loyalty_manifest = pin_loyalty(spark, args.pos_loyalty_path,
                                                    evidence["manifest"] if evidence else None) \
            if run_identity else ([], None)
        _run(
            spark, args, run_id, registry, original, streams, run_identity, loyalty_files, loyalty_manifest,
            original_completion,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
