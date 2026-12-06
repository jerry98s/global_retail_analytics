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
import json
import time
from datetime import datetime, timezone
from urllib.parse import urlparse

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

try:
    from .canonical_events import log_stage, promote_events
    from .consumer_exports import new_run_id, publish
    from .kafka_frontier import (
        kafka_client_properties,
        parse_acknowledged_loss,
        proven_end_offsets,
        read_published_frontier,
        write_inventory_coverage,
    )
    from .pos_loyalty import (
        delivery_sources,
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
except ImportError:
    from canonical_events import log_stage, promote_events
    from consumer_exports import new_run_id, publish
    from kafka_frontier import (
        kafka_client_properties,
        parse_acknowledged_loss,
        proven_end_offsets,
        read_published_frontier,
        write_inventory_coverage,
    )
    from pos_loyalty import (
        delivery_sources,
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
                        help='Replay Bronze into canonical Silver and audit tables; skip identity/POS')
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
        .config(f"spark.sql.catalog.{BRONZE_CATALOG}.type", "hadoop")
        .config(f"spark.sql.catalog.{BRONZE_CATALOG}.warehouse", args.bronze_warehouse)
        .config(f"spark.sql.catalog.{SILVER_CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{SILVER_CATALOG}.type", "hadoop")
        .config(f"spark.sql.catalog.{SILVER_CATALOG}.warehouse", args.silver_warehouse)
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    )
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


def _previous_cutoff(spark: SparkSession, root: str) -> tuple[str | None, int | None, dict[int, int]]:
    """Run id, cutoff and proven end offsets of the last published inventory run.

    The finance DAG promotes a run's frontier only after its WAP publish, so an
    audited-but-unpublished run is never the starting point. A lake whose last
    publish predates the frontier file falls back to the Silver cutoff once.
    """
    published = read_published_frontier(spark, root)
    if published is not None:
        print(f'inventory frontier: published run {published[0]}, cutoff {published[1]}', flush=True)
        return published
    print('inventory frontier: no published frontier, starting from the Silver cutoff', flush=True)
    cutoff_table = f'{SILVER_CATALOG}.silver.inventory_cutoff'
    coverage_table = f'{SILVER_CATALOG}.silver.inventory_partition_coverage'
    if not spark.catalog.tableExists(cutoff_table):
        return None, None, {}
    cutoff_columns = {field.name for field in spark.table(cutoff_table).schema.fields}
    if 'closed_hour_exclusive' not in cutoff_columns:
        return None, None, {}
    row = spark.table(cutoff_table).orderBy(F.desc('closed_hour_exclusive')).first()
    closed = None if row is None or row.closed_hour_exclusive is None else int(row.closed_hour_exclusive)
    ends: dict[int, int] = {}
    if spark.catalog.tableExists(coverage_table):
        coverage_columns = {field.name for field in spark.table(coverage_table).schema.fields}
        if {'required_start_offset', 'required_end_offset'} <= coverage_columns:
            rows = [item.asDict() for item in spark.table(coverage_table).collect()]
            ends = proven_end_offsets(rows)
    return None, closed, ends


def _pinned_inventory(spark: SparkSession, snapshot_id: int | None):
    source = f'{BRONZE_CATALOG}.bronze.inventory_records'
    if snapshot_id is None:
        return spark.table(source).limit(0)
    return spark.read.option('snapshot-id', str(snapshot_id)).table(source)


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


def pin_loyalty(spark: SparkSession, loyalty_path: str) -> list[str]:
    """Files committed by the current manifest.

    Called before the job writes anything. A POS date the manifest does not
    cover raises, so the previous identity tables stay as they are.
    """
    manifest = _read_manifest(spark, loyalty_path)
    pos_path = pos_data_path_beside(loyalty_path)
    if pos_path:
        require_committed_coverage(_partition_dates(spark, pos_path), manifest)
        validate_delivery(manifest, delivery_sources(*pos_roots_beside(loyalty_path)))
    elif manifest is None:
        raise ValueError(f"loyalty extract has no committed manifest: {loyalty_path}")
    if manifest is None:
        return []
    return resolve_files(loyalty_path, manifest)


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


def main() -> None:
    args = _parse_args()
    spark = _build_session(args)
    streams = _streams_for(args.mode)
    run_identity = 'clickstream' in streams and not args.canonical_only

    if run_identity and not args.pos_loyalty_path:
        raise ValueError('--pos-loyalty-path is required unless --canonical-only or --mode inventory is set')
    if 'inventory' in streams and not args.kafka_bootstrap_servers:
        raise ValueError('--kafka-bootstrap-servers is required when inventory coverage is written')
    client_properties = kafka_client_properties(args.kafka_security_protocol, args.kafka_sasl_mechanism)
    acknowledged_loss = parse_acknowledged_loss(args.acknowledge_kafka_loss, args.inventory_partitions)
    # Pin the loyalty manifest before any write. A gap fails this run and
    # leaves the previous identity tables in place.
    loyalty_files = pin_loyalty(spark, args.pos_loyalty_path) if run_identity else []
    # One run id for every export this mode writes, so dbt can check it combined one run.
    run_id = new_run_id()
    snapshots: dict[str, int | None] = {}
    events = promote_events(
        spark, BRONZE_CATALOG, SILVER_CATALOG, _consumer_root(args), run_id,
        streams=streams, snapshots=snapshots,
    )
    if 'inventory' in streams:
        published_run, previous_closed, previous_ends = _previous_cutoff(spark, _consumer_root(args))
        write_inventory_coverage(
            spark,
            raw=_pinned_inventory(spark, snapshots.get('inventory')),
            snapshot_id=snapshots.get('inventory'),
            brokers=args.kafka_bootstrap_servers,
            topic=args.inventory_topic,
            expected_partitions=args.inventory_partitions,
            watermark_seconds=args.inventory_watermark_seconds,
            lateness_seconds=args.inventory_lateness_seconds,
            run_started=datetime.now(timezone.utc),
            run_id=run_id,
            silver_catalog=SILVER_CATALOG,
            root=_consumer_root(args),
            previous_closed_hour=previous_closed,
            previous_end_offsets=previous_ends,
            published_run_id=published_run,
            client_properties=client_properties,
            acknowledged_loss=acknowledged_loss,
        )
    if not run_identity:
        spark.stop()
        return
    identity_started = time.perf_counter()
    clickstream = events['clickstream']
    pos, pos_bytes = _loyalty_frame(spark, loyalty_files)

    claims = loyalty_claims(clickstream)
    edges = build_edges(claims)
    vertices = build_vertices(clickstream, pos, edges)
    resolution = assign_resolution(spark, vertices, edges)
    associations = device_session_associations(clickstream)

    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {SILVER_CATALOG}.silver")
    resolution.writeTo(OUTPUT_TABLE).using("iceberg").createOrReplace()
    edges.writeTo(EDGES_TABLE).using("iceberg").createOrReplace()
    claims.writeTo(CLAIMS_TABLE).using("iceberg").createOrReplace()
    associations.writeTo(ASSOCIATIONS_TABLE).using("iceberg").createOrReplace()
    write_consumer_exports(resolution, edges, claims, associations, _consumer_root(args), run_id)
    log_stage("identity", identity_started, input_bytes=pos_bytes)

    spark.stop()


if __name__ == "__main__":
    main()
