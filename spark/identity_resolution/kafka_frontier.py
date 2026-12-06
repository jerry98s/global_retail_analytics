"""Per-partition Kafka completeness for one daily inventory canonicalization.

The daily Spark run samples read-committed Kafka end offsets before it pins
Bronze, then checks that the pinned snapshot holds every required offset.
``assess_coverage`` is pure so the rule is tested without Kafka or Spark.
A partition Bronze has never captured still gets a row.
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timedelta

COMPLETE = "COMPLETE"
INCOMPLETE = "INCOMPLETE"
LOSS_ACCEPTED = "LOSS_ACCEPTED"


def hour_key(moment: datetime) -> int:
    """YYYYMMDDHH in UTC. Naive datetimes are already UTC."""
    if moment.tzinfo is not None:
        from datetime import timezone
        moment = moment.astimezone(timezone.utc).replace(tzinfo=None)
    return moment.year * 1_000_000 + moment.month * 10_000 + moment.day * 100 + moment.hour


def target_hour_exclusive(run_started: datetime, watermark_seconds: int, lateness_seconds: int) -> datetime:
    """Exclusive end of the latest hour whose close is old enough to trust.

    An hour ending at ``T`` is eligible once ``T + watermark + lateness`` is at
    or before ``run_started``. The result is that ``T``, floored to the hour,
    naive UTC.
    """
    from datetime import timezone
    if run_started.tzinfo is not None:
        run_started = run_started.astimezone(timezone.utc).replace(tzinfo=None)
    limit = run_started - timedelta(seconds=watermark_seconds + lateness_seconds)
    return limit.replace(minute=0, second=0, microsecond=0)


@dataclass(frozen=True)
class PartitionFrontier:
    """Kafka's beginning and exclusive end offsets sampled before Bronze is pinned."""
    partition: int
    earliest_retained: int | None
    sampled_end_offset: int | None


@dataclass(frozen=True)
class PartitionStat:
    """Bronze offsets inside the required range.

    present_before_retained counts offsets below Kafka's earliest retained
    offset, the only copy of those records once Kafka has deleted them.
    """
    partition: int
    present_count: int
    captured_end_offset: int | None
    present_before_retained: int = 0


def _bounds(frontier: PartitionFrontier | None, previous_end: int | None) -> tuple[int, int] | None:
    """Required ``[start, end)``, from the published end or the original offset zero."""
    if frontier is None or frontier.earliest_retained is None or frontier.sampled_end_offset is None:
        return None
    start = 0 if previous_end is None else previous_end
    end = frontier.sampled_end_offset
    if end < max(start, frontier.earliest_retained):
        return None
    return start, end


def lost_offset_count(frontier: PartitionFrontier, start: int, end: int, stat: PartitionStat) -> int:
    """Offsets in ``[start, end)`` that Kafka no longer retains and Bronze never captured."""
    if frontier.earliest_retained is None or start >= frontier.earliest_retained:
        return 0
    expired = min(end, frontier.earliest_retained) - start
    return max(expired - stat.present_before_retained, 0)


def assess_coverage(
    *,
    expected_partitions: int,
    frontiers: dict[int, PartitionFrontier],
    stats: dict[int, PartitionStat],
    previous_end_offsets: dict[int, int],
    previous_closed_hour: int | None,
    target: datetime,
    run_id: str,
    bronze_snapshot_id: int | None,
    topic: str,
    acknowledged_loss: frozenset[int] = frozenset(),
    historical_loss_accepted: bool = False,
) -> tuple[list[dict], dict]:
    """One coverage row per expected partition, plus the one-row cutoff summary.

    Every partition must be complete to advance the cutoff. Kafka timestamps
    cannot prove the event times of missing records. The only permitted waiver
    is for offsets already expired from Kafka in an acknowledged partition.
    """
    rows: list[dict] = []
    for partition in range(expected_partitions):
        frontier = frontiers.get(partition)
        previous_end = previous_end_offsets.get(partition)
        bounds = _bounds(frontier, previous_end)
        stat = stats.get(partition, PartitionStat(partition, 0, None))
        expired_end = None
        expired_missing = 0
        if bounds is None:
            missing: int | None = None
            start = previous_end
            end = captured = None
            status = INCOMPLETE
        else:
            start, end = bounds
            missing = (end - start) - stat.present_count
            expired_end = min(frontier.earliest_retained, end)
            expired_missing = lost_offset_count(frontier, start, end, stat)
            waived = expired_missing if partition in acknowledged_loss else 0
            captured = stat.captured_end_offset
            if missing != waived:
                status = INCOMPLETE
            else:
                status = LOSS_ACCEPTED if waived else COMPLETE
        rows.append({
            "inventory_run_id": run_id,
            "bronze_snapshot_id": bronze_snapshot_id,
            "kafka_topic": topic,
            "kafka_partition": partition,
            "required_start_offset": start,
            "required_end_offset": end,
            "captured_end_offset": captured,
            "missing_offset_count": missing,
            "coverage_status": status,
            # The Iceberg coverage schema keeps the existing columns. The
            # immutable frontier keeps the expired span and confirmed loss count.
            "expired_end_offset": expired_end,
            "expired_missing_offset_count": expired_missing,
        })

    target_key = hour_key(target)
    incomplete = sum(1 for row in rows if row["coverage_status"] == INCOMPLETE)
    if incomplete == 0:
        closed: int | None = max(target_key, previous_closed_hour or target_key)
        accepted = historical_loss_accepted or any(row["coverage_status"] == LOSS_ACCEPTED for row in rows)
        overall = LOSS_ACCEPTED if accepted else COMPLETE
    else:
        overall = INCOMPLETE
        closed = previous_closed_hour
    summary = {
        "inventory_run_id": run_id,
        "bronze_snapshot_id": bronze_snapshot_id,
        "target_hour_exclusive": target_key,
        "closed_hour_exclusive": closed,
        "coverage_status": overall,
        "incomplete_partitions": incomplete,
    }
    return rows, summary


def proven_end_offsets(rows: list[dict]) -> dict[int, int]:
    """Where the next run's required range starts, per partition.

    An accounted partition advances through its required end. An incomplete
    one stays at its start, so the next run checks the gap again.
    """
    ends: dict[int, int] = {}
    for row in rows:
        complete = row["coverage_status"] in {COMPLETE, LOSS_ACCEPTED}
        offset = row["required_end_offset"] if complete else row["required_start_offset"]
        if offset is not None:
            ends[int(row["kafka_partition"])] = int(offset)
    return ends


def frontier_document(summary: dict, rows: list[dict], previous_losses: list[dict] | None = None) -> dict:
    """The run's frontier as written beside its exports and promoted after publish."""
    losses = list(previous_losses or [])
    for row in rows:
        if row["coverage_status"] == LOSS_ACCEPTED:
            losses.append({
                "inventory_run_id": row["inventory_run_id"],
                "bronze_snapshot_id": row["bronze_snapshot_id"],
                "kafka_topic": row["kafka_topic"],
                "kafka_partition": row["kafka_partition"],
                "start_offset": row["required_start_offset"],
                "end_offset_exclusive": row["expired_end_offset"],
                "missing_offset_count": row["expired_missing_offset_count"],
            })
    return {
        "inventory_run_id": summary["inventory_run_id"],
        "closed_hour_exclusive": summary["closed_hour_exclusive"],
        "end_offsets": {str(partition): offset for partition, offset in sorted(proven_end_offsets(rows).items())},
        "acknowledged_retention_losses": losses,
    }


@dataclass(frozen=True)
class PublishedFrontier:
    run_id: str
    closed_hour_exclusive: int | None
    end_offsets: dict[int, int]
    acknowledged_retention_losses: list[dict]


def _parse_published_frontier(text: str) -> PublishedFrontier:
    document = json.loads(text)
    run_id = document["inventory_run_id"]
    if not isinstance(run_id, str) or not run_id:
        raise ValueError("Frontier document has no inventory_run_id")
    closed = document["closed_hour_exclusive"]
    ends = {int(partition): int(offset) for partition, offset in document["end_offsets"].items()}
    losses = document.get("acknowledged_retention_losses", [])
    if not isinstance(losses, list) or any(not isinstance(loss, dict) for loss in losses):
        raise ValueError("Invalid acknowledged_retention_losses in inventory frontier")
    return PublishedFrontier(run_id, None if closed is None else int(closed), ends, losses)


def parse_frontier(text: str) -> tuple[str, int | None, dict[int, int]]:
    """Run id, closed hour and proven end offsets from a frontier document."""
    frontier = _parse_published_frontier(text)
    return frontier.run_id, frontier.closed_hour_exclusive, frontier.end_offsets


def parse_acknowledged_loss(value: str | None, partitions: int) -> frozenset[int]:
    """Comma-separated partitions whose Kafka-expired offsets an operator accepted as lost."""
    if not value or not value.strip():
        return frozenset()
    acknowledged = set()
    for item in value.split(","):
        partition = int(item.strip())
        if not 0 <= partition < partitions:
            raise ValueError(f"Acknowledged partition {partition} is outside 0..{partitions - 1}")
        acknowledged.add(partition)
    return frozenset(acknowledged)


def kafka_client_properties(security_protocol: str, sasl_mechanism: str) -> dict[str, str]:
    """Consumer security settings. PLAINTEXT (local Docker) adds none; MSK uses SASL_SSL with IAM.

    Matches ``kafka_security_options`` in ``streaming/flink_jobs/_config.py``.
    AWS_MSK_IAM needs ``software.amazon.msk:aws-msk-iam-auth`` on the classpath.
    """
    protocol = security_protocol.upper()
    if protocol == "PLAINTEXT":
        return {}
    if protocol != "SASL_SSL":
        raise ValueError(f"Unsupported Kafka security protocol: {security_protocol}")
    props = {"security.protocol": protocol, "sasl.mechanism": sasl_mechanism}
    if sasl_mechanism == "AWS_MSK_IAM":
        props["sasl.jaas.config"] = "software.amazon.msk.auth.iam.IAMLoginModule required;"
        props["sasl.client.callback.handler.class"] = "software.amazon.msk.auth.iam.IAMClientCallbackHandler"
    return props


def read_frontiers(
    spark, brokers: str, topic: str, partitions: int, client_properties: dict[str, str]
) -> dict[int, PartitionFrontier]:
    """Sample Kafka beginning and read-committed end offsets for every partition.

    Uses the Kafka client on the Spark classpath (``spark-sql-kafka``), so the
    same code runs in the local image and on EMR. Read isolation matches Bronze.
    """
    if partitions <= 0:
        raise ValueError("Expected a positive inventory partition count")
    jvm = spark._jvm
    props = jvm.java.util.Properties()
    props.put("bootstrap.servers", brokers)
    for key, value in client_properties.items():
        props.put(key, value)
    props.put("enable.auto.commit", "false")
    props.put("allow.auto.create.topics", "false")
    props.put("isolation.level", "read_committed")
    props.put("key.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer")
    props.put("value.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer")
    consumer = jvm.org.apache.kafka.clients.consumer.KafkaConsumer(props)
    try:
        actual = sorted(int(info.partition()) for info in consumer.partitionsFor(topic))
        if actual != list(range(partitions)):
            raise RuntimeError(
                f"Inventory coverage cannot verify {topic}: expected partitions 0..{partitions - 1}, "
                f"Kafka returned {actual}"
            )
        topic_partition = jvm.org.apache.kafka.common.TopicPartition
        assigned = jvm.java.util.ArrayList()
        handles = []
        for partition in actual:
            handle = topic_partition(topic, partition)
            handles.append(handle)
            assigned.add(handle)
        consumer.assign(assigned)
        beginnings = consumer.beginningOffsets(assigned)
        ends = consumer.endOffsets(assigned)
        frontiers = {}
        for handle in handles:
            begin = beginnings.get(handle)
            end = ends.get(handle)
            frontiers[int(handle.partition())] = PartitionFrontier(
                int(handle.partition()),
                None if begin is None else int(begin),
                None if end is None else int(end),
            )
        return frontiers
    finally:
        consumer.close()


def bronze_partition_stats(
    raw, topic: str, bounds: dict[int, tuple[int, int]], retained: dict[int, int]
) -> dict[int, PartitionStat]:
    """Present offsets per partition inside ``[start, end)``, collected as one row each.

    ``retained`` is Kafka's earliest retained offset per partition.
    """
    from pyspark.sql import functions as F

    if not bounds:
        return {}
    spark = raw.sparkSession
    bound_rows = [(partition, start, end, retained[partition]) for partition, (start, end) in bounds.items()]
    bounds_df = spark.createDataFrame(
        bound_rows, "kafka_partition int, start_offset long, end_offset long, retained_offset long"
    )
    scoped = (
        raw.where(F.col("kafka_topic") == topic)
        .select("kafka_partition", "kafka_offset")
        .dropDuplicates(["kafka_partition", "kafka_offset"])
        .join(bounds_df, "kafka_partition", "inner")
        .where((F.col("kafka_offset") >= F.col("start_offset")) & (F.col("kafka_offset") < F.col("end_offset")))
    )
    totals = scoped.groupBy("kafka_partition").agg(
        F.count("*").alias("present_count"),
        F.max("kafka_offset").alias("captured_end"),
        F.sum(F.when(F.col("kafka_offset") < F.col("retained_offset"), 1).otherwise(0)).alias("before_retained"),
    )
    joined = bounds_df.join(totals, "kafka_partition", "left")
    stats = {}
    for row in joined.collect():
        stats[int(row.kafka_partition)] = PartitionStat(
            int(row.kafka_partition),
            int(row.present_count or 0),
            None if row.captured_end is None else int(row.captured_end),
            int(row.before_retained or 0),
        )
    return stats


def write_inventory_coverage(
    spark,
    *,
    raw,
    snapshot_id: int | None,
    frontiers: dict[int, PartitionFrontier],
    topic: str,
    expected_partitions: int,
    watermark_seconds: int,
    lateness_seconds: int,
    run_started: datetime,
    run_id: str,
    silver_catalog: str,
    root: str,
    previous: PublishedFrontier | None,
    acknowledged_loss: frozenset[int],
) -> dict:
    """Write the coverage rows and the one-row cutoff, to Iceberg and the export root.

    The run's frontier document is written last, so it exists only for a run
    whose exports are complete.
    """
    from pyspark.sql import types as T

    try:
        from .consumer_exports import publish
    except ImportError:
        from consumer_exports import publish

    target = target_hour_exclusive(run_started, watermark_seconds, lateness_seconds)
    previous_end_offsets = previous.end_offsets if previous else {}
    bounds = {}
    for partition, frontier in frontiers.items():
        bound = _bounds(frontier, previous_end_offsets.get(partition))
        if bound is not None:
            bounds[partition] = bound
    retained = {partition: frontiers[partition].earliest_retained for partition in bounds}
    stats = bronze_partition_stats(raw, topic, bounds, retained)
    rows, summary = assess_coverage(
        expected_partitions=expected_partitions,
        frontiers=frontiers,
        stats=stats,
        previous_end_offsets=previous_end_offsets,
        previous_closed_hour=previous.closed_hour_exclusive if previous else None,
        target=target,
        run_id=run_id,
        bronze_snapshot_id=snapshot_id,
        topic=topic,
        acknowledged_loss=acknowledged_loss,
        historical_loss_accepted=bool(previous and previous.acknowledged_retention_losses),
    )
    for row in rows:
        if row["coverage_status"] == INCOMPLETE or row["expired_missing_offset_count"]:
            print(json.dumps({"stage": "inventory_partition_coverage", **row}), flush=True)
    coverage_schema = T.StructType([
        T.StructField("inventory_run_id", T.StringType()),
        T.StructField("bronze_snapshot_id", T.LongType()),
        T.StructField("kafka_topic", T.StringType()),
        T.StructField("kafka_partition", T.IntegerType()),
        T.StructField("required_start_offset", T.LongType()),
        T.StructField("required_end_offset", T.LongType()),
        T.StructField("captured_end_offset", T.LongType()),
        T.StructField("missing_offset_count", T.LongType()),
        T.StructField("coverage_status", T.StringType()),
    ])
    cutoff_schema = T.StructType([
        T.StructField("inventory_run_id", T.StringType()),
        T.StructField("bronze_snapshot_id", T.LongType()),
        T.StructField("target_hour_exclusive", T.IntegerType()),
        T.StructField("closed_hour_exclusive", T.IntegerType()),
        T.StructField("coverage_status", T.StringType()),
        T.StructField("incomplete_partitions", T.IntegerType()),
    ])
    coverage = spark.createDataFrame(rows, coverage_schema)
    cutoff = spark.createDataFrame([summary], cutoff_schema)
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {silver_catalog}.silver")
    coverage.writeTo(f"{silver_catalog}.silver.inventory_partition_coverage").using("iceberg").createOrReplace()
    cutoff.writeTo(f"{silver_catalog}.silver.inventory_cutoff").using("iceberg").createOrReplace()
    publish(coverage, root, "inventory_partition_coverage", run_id)
    publish(cutoff, root, "inventory_cutoff", run_id)
    document = frontier_document(summary, rows, previous.acknowledged_retention_losses if previous else None)
    _write_text(spark, _frontier_uri(root, frontier_candidate(run_id)), json.dumps(document))
    _prune_candidates(spark, root, previous.run_id if previous else None)
    return summary


FRONTIER_DIR = "inventory_frontier"
PUBLISHED_FRONTIER = "published.json"


def frontier_candidate(run_id: str) -> str:
    """File name of one run's frontier. The publish step copies it to ``PUBLISHED_FRONTIER``."""
    return f"run={run_id}.json"


def _frontier_uri(root: str, name: str) -> str:
    return f"{root.rstrip('/')}/{FRONTIER_DIR}/{name}"


def _filesystem(spark, uri: str):
    path = spark._jvm.org.apache.hadoop.fs.Path(uri)
    return path, path.getFileSystem(spark._jsc.hadoopConfiguration())


def _write_text(spark, uri: str, text: str) -> None:
    path, fs = _filesystem(spark, uri)
    out = fs.create(path, False)
    try:
        out.write(bytearray(text.encode("utf-8")))
    finally:
        out.close()


def read_published_frontier(spark, root: str) -> PublishedFrontier | None:
    """The frontier of the run the finance DAG last published, or None before the first publish."""
    path, fs = _filesystem(spark, _frontier_uri(root, PUBLISHED_FRONTIER))
    if not fs.exists(path):
        return None
    reader = spark._jvm.java.io.BufferedReader(spark._jvm.java.io.InputStreamReader(fs.open(path), "UTF-8"))
    try:
        lines = []
        line = reader.readLine()
        while line is not None:
            lines.append(line)
            line = reader.readLine()
    finally:
        reader.close()
    return _parse_published_frontier("\n".join(lines))


def _prune_candidates(spark, root: str, published_run_id: str | None) -> None:
    """Delete run frontiers older than the published one; no later publish can promote them."""
    if published_run_id is None:
        return
    base, fs = _filesystem(spark, _frontier_uri(root, ""))
    published = frontier_candidate(published_run_id)
    for status in fs.listStatus(base):
        name = status.getPath().getName()
        if name.startswith("run=") and name < published:
            fs.delete(status.getPath(), False)
