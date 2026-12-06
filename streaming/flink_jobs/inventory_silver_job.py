"""
Inventory silver Flink job.
Pipeline: Kafka -> contract filter -> watermark -> window dedup and aggregation -> Iceberg Silver.
Writes silver.inventory_hourly (speed layer for finance.fact_inventory_snapshot, ADR-012).
"""

from __future__ import annotations

import os
import re
from datetime import datetime, timedelta
from typing import Any, Dict, Iterator

from pyflink.common import Row, Types
from pyflink.datastream import CheckpointingMode, StreamExecutionEnvironment
from pyflink.datastream.checkpoint_config import ExternalizedCheckpointCleanup
from pyflink.table import EnvironmentSettings, Schema, StreamTableEnvironment, Table

from _config import (  # noqa: E402
    apply_state_config,
    iceberg_catalog_sql,
    kafka_security_options,
    load_simple_yaml,
    resolve_config_path,
    resolve_parallelism,
    watermark_interval_sql,
)
from lake_names import (  # noqa: E402
    SILVER_NAMESPACE,
    INVENTORY_HOURLY,
)
from event_contract import parse_event  # noqa: E402

# Flink SQL INTERVAL literal, e.g. INTERVAL '1' HOUR (prod) or INTERVAL '1' MINUTE (local).
_WINDOW_INTERVAL_RE = re.compile(
    r"^INTERVAL\s+'\d+'\s+(SECOND|MINUTE|HOUR|DAY)$",
    re.IGNORECASE,
)
_UTC_EPOCH = datetime(1970, 1, 1)
_MILLISECOND = timedelta(milliseconds=1)


def _silver_window_interval() -> str:
    """Tumble window size for inventory silver.

    Override with env ``INVENTORY_SILVER_WINDOW`` for local short sims
    (default compose uses ``INTERVAL '1' MINUTE`` so windows close without
    waiting for the wall-clock hour). Cloud/EMR leave unset → 1 hour.
    """
    raw = os.environ.get("INVENTORY_SILVER_WINDOW", "INTERVAL '1' HOUR").strip()
    if not _WINDOW_INTERVAL_RE.match(raw):
        raise ValueError(
            "INVENTORY_SILVER_WINDOW must look like INTERVAL '1' HOUR "
            f"(got {raw!r})"
        )
    return raw


def _apply_checkpoint_config(
    env: StreamExecutionEnvironment, checkpoint_cfg: Dict[str, Any]
) -> None:
    env.enable_checkpointing(int(checkpoint_cfg["checkpoint_interval_ms"]))
    cp = env.get_checkpoint_config()
    cp.set_checkpointing_mode(CheckpointingMode.EXACTLY_ONCE)
    cp.set_min_pause_between_checkpoints(
        int(checkpoint_cfg["min_pause_between_checkpoints_ms"])
    )
    cp.set_checkpoint_timeout(int(checkpoint_cfg["checkpoint_timeout_ms"]))
    cp.set_max_concurrent_checkpoints(int(checkpoint_cfg["max_concurrent_checkpoints"]))
    cp.set_tolerable_checkpoint_failure_number(
        int(checkpoint_cfg["tolerable_checkpoint_failures"])
    )
    cp.enable_externalized_checkpoints(
        ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION
    )


def run() -> None:
    checkpoint_cfg = load_simple_yaml(resolve_config_path("checkpoints.yaml"))
    state_cfg = load_simple_yaml(resolve_config_path("state.yaml"))
    flink_cfg = load_simple_yaml(resolve_config_path("flink_conf.yaml"))

    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(resolve_parallelism(flink_cfg, "inventory_parallelism"))
    _apply_checkpoint_config(env, checkpoint_cfg)
    env_settings = EnvironmentSettings.in_streaming_mode()
    t_env = StreamTableEnvironment.create(
        stream_execution_environment=env, environment_settings=env_settings
    )
    # F-STATE: rocksdb state backend + incremental checkpoints + 7d TTL +
    # 1min source idle timeout. Window dedup/aggregation free their state
    # when the window closes; the TTL is a backstop. See streaming/config/state.yaml.
    apply_state_config(env, t_env, state_cfg)

    silver_wm = watermark_interval_sql(
        flink_cfg, "inventory_silver_watermark_delay_seconds", 60
    )
    window_interval = _silver_window_interval()

    catalog = str(flink_cfg["iceberg_catalog_name"])
    namespace = str(flink_cfg.get("iceberg_silver_namespace") or SILVER_NAMESPACE)
    t_env.execute_sql(
        iceberg_catalog_sql(
            catalog,
            str(flink_cfg["iceberg_warehouse_silver"]),
            str(flink_cfg.get("iceberg_silver_catalog_impl") or ""),
            str(flink_cfg.get("iceberg_io_impl") or ""),
        )
    )
    # Iceberg catalog only manages Iceberg tables (no watermarks, no Kafka
    # connector). We register the managed sink there, and create the Kafka
    # source in the in-memory `default_catalog`.
    t_env.execute_sql(f"CREATE DATABASE IF NOT EXISTS {catalog}.{namespace}")
    target = f"{catalog}.{namespace}.{INVENTORY_HOURLY}"
    t_env.execute_sql(
        f"""
        CREATE TABLE IF NOT EXISTS {target} (
          snapshot_date_key INT,
          snapshot_hour INT,
          product_id STRING,
          store_id STRING,
          qty_delta_hour BIGINT,
          qty_received_hour BIGINT,
          is_estimated BOOLEAN
        )
        -- Identity partition on snapshot_date_key (YYYYMMDD int). Silver is
        -- the speed layer for finance.fact_inventory_snapshot (ADR-012);
        -- partition pruning on this column collapses a 7-day backfill to 7
        -- partitions out of ~365/year.
        PARTITIONED BY (snapshot_date_key)
        """
    )

    security_opts = kafka_security_options(flink_cfg)
    t_env.execute_sql(
        f"""
        CREATE TABLE default_catalog.default_database.inventory_raw (
          raw_payload BYTES
        ) WITH (
          'connector' = 'kafka',
          'topic' = '{flink_cfg["inventory_topic"]}',
          'properties.bootstrap.servers' = '{flink_cfg["kafka_bootstrap_servers"]}',
          'properties.group.id' = '{flink_cfg["consumer_group_inventory"]}',
          'scan.startup.mode' = 'group-offsets',
          -- K-CONS from the Kafka checklist: explicit enable.auto.commit=
          -- false + isolation.level=read_committed + auto.offset.reset=
          -- earliest. See inventory_bronze_job.py for the full rationale.
          'properties.enable.auto.commit' = 'false',
          'properties.isolation.level' = 'read_committed',
          'properties.auto.offset.reset' = 'earliest',
          -- F-SRC from the Flink production checklist: dynamic partition
          -- discovery every 5 minutes (see inventory_bronze_job.py for
          -- the full rationale).
          'properties.partition.discovery.interval.ms' = '300000',
          'format' = 'raw'
          {security_opts}
        )
        """
    )

    raw_table = t_env.from_path("default_catalog.default_database.inventory_raw")
    inventory = validated_inventory_events(t_env, raw_table, watermark_interval=silver_wm)
    t_env.create_temporary_view("inventory_events", inventory)
    job_sql = f"INSERT INTO {target}\n" + hourly_select_sql(
        source="inventory_events",
        window_interval=window_interval,
    )

    result = t_env.execute_sql(job_sql)
    job_client = result.get_job_client()
    if job_client is not None:
        print(f"Started job: {job_client.get_job_id()}")


def _valid_inventory_rows(row: Row) -> Iterator[Row]:
    event = parse_event(row[0], "inventory")
    if event["error_reason"] is None:
        event_ts = datetime.fromisoformat(event["event_time"])
        yield Row(event["event_id"], (event_ts - _UTC_EPOCH) // _MILLISECOND,
                  event["store_id"], event["product_id"], event["qty_delta"])


def validated_inventory_events(
    t_env: StreamTableEnvironment, raw_table: Table, *, watermark_interval: str
) -> Table:
    """Validate raw Kafka values before they can affect event time or stock."""
    t_env.get_config().set_local_timezone("UTC")
    validated = t_env.to_data_stream(raw_table).flat_map(
        _valid_inventory_rows,
        output_type=Types.ROW_NAMED(
            ["event_id", "event_ts_ms", "store_id", "product_id", "qty_delta"],
            [Types.STRING(), Types.LONG(), Types.STRING(), Types.STRING(), Types.INT()],
        ),
    )
    schema = (Schema.new_builder()
              .column_by_expression("event_ts", "CAST(TO_TIMESTAMP_LTZ(event_ts_ms, 3) AS TIMESTAMP(3))")
              .watermark("event_ts", f"event_ts - {watermark_interval}")
              .build())
    return t_env.from_data_stream(validated, schema)


def hourly_select_sql(*, source: str, window_interval: str) -> str:
    """Event-time tumble, window dedup, window aggregate: silver.inventory_hourly rows.

    Every operator is append-only, so each closed window writes one row per
    (product, store) to the append Iceberg sink. Deduplication keeps one row
    per event ID per window and prefers the earliest event time. Identical
    retries in a window therefore contribute once. Equal-time conflicts have
    no guaranteed winner, and conflicts across windows can count in both
    windows. Spark deduplicates globally, breaking event-time ties by Kafka
    timestamp and transport coordinates.
    """
    return f"""
    WITH deduped AS (
      SELECT *
      FROM (
        SELECT
          *,
          ROW_NUMBER() OVER (
            PARTITION BY window_start, window_end, event_id
            ORDER BY event_ts ASC
          ) AS rn
        FROM TABLE(TUMBLE(TABLE {source}, DESCRIPTOR(event_ts), {window_interval}))
      )
      WHERE rn = 1
    )
    SELECT
      CAST(DATE_FORMAT(window_start, 'yyyyMMdd') AS INT) AS snapshot_date_key,
      CAST(EXTRACT(HOUR FROM window_start) AS INT) AS snapshot_hour,
      product_id,
      store_id,
      SUM(CAST(qty_delta AS BIGINT)) AS qty_delta_hour,
      SUM(CASE WHEN qty_delta > 0 THEN CAST(qty_delta AS BIGINT) ELSE 0 END) AS qty_received_hour,
      FALSE AS is_estimated
    FROM deduped
    GROUP BY window_start, window_end, product_id, store_id
    """


if __name__ == "__main__":
    run()
