---
trigger: glob
description: Flink streaming jobs and local/prod parity
globs: "**/streaming/**"
---

# Flink Streaming

## Jobs

- `inventory_bronze_job.py` / `clickstream_bronze_job.py`: lossless Kafka bytes → `bronze.*_records` (ADR-011). No parse and no DLQ in the capture job.
- Canonical parse, quarantine, and dedup are Spark (`canonical_events.py`), rebuilt from a committed Bronze snapshot.
- `inventory_silver_job.py`: reads Kafka directly (not Bronze) → tumble → window keep-first dedup → window aggregate → `silver.inventory_hourly`. Must stay append-only (`[I]` only); check with `tests/integration/verify_flink_inventory_dedup.py` in the Flink image.
- Flink 1.17.1: no `COALESCE` in a watermarked computed column (TaskManager codegen fails, FLINK-28693); use `CASE`. The probe runs in one JVM and cannot catch this, so confirm a resubmitted job is RUNNING with checkpoints.
- Iceberg compaction/snapshot expiry is Spark (`spark/maintenance/`); Flink 1.17 SQL has no `CALL`.

## Config

- Load YAML via `streaming/flink_jobs/_config.py` (`${VAR:-default}` expansion).
- `flink_conf.yaml`: topics, groups, parallelism, warehouses.
- `checkpoints.yaml`: EXACTLY_ONCE, timeouts, externalized checkpoints.
- `state.yaml`: RocksDB, incremental CP, 7d TTL, source idle timeout.
- Flat imports; submit with `-pyfs` listing helpers under `streaming/flink_jobs`.

## Production Rules

- Call `apply_state_config(env, t_env, state_cfg)` after creating `t_env`.
- Kafka source: `enable.auto.commit=false`, `isolation.level=read_committed`,
  `auto.offset.reset=earliest`, `partition.discovery.interval.ms=300000`.
- `scan.startup.mode=group-offsets` (offsets commit on checkpoint), so a job
  started without a checkpoint resumes instead of skipping or replaying.
  Match parallelism to partitions via env.
- Silver default window: `INTERVAL '1' HOUR`. Local compose may set
  `INVENTORY_SILVER_WINDOW=INTERVAL '1' MINUTE` for short sims.

## Local

- Warehouse bind-mount: repo `.local/iceberg` → `/tmp/iceberg` (not a named volume alone).
- Sources use `group-offsets` (reset `earliest`), so simulate and Flink can start in either order; a restart resumes. `-Task all` still starts Flink, then simulate.
- Flink UI: `http://localhost:8082`.

Reference: `docs/runbooks/flink-operations.md`.
