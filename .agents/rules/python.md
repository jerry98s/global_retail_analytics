---
trigger: glob
description: Python standards for ingestion, streaming, spark, quality, orchestration
globs: "**/*.py"
---

# Python Standards

- Prefer repo **`.venv`** (`uv sync --group dev`); do not `pip install` dbt into system Python.
- Type hints on signatures/returns; `structlog` for app logs (avoid `print()` in prod paths).
- Dataclasses/Pydantic for validated event/schema models.
- Handle I/O explicitly (files, S3, Kafka, Redshift, Airflow APIs).
- Pytest fixtures over large inline setup; keep tests deterministic (seeds, stable UUIDs, temp dirs).
- No magic strings for topics/tables/layers/env keys — shared constants or config.

## Kafka Producers

- Build configs via `ingestion/kafka/msk_config.py`.
- Reliability defaults: `acks=all`, idempotence, retries, delivery timeout, batching, `lz4`.
- Align payloads with `ingestion/schemas/` and `ingestion/kafka/topics.py`.
- Entity IDs from `ingestion/kafka/sim_entities.py` (`STORE-*`, `PROD-*`, `LOYAL-*`).
- Only `clickstream_producer.py` and `inventory_producer.py` are active; POS is batch (`ingestion/batch/generate_pos_parquet.py`).

## Local helpers

- Iceberg → DuckDB: `scripts/local/load_iceberg_to_duckdb.py`.
- POS local Parquet: `python -m ingestion.batch.generate_pos_parquet --output-dir ...`.

## Tests

- Unit (default, offline): `.\.venv\Scripts\python.exe -m pytest tests/unit/ -q -m unit`
- DuckDB integration (opt-in; can replace a local dbt database): `pytest tests/integration -m integration_duckdb`
- Lint matches CI: `.\.venv\Scripts\ruff.exe check ingestion streaming scripts quality orchestration spark tests` (ruff `0.6.9`)
- Prefer static contracts for Airflow/Flink when importing the runtime needs heavy deps.
- Identity fixture check: `tests/integration/verify_local_identity.py` (dbt seeds mode).
- Spark job layout and submit: `.agents/rules/spark.md` (and `.cursor/rules/spark.mdc`).
