# Agent Guide - Global Retail Analytics Platform

Instructions for AI agents and automation working in this repository.

## Guidance Hierarchy

Start from the repository root and check the current branch before choosing a
runner or target. Cursor applies `.cursor/rules/*.mdc`; in Codex, read the
frontmatter, then read the rules whose `globs` match the paths you will touch
and any `alwaysApply: true` rules. These rules cover dbt, Flink, Spark, Airflow,
quality, and Python. `ARCHITECTURE.md` is the architecture authority.

Use `ARCHITECTURE.md`, `docs/ENVIRONMENTS.md`, `docs/data-model/`, and
`docs/decisions/ADR-*.md` for design decisions. Use `docs/runbooks/` for
operational procedures.

## What This Repo Is

A production-style retail data platform with three sources (POS batch,
inventory stream, clickstream stream). Cloud path: Kafka/MSK → Flink → Iceberg
→ Redshift/dbt → Airflow/MWAA, plus Spark identity resolution
(ADR-010), GE, Terraform, and Streamlit. Local path simulates the lake with
Docker Kafka/Flink/Spark and DuckDB.

## Branches

| Branch | Use for |
|---|---|
| **`main`** | Fully cloud-deployed platform (dev/prod AWS). |
| **`local-testing-version`** | Local Docker/Flink/DuckDB testing and demos. |

Do **not** merge local-only compose bind-mounts, short Flink windows, or
DuckDB-only wiring into `main` as a blanket merge. Cherry-pick shared cloud
logic when the user asks.

## Common Tasks

### Agent verification and review

- `.agents/skills/review-data-pipeline/SKILL.md` — read-only correctness review.
- `.agents/skills/verify-data-pipeline/SKILL.md` — select verification by layer
  and branch; fixture success is not live-path evidence.
- `.agents/skills/local-stack-loop/SKILL.md` — full local demo on this branch;
  it writes runtime data and is not the default check for a narrow edit.
- `.agents/skills/sync-branches/SKILL.md` — port a specified shared change
  between branches when requested, preserving target-specific wiring.
  Use `$skill-name` in Codex or `/skill-name` in Cursor.
- Before claiming success, report the checkout/commit, commands and working
  directories, exit codes, relevant test counts, and failed/skipped checks with
  reasons. Distinguish unit, integration, and deployed-cloud evidence.
- Preserve existing data and unrelated changes. Test commands can mutate data:
  the dbt idempotency test deletes `local_retail.duckdb` in its checkout; run it
  only in a disposable checkout with an isolated profile and database.
- Workflow examples and check selection: `docs/runbooks/codex-workflow.md`.
  These instructions are guidance, not deployment authorization or a security
  boundary. Hooks are not enabled by this setup.

### Local Stack (Windows) — `local-testing-version`

```powershell
uv sync --group dev
.\scripts\local\run_local_stack.ps1 -Task up
.\scripts\local\run_local_stack.ps1 -Task topics
.\scripts\local\run_local_stack.ps1 -Task flink
.\scripts\local\run_local_stack.ps1 -Task simulate
.\scripts\local\run_local_stack.ps1 -Task pos-parquet
.\scripts\local\run_local_stack.ps1 -Task spark
.\scripts\local\run_local_stack.ps1 -Task dbt
.\scripts\local\run_local_stack.ps1 -Task quality
```

- Default `-DbtSource iceberg`: Flink Parquet under `.local/iceberg` + local POS
  and POS returns Parquet (`-Task pos-parquet` writes sales, returns, and one distinct loyalty-id file per date) → DuckDB; seed only `dim_date` / `dim_store` / `product_master` /
  `inventory_opening_balance` (catalog attributes for `dim_product` and opening
  shelf counts for `fact_inventory_snapshot`, generated from
  `ingestion/kafka/sim_entities.py`; CI runs
  `python -m ingestion.batch.generate_product_master --check`).
- `-DbtSource seeds`: curated CSV fixtures (identity CI /
  `verify_local_identity.py`).
- Flink sources use `group-offsets` (reset `earliest`), so simulate and Flink
 can start in either order; a restart resumes from committed offsets.
- Kafka host: `127.0.0.1:9092`. Flink UI: `http://localhost:8082`.
- Prefer `.\.venv\Scripts\python.exe` / `dbt.exe` (stack script uses `.venv`).
- `-Task quality`: audit and publish Finance, refresh Marketing's financial models from the committed Finance release, then audit and publish Marketing and Catalog. Each scope saves its row-count baseline after publish. Pass `-AcknowledgeShrink <schema.table>` for an expected shrink. The run also checks Silver with GE and runs `pytest tests/unit`. `-Scope finance|marketing|catalog` limits Gold audit and publish to one owner.
- `-Task replay`: Spark and dbt twice over the same Bronze, POS file and date, then `scripts/local/replay_check.py` compares fingerprints of the Spark exports, Customer 360 models and pending Gold. It never publishes. Keep producers idle and finish the same calendar day. Follow with `tests/integration/verify_customer_360.py` on pending Gold.
- POS restatement: pass `-RestateFrom`/`-RestateTo` to both `-Task dbt` and `-Task quality` (validated by the DAG's `pos_restatement` plugin). A day whose corrected file has no lines must also be listed in `-RestateEmptyDates`, or the audit blocks.
- Identity graph (ADR-010): `-Task spark` runs the Spark identity job in the
  local Spark 3.4.1 Docker image (`infra/docker/spark`) and writes
  `.local/iceberg/silver/identity_resolution`. `-SparkMode all|hourly|inventory`
  (default `all`) matches the job: `hourly` is clickstream and identity;
  `inventory` is canonical inventory plus Kafka coverage; `all` writes
  both and must not overlap a scheduled mode. Identity reads the committed
  manifest under `.local/iceberg/bronze/pos_loyalty_ids`. A POS date that
  manifest does not cover fails the job before it writes. `silver.inventory_hourly` is
  Flink's Iceberg table, loaded from its current snapshot, not a Spark export.
  The container uses compose
  `kafka:29092`, not the host `127.0.0.1:9092`. `-Task all` (iceberg source)
  includes this after POS Parquet. Spark first promotes raw Bronze to canonical
  Silver (ADR-011). Fidelity mode requires these exports, including
  `silver.inventory_cutoff`; a lake from before that export needs another
  `-Task spark` before `-Task dbt`. Use `-DbtSource seeds` explicitly for
  fixtures. Spark promotion of raw Bronze lives in
  `spark/identity_resolution/canonical_events.py`.

```powershell
.\.venv\Scripts\python.exe -m pytest tests/unit/ -q
```

### Cloud deploy

AWS Terraform, Redshift, and the cloud scripts are not in this branch. They
live on `main`.

## Current Airflow DAGs

- `warehouse_daily_batch_pipeline` (01:15 UTC) — POS beside inventory Spark (`--mode inventory`), then dbt staging + **`marts.finance`** and `control.inventory_publication`; waits up to 2h for the catalog publish, then warns and continues (ADR-014). Incomplete coverage holds the cutoff. A failed Spark inventory step omits inventory from staging, audits, and WAP. Before Spark and after WAP, reconcile `inventory_frontier/published.json` against the live control row. Param `acknowledge_kafka_loss` accepts offsets that expired before Bronze captured them. See `docs/runbooks/inventory-publication.md`.
- `marketing_hourly_customer_360_pipeline` — Spark `--mode hourly` (clickstream and identity) + **`marts.marketing`** / C360. Shares the `emr_spark` pool (size 1) with the warehouse Spark step: `airflow pools set emr_spark 1 "one Spark step at a time"`. Both submit only when no other Spark step is on the cluster. Airflow rejects `--mode all`.
- `streaming_manual_flink_jobs`
- `catalog_daily_product_scd2_refresh` — `dim_product` SCD2 at 00:00 UTC
- `quality_hourly_ge_checkpoint`
- `lakehouse_daily_iceberg_maintenance`

## Spark (identity resolution, ADR-010)

- `spark/identity_resolution/identity_resolution_job.py` (PySpark +
  union-find) builds edges + connected components and writes
  `silver.identity_resolution` / `silver.identity_edges` /
  `silver.loyalty_link_claims` / `silver.device_session_associations` / `silver.identity_link_events`
  (Iceberg), plus local DuckDB bridge (never glob Iceberg `data/` dirs —
  superseded snapshot files can linger). Blank identifiers are normalized
  away before graph build. Active pinned authority links can merge or split
  components; v1.3 login claims form edges only in explicit local simulator
  mode. Devices never merge customers. Retain `customer_key_registry/`
  generations for replay and recovery.
- `spark/identity_resolution/graph_logic.py` is the rules source of truth;
  `generate_fixture.py` regenerates the dbt seed fixture (CI `--check`).
  CI also runs the real Spark DataFrame path via
  `tests/integration/verify_spark_identity.py`.
- dbt `int_identity_resolution` is a thin view over
  `source('silver', 'identity_resolution')`; the old SQL edge/component
  models are retired. Gold marts stay dbt-built. `control.customer_360_publication`
  pins the Spark attempt and the Finance release Marketing actually read.
- Submit: `.\scripts\local\run_local_stack.ps1 -Task spark` (`-SparkMode all|hourly|inventory`, default `all`), or the marketing (`hourly`) and warehouse (`inventory`) DAGs on `main`. `all` is local only.
- Local scale check: `.\.venv\Scripts\python.exe scripts/local/benchmark_identity.py`
  replicates Bronze into `.local/benchmark` at 1×, 5× and 10× and times that
  same job per stage (inventory promotion, clickstream promotion, identity),
  with the snapshot bytes each promotion scans. It does not write `.local/iceberg`.

## Metadata + Summary

- Analytics schema `summary.*` (dbt `marts.summary`) holds daily rollups from
  one Gold fact each (`sales_daily_store` also rolls up `fact_returns`,
  ADR-015) — see `docs/data-model/platform-layers.md`.
- Operational DB `metadata.meta.*` (local: `local_metadata.duckdb`) is written
  by `scripts/common/metadata_observer.py` (fail-open). `meta.pipeline_signal`
  stores identity-change counts, quarantine rate and the latest replay result.
  Not a Glue replacement.

## Model Rules

- Kimball facts and dims with surrogate integer keys. No fact-to-fact joins
  (drill across conformed dims instead).
- Facts join `dim_product` as of their business date through
  `product_versions()` / `product_as_of()`, never on `is_current` (ADR-016).
- Gate PII with `marketing_consent`.
- Finance publishes `loyalty_purchase_daily`, `loyalty_refunds_daily` and
  `control.pos_financial_publication` together with its candidate facts.
  Marketing applies the current identity map to that live release (ADR-018).
- Event contract changes bump `schema_version` (`ingestion/schemas/`).
- POS lands as Parquet in Bronze; there is no POS Kafka topic.

## Do Not

- Commit secrets (`.env`, `transformation/dbt_project/profiles.yml`, real `*.tfvars`, `*_credentials.json`), placeholders, or TODOs.
- Commit runtime output (`__pycache__/`, dbt `target/`, `.local/**`, `quality/great_expectations/uncommitted/`).
- Replace Iceberg with Delta/Hudi or raw Parquet-only lake tables.
- Add SCD Type 2 to dimensions other than `dim_product`.
- Hardcode warehouse, Kafka, Redshift, or EMR endpoints.
- Reintroduce lean/redshift-dev stacks or CSV POS batch paths.
- Treat `local-testing-version` local Docker settings as cloud defaults on `main`.
- Mix operational metadata tables into Kimball Gold schemas.
- Build Gold marts directly into live `finance`/`marketing`/`summary`/`control` — Gold uses
  Write-Audit-Publish (ADR-009): clone live → `*_pending`, audit, then publish
  via `orchestration/airflow/plugins/wap_publish.py`. Incrementals anchor on
  `{{ this }}` (pending is a live clone). Cross-DAG Gold reads use
  `{{ wap_live_ref('model') }}`. Each Gold table has exactly one owning DAG.
  `control.inventory_publication` is the one-row inventory cutoff (ADR-012).
  It is not a Kimball mart; the finance DAG publishes it with the fact.
- Add `finance.dim_date` / `finance.dim_store` to the WAP publish list (stable
  seed reference dims, not dbt-built marts).

## Key References

- Design: `ARCHITECTURE.md`, `docs/decisions/ADR-*.md`, `docs/data-model/`
- Environments: `docs/ENVIRONMENTS.md`
- Local Iceberg queries: `docs/runbooks/local-data-queries.md`
- Data contracts: `ingestion/schemas/`
- Operations: `docs/runbooks/`
- Local run: `scripts/local/run_local_stack.ps1`, `scripts/local/load_iceberg_to_duckdb.py`, `scripts/local/run_ge_local.py`; shared: `scripts/common/metadata_observer.py`
- Cursor: `.cursor/rules/*.mdc` (scoped), `.cursor/skills/local-stack-loop/`
