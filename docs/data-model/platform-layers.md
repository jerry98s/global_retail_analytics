# Platform layers

Authoritative vocabulary for the retail analytics platform. Do not rename
Bronze/Silver/Gold to alternate branding.

## Layer stack

```text
Kafka / POS batch
        │
        ▼
   Bronze (Iceberg) ──► Silver (Iceberg windowed)
        │                      │
        └──────────┬───────────┘
                   ▼
         Spectrum / staging / intermediate
                   ▼
              Gold (Kimball)
                   │
         ┌─────────┴─────────┐
         ▼                   ▼
      Summary             Serving
   (reusable rollups)   (consumer views)
         │
         └──────► metadata DB (ops / DQ / catalog)
```

| Platform layer | Schemas / systems | Role |
|----------------|-------------------|------|
| Bronze | `bronze.*` (Iceberg; POS also Spectrum) | Append-only `*_records` binary Kafka ledgers / POS |
| Silver | `silver.*` | Canonical `*_events`, quarantine/duplicate audits, identity, live inventory aggregate |
| Detail transform | `staging.*`, `intermediate.*` | dbt detail prep |
| Gold | `finance.*`, `marketing.*` | Atomic Kimball facts/dims |
| Summary | `summary.*` | Reusable aggregates from **one** Gold fact |
| Serving | `serving.*` | Consumer-facing views (`customer_360_serving` and `inventory_current_position` are dbt-managed; `dim_product_current` remains Redshift DDL) |
| Metadata | `metadata.meta.*` | Catalog + pipeline/DQ/freshness history |

## Analytics database vs metadata database

Streaming validation and business deduplication happen in Silver, never before
raw Bronze capture. See [ADR-011](../decisions/ADR-011-replayable-bronze.md).
Legacy Bronze `*_events` are filtered history, not replay-complete records.

| Database | Cloud | Local | Contents |
|----------|-------|-------|----------|
| Environment analytics | `dev` or `prod` | `local_retail.duckdb` | staging → Gold → Summary → Serving |
| Metadata | `metadata` (same workgroup) | `local_metadata.duckdb` | `meta.*` only |

Glue remains the Iceberg/Spectrum catalog. The `metadata` database is observability
and governance history, not a metastore replacement.

See [ADR-008](../decisions/ADR-008-metadata-database.md).

## Summary grain rules

| Relation | Grain | Source fact |
|----------|-------|-------------|
| `summary.sales_daily_store` | `(date_key, store_key)` | `finance.fact_sales` and `finance.fact_returns` (the one exception, ADR-015) |
| `summary.inventory_daily_product_store` | `(snapshot_date_key, product_id, product_key, store_key)`; a re-keyed fact day drops its old version row | `finance.fact_inventory_snapshot` |
| `summary.inventory_position_daily` | `(snapshot_date_key, product_id, store_id)`, dense: every product/store every day through the last day the published cutoff closes, carried forward | `finance.fact_inventory_snapshot` (bounded by `control.inventory_publication`) |
| `summary.sessions_daily_platform` | `(session_date_key, platform)` | `marketing.fact_customer_session` |
| `summary.consent_identity_daily` | `(session_date_key, platform, attribution_status)` | `marketing.fact_customer_session` |
| `summary.customer_segments` | `rfm_segment` | `marketing.dim_customer` |

No fact-to-fact joins. Conformed dimensions only when needed for attributes
already present on the fact (keys). `sales_daily_store` aggregates each fact
to `(date_key, store_key)` on its own and full-outer-joins the two rollups;
sales and returns are never joined line to line.

## Metadata tables

| Table | Purpose |
|-------|---------|
| `meta.layer_catalog` | Object registry (YAML-seeded) |
| `meta.metric_catalog` | Metric definitions: operational from `metric_catalog.yml`, analytics from the dbt semantic layer |
| `meta.pipeline_run` | One row per run/attempt |
| `meta.pipeline_run_input` | Optional local projection of a pinned input version, one row per `(execution_id, input_role)` |
| `meta.table_freshness` | Append-only row counts plus event, publication and coverage-cutoff times; the SLA uses the object's `freshness_basis` |
| `meta.dq_check_result` | Append-only dbt / GE / reconciliation outcomes |
| `meta.pipeline_signal` | Identity-change counts, and a quarantine rate or replay result when those inputs are present |

Writes are fail-open via `scripts/common/metadata_observer.py`.

The immutable `<registry>/run=<id>/inputs.json` is authoritative. Spark
records a manifest before writing canonical data; metadata telemetry cannot
replace it. The optional DuckDB projection retains the logical run, attempt,
replay origin, input identity, version and timestamps.

`control.dataset_publication_history` lives in the analytics database.
The WAP transaction records one receipt per committed scope with the
publication ID, prior publication, execution, table set and timestamp.
When inventory is included, it also records the Spark attempt, Bronze
snapshot and coverage from `control.inventory_publication`. A POS-only
release does not claim inventory lineage or advance its frontier.
