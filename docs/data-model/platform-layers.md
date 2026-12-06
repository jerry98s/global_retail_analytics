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
| Bronze | `bronze.*` (Iceberg + Spectrum) | Raw landed events / POS |
| Silver | `silver.*` | Stream aggregates (e.g. inventory hourly) |
| Detail transform | `staging.*`, `intermediate.*` | dbt detail prep |
| Gold | `finance.*`, `marketing.*` | Kimball facts/dims and Finance-owned daily loyalty aggregates |
| Publication control | `control.*` | Release boundaries published with the owning facts in WAP |
| Summary | `summary.*` | Reusable aggregates from **one** Gold fact |
| Serving | `serving.*` | Consumer-facing views (`customer_360_serving` and `inventory_current_position` are dbt-managed; `dim_product_current` remains Redshift DDL) |
| Metadata | `metadata.meta.*` | Catalog + pipeline/DQ/freshness history |

## Analytics database vs metadata database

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

## Daily loyalty finance

`finance.loyalty_purchase_daily` and `finance.loyalty_refunds_daily` each
aggregate one candidate fact at `(date_key, loyalty_id)`. Finance publishes
both tables together with their source facts and
`control.pos_financial_publication`. The hourly Marketing job reads a committed
release and applies the current identity mapping. The
[loyalty finance contract](./loyalty-finance.md) defines the grain,
replacement and monetary semantics.

## Metadata tables

| Table | Purpose |
|-------|---------|
| `meta.layer_catalog` | Object registry (YAML-seeded) |
| `meta.metric_catalog` | Metric definitions: operational from `metric_catalog.yml`, analytics from the dbt semantic layer |
| `meta.pipeline_run` | One row per run/attempt |
| `meta.pipeline_run_input` | Optional local projection of a pinned input version, one row per `(execution_id, input_role)` |
| `meta.table_freshness` | Append-only row counts plus event, publication and coverage-cutoff times; the SLA uses the object's `freshness_basis` |
| `meta.dq_check_result` | Append-only dbt / GE / reconciliation outcomes |
| `meta.pipeline_signal` | Identity-change counts, quarantine rate and the latest replay result for one run |

Writes are fail-open via `scripts/common/metadata_observer.py`.

The immutable `<registry>/run=<id>/inputs.json` is authoritative for the
attempt's inputs. The local command `import-run-inputs --manifest <path>`
optionally projects its version-1 records into DuckDB without modifying the
manifest or requiring a `meta.pipeline_run` row. The projection keeps the
logical run/date, run mode and replay ancestry, dataset name and identity,
version type and ID, and the snapshot commit, pin, and retention timestamps.
A version ID is text, or `NULL` for an Iceberg table pinned before its first
snapshot. Nested descriptors remain in the manifest.
Repeated imports do not change existing rows; a conflicting row is logged and
the first projection is kept. Missing projection rows do not imply missing
pin evidence and must not be used to select replay inputs.

`control.dataset_publication_history` is in the analytics database, not in
`metadata`. It has one receipt per committed WAP scope: publication ID,
scope sequence, prior publication ID, warehouse execution and idempotency
key, publication time, and the published table set. When Finance publishes
inventory, the same receipt records the Spark `inventory_run_id`, Bronze
snapshot and coverage status/cutoff from the committed one-row control.
POS provenance is present only when the POS control was in that publication.
The history is not a warehouse time-travel store. The supported query path
for the current inventory handoff remains `control.inventory_publication`.
