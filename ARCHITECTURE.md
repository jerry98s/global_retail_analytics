# Global Retail Analytics architecture

The warehouse serves daily POS finance, hourly operational inventory, and
hourly Customer 360. The diagram describes `main` and its AWS wiring.
[Environments](docs/ENVIRONMENTS.md) distinguishes the Docker and DuckDB path.

## Data flow

```mermaid
flowchart LR
  POS["POS sales and returns"] --> Batch["S3 Bronze Parquet"] --> RS["Redshift external schemas"]
  Batch --> Loyalty["Committed POS loyalty extract"] --> Identity["Spark hourly: canonical clickstream + identity"]
  Web["Clickstream"] --> CK["Kafka clickstream"] --> CR["Flink raw capture"]
  Scan["Inventory scanners"] --> IK["Kafka inventory"] --> IR["Flink raw capture"]
  CR --> CB["Iceberg clickstream_records"] --> Identity
  IR --> IB["Iceberg inventory_records"] --> Canonical["Spark daily: canonical inventory + coverage"]
  IK --> Speed["Flink hourly inventory"] --> Glue["Glue Iceberg inventory_hourly"]
  Identity --> Silver["Canonical Silver + committed Spectrum manifests"]
  Canonical --> Silver --> RS
  RS --> DBT["dbt staging, intermediate and Gold candidates"]
  DBT --> WAP["Gold audit and atomic publish"]
  WAP --> Published["Finance, marketing and summary"]
  Published --> Views["Serving and MetricFlow metrics"]
  Glue --> Views --> BI["Streamlit and BI"]
  RS -. Silver contract checks .-> GE["Great Expectations"]
```

### POS sales and returns

The [batch generators](ingestion/batch/) produce deterministic, date-partitioned
Parquet. Neither sales nor returns travel through Kafka. The
[warehouse DAG](orchestration/airflow/dags/warehouse_daily_batch_pipeline.py)
pins and verifies deliveries around dbt staging reads. It also publishes
the committed loyalty extract for the marketing Spark job. The separate
catalog DAG owns `marketing.dim_product`; finance waits up to two hours for
its daily release and warns before falling back to the last published
version. Facts join product history as of the business date.
See [ADR-014](docs/decisions/ADR-014-catalog-refresh-frequency.md),
[ADR-015](docs/decisions/ADR-015-pos-voids-and-returns.md) and
[ADR-016](docs/decisions/ADR-016-scd2-as-of-product-joins.md).

### Inventory

The Flink speed job reads Kafka directly, bounds deduplication to event-time
windows and writes provisional hourly movements. The daily Spark job reads
pinned raw Bronze, validates and deduplicates events, and proves Kafka
coverage. Finance publishes canonical inventory balances and the coverage
cutoff together. The serving view adds only committed Flink hours at or after
the live cutoff. A failed daily inventory Spark step leaves prior inventory
and its cutoff live while finance can still publish POS.
See the [inventory model](docs/data-model/inventory.md) and
[publication runbook](docs/runbooks/inventory-publication.md).

### Customer 360

The hourly marketing job promotes clickstream and reads the committed
POS loyalty extract, not the POS line tables, for Spark identity resolution.
Spark builds components using bounded union-find on verified account-to-loyalty
links. Devices are for session attribution, not customer merges. dbt
reconstructs sessions, computes RFM and serves Customer 360 with consent
gates. Anonymous sessions remain valid activity.
See the [identity model](docs/data-model/identity-resolution.md) and
[ADR-010](docs/decisions/ADR-010-spark-graphframes-identity.md).

## Storage, quality and recovery

- **Bronze:** `clickstream_records` and `inventory_records` retain raw Kafka
  bytes, transport coordinates, malformed payloads and retries without
  business validation, deduplication or an event-time watermark. Partitions
  use UTC capture dates. Flink checkpoints track progress; Iceberg snapshots
  identify committed versions. Legacy filtered Bronze `*_events` are not
  replay-complete. Cloud raw Bronze remains HadoopCatalog pending a rehearsed
  Glue cutover.
- **Silver:** Spark publishes canonical events, duplicate and quarantine
  audits, inventory coverage, and identity artifacts. Spectrum reads committed
  per-table manifests under `consumer_current/`, not Iceberg data-file globs.
  Flink's append-only `silver.inventory_hourly` is the exception: Redshift
  reads the committed Glue Iceberg table directly
  ([ADR-017](docs/decisions/ADR-017-hourly-iceberg-read.md)). GE checks canonical
  Silver events; dbt audits Gold.
- **Gold:** Each Airflow owner clones its live tables to pending schemas,
  builds candidates, audits with dbt and the row-count gate, and publishes
  its owned set in one Redshift transaction. That transaction records
  `control.dataset_publication_history`. A failed audit does not replace
  live tables. Staging and intermediates have their own owners and are not
  part of the Gold transaction
  ([ADR-009](docs/decisions/ADR-009-write-audit-publish.md)).
- **Summary and serving:** Fact-level models retain historical keys.
  Read the [layer and grain contracts](docs/data-model/platform-layers.md)
  for rollups, including separate sales and return aggregates, dense daily
  inventory positions and governed MetricFlow measures. The hourly current
  position and dense published daily history have different consumers.
- **Replay and metadata:** Spark registers immutable inputs before processing
  and records completion separately from Gold publication. The metadata
  database is fail-open observability, not the authoritative replay registry
  or a Glue replacement. An input replay does not alone reproduce historic
  Gold. The current cloud maintenance DAG inspects snapshots and refs; it
  does not expire snapshots or delete files. See
  [ADR-019](docs/decisions/ADR-019-bronze-input-lineage.md) and the
  [replay runbook](docs/runbooks/bronze-replay.md).

## Latency targets

These are design targets, not measured AWS SLAs. The
[evidence ledger](docs/evidence/README.md) records what has run.

| Path | Target / schedule |
|---|---|
| Inventory and clickstream raw Bronze | Under 30 seconds; continuous Flink capture |
| Provisional inventory Silver | Hourly windows, with a target of under 10 minutes for the closed window to reach Silver |
| Inventory dashboard | Hourly provisional position plus daily reconciliation |
| POS sales to Gold | T+8 hours; warehouse DAG starts at 01:15 UTC |
| Customer 360 refresh | Under 75 minutes; hourly marketing DAG |

The sub-five-second Redis path is deferred
([ADR-002](docs/decisions/ADR-002-batch-vs-stream.md)).
Technology rationale and illustrative cost assumptions live in the
[ADRs](docs/decisions/), including the [cost model](docs/decisions/ADR-004-cost-model.md).
