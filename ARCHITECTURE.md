# V1 Architecture: Global Retail Analytics Platform

This is the retained streaming and AWS architecture. The lean daily demo
has a separate [V2 execution design](docs/v2/architecture.md).



## Problem Statement



Three siloed data sources must power three distinct use cases with

conflicting latency, cost, and complexity requirements:



| Source | Characteristics | Use Case |

|---|---|---|

| POS transactions | Relational, daily snapshots | Finance fact table (T+8hr) |

| Inventory system | Real-time JSON stream | Operational inventory (batch Gold dashboard) |

| Marketing clickstream | Event logs, 10k/sec peak | Customer 360 (hourly dbt) |



---



## Architecture Diagram



End-to-end flow from the three sources through each storage layer to the

serving tables. Table names match the Redshift DDL (`transformation/redshift/`)

and dbt models (`transformation/dbt_project/`).



```mermaid

flowchart LR

  subgraph SRC["Sources"]

    POS["POS<br/>daily batch Parquet"]

    INV["Inventory<br/>JSON stream"]

    CLK["Clickstream<br/>~10k/sec"]

  end



  subgraph ING["Ingestion — Kafka (MSK)"]

    KINV["inventory.events.v1"]

    KCLK["clickstream.events.v1"]

    KDLQ["dlq.clickstream.schema_violations"]

  end

  subgraph STREAM["Stream processing — Flink"]

    FINV_B["inventory_bronze<br/>raw bytes + Kafka metadata"]

    FINV["inventory_silver<br/>watermark + hourly agg"]

    FCLK["clickstream_bronze<br/>raw bytes + Kafka metadata"]

  end



  subgraph BATCH["Batch — Airflow MWAA"]

    POSJOB["generate_pos_parquet<br/>daily 01:15 UTC"]

    C360["marketing_hourly_customer_360_pipeline<br/>hourly :00 UTC"]

    SPK["Raw promotion + identity<br/>Spark on EMR (ADR-010/011)"]

  end



  subgraph LAKE["Lake — Iceberg / Parquet on S3"]

    BRZ["Bronze<br/>clickstream_records<br/>inventory_records<br/>pos_transactions"]

    SLV["Silver<br/>canonical events + quarantine + duplicates<br/>inventory_hourly<br/>identity_resolution · identity_edges"]

  end



  subgraph SPEC["Redshift Spectrum — external"]

    EXT["POS Bronze + canonical Silver<br/>Spectrum external tables"]

  end



  subgraph DBT["dbt on Redshift"]

    STG["staging.*"]

    INT["intermediate.*<br/>identity · sessions · RFM"]

    FIN["finance.* · marketing.*"]

  end



  subgraph ORCH["Orchestration — MWAA"]

    DAG["warehouse_daily_batch_pipeline<br/>POS + returns → dbt finance → WAP publish"]

  end



  subgraph SERVE["Serving"]

    SV["serving.* · App Runner dashboard"]

    BI["BI / Finance / Marketing"]

  end



  POS --> POSJOB

  INV --> KINV

  CLK --> KCLK



  KINV --> FINV_B

  KINV --> FINV

  KCLK --> FCLK




  FCLK --> BRZ

  FINV_B --> BRZ

  FINV --> SLV

  POSJOB --> BRZ



  BRZ --> EXT

  BRZ --> SPK

  SPK --> SLV

  SLV --> INT

  EXT --> STG --> INT

  INT --> FIN

  FIN --> SV

  FIN --> BI

  SV --> BI



  DAG --> POSJOB

  DAG --> STG

  C360 --> STG

```



## Layer Definitions



**Bronze:** Raw, append-only, schema-on-read. Full fidelity. Iceberg on S3.

Raw `*_records` retain binary keys/values, malformed payloads, nulls and repeated
deliveries plus Kafka coordinates. No validation, deduplication or event-time
watermark applies before landing. Legacy `bronze.*_events` is filtered history.

Bronze partitions use UTC ingestion date, not business date. Flink checkpoints
track processing progress; Iceberg snapshots identify committed table versions.
Spark records the exact input versions and inventory coverage before writing
outputs. See [ADR-019](docs/decisions/ADR-019-bronze-input-lineage.md).
Snapshot retention is separate from raw-event retention. Cloud Bronze uses
HadoopCatalog pending a coordinated and verified Glue cutover.



**Silver:** Cleaned, deduplicated, schema-enforced. Iceberg on S3 (MoR for

inventory upserts). Flink writes `silver.inventory_hourly`; Spark rebuilds
`silver.inventory_events` from a pinned Bronze snapshot. Both validate the
same inventory contract. `fact_inventory_snapshot` uses canonical events
strictly before the covered hour. `serving.inventory_current_position` adds
committed Flink observations at or after the live cutoff. Finance publishes
the fact and cutoff together. The next Spark run reconciles its starting
frontier against that live control row. See [ADR-012](docs/decisions/ADR-012-inventory-lambda.md)
and the [inventory contracts](docs/data-model/inventory.md).
The Spark identity job (ADR-010) writes `silver.identity_resolution`,
`silver.identity_edges`, `silver.loyalty_link_claims` and
`silver.device_session_associations` hourly from bronze clickstream + POS.
Only verified account-to-loyalty logins merge customers; devices never do
(ADR-003).

Spark pins Bronze snapshots and rebuilds `silver.clickstream_events` and
`silver.inventory_events`, plus quarantine/duplicate audits, before identity.
dbt/GE consume canonical Silver exports from `consumer_current` through
atomically replaced per-table manifests, never Iceberg data-file globs. Flink's
`silver.inventory_hourly` speed layer uses Glue Iceberg directly.
See [ADR-011](docs/decisions/ADR-011-replayable-bronze.md) and
[cloud rollout/replay](docs/runbooks/bronze-replay.md). The independent live
inventory aggregate and historical Gold require separate audited backfills.



**Gold:** Business-ready, Kimball dimensional model. Redshift tables (bronze read

via Spectrum over S3). Finance on **daily** batch; Customer 360 on **hourly** batch.
Gold marts ship with Write-Audit-Publish ([ADR-009](docs/decisions/ADR-009-write-audit-publish.md)):
live Gold is cloned into `finance_pending` / `marketing_pending` /
`summary_pending`, dbt rebuilds tables there, dbt tests audit the pending
copies, and one transaction promotes the DAG-owned set and records a receipt
in `control.dataset_publication_history`.
`marketing.dim_product` is catalog-owned; warehouse facts join the live table
as of each row's business date ([ADR-016](docs/decisions/ADR-016-scd2-as-of-product-joins.md)).
A failing run never touches the tables consumers read.



**Summary:** Reusable daily rollups in schema `summary.*`, each from **one** Gold

fact (no fact-to-fact joins). See `docs/data-model/platform-layers.md`.



**Serving:** App Runner dashboard reads **Gold** tables on Redshift (and local

DuckDB or Iceberg in dev). A dedicated Redis sub-5s path is **deferred** (see ADR-002).



**Semantic layer:** dbt Semantic Layer (MetricFlow) over the `summary.*` tables.

The dashboard runs SQL MetricFlow compiled per dialect, so metrics are defined

once. On-hand is semi-additive and reads the dense `summary.inventory_position_daily`. See ADR-013.



**Metadata:** Separate Redshift database `metadata` (`meta.*`) for catalog,

pipeline runs, freshness, and DQ history — same workgroup, not Glue. See ADR-008.



---



## Technology Choices (Summary)



| Layer | Technology | Rationale |

|---|---|---|

| Message bus | Kafka (MSK) | Decouples producers from all consumers |

| Stream processing | Apache Flink on EMR | Stateful ops, exactly-once, watermarks |

| Graph processing | Spark and bounded union-find on EMR | True connected components for identity (ADR-010) |

| Table format | Apache Iceberg | Engine-agnostic, schema evolution, multi-consumer |

| Data warehouse | Amazon Redshift Serverless | All-AWS, pay-per-use RPUs, Spectrum reads S3 in place (ADR-005) |

| Transformation | dbt Core | Version-controlled SQL, incremental models, lineage |

| Orchestration | Airflow (MWAA) | Daily finance + hourly marketing DAGs |

| Quality | dbt tests + GE + pytest | Gold gate (dbt tests), Silver event contract (GE), code contracts (pytest) |

| IaC | Terraform | Reproducible infra, maps to existing team skills |



Full rationale per decision: see `docs/decisions/` ADRs.


---



## Latency SLAs (as implemented)


| Pipeline | Latency | Mechanism |

|---|---|---|

| Inventory → Bronze | < 30 seconds | Flink continuous → Iceberg |

| Inventory → Silver | < 10 minutes | Flink hourly snapshot job |

| Inventory → Dashboard | Batch (daily/hourly Gold) | App Runner → Redshift `fact_inventory_snapshot` |

| Clickstream → Bronze | < 30 seconds | Flink raw capture → Iceberg |

| POS → Gold (fact_sales) | T + 8 hours | `warehouse_daily_batch_pipeline` → dbt |

| Customer 360 refresh | < 75 minutes | `marketing_hourly_customer_360_pipeline` → dbt marketing marts |



> **Deferred:** Flink → Redis sub-5s inventory dashboard (ADR-002 original target).

> Revisit when operational SLA requires sub-minute store-floor actions.



---



## Cost Summary (100GB scale, ap-southeast-1)



| Component | Optimized Monthly Cost |

|---|---|

| S3 storage (all tiers) | $430 |

| Redshift managed storage | $100 |

| EMR / Flink (Spot) | $330 |

| Redshift Serverless compute (RPU) | $3,108 |

| MSK (Serverless) | $400 |

| Data transfer | $200 |

| Monitoring/misc | $100 |

| **Total** | **~$4,668** |



Redis ($80/mo) excluded until the sub-5s path is implemented.



Full model: [docs/decisions/ADR-004-cost-model.md](./docs/decisions/ADR-004-cost-model.md)

