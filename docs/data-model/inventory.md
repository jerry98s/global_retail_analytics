# Inventory contracts and replay example

Stock at a product and store is the last published canonical balance plus movements from Flink windows that the published cutoff leaves open.

```mermaid
flowchart LR
    K[Kafka inventory.events.v1] --> B[Flink raw capture]
    B --> I[Iceberg bronze.inventory_records]
    I --> S[Daily Spark on pinned Bronze]
    K --> F[Flink validation and windows]
    F --> H[Iceberg silver.inventory_hourly]
    S --> E[Canonical events and coverage]
    E --> D[dbt pending fact, summaries and cutoff]
    D -->|Audit and WAP commit| G[Live inventory release]
    G --> P[Published Kafka frontier]
    P --> S
    G --> V[Current position]
    H --> V
```

## Datasets

| Dataset | Grain and source | Owner, refresh and consumers |
|---|---|---|
| Kafka `inventory.events.v1` | Inventory envelope per delivered topic, partition and offset | Inventory producer, continuous. Both Flink jobs read it with independent consumer groups. |
| `bronze.inventory_records` | One captured raw delivery, original bytes and transport coordinates. The same Kafka offset may occur again after transport replay. | Flink Bronze, checkpoint commits. Spark pins one snapshot. |
| `silver.inventory_hourly` | UTC window × natural product × natural store. Local short windows can project to the same hour key. | Flink speed job, checkpoint commits. Serving and reconciliation read the committed snapshot. |
| `silver.inventory_events` | One accepted event per `event_id`. Earliest event time, then Kafka timestamp and transport coordinates decide a conflict. | Daily inventory Spark, complete replacement from pinned Bronze. Warehouse staging and evidence queries. |
| `silver.inventory_quarantine`, `silver.inventory_duplicates`, `silver.inventory_offset_gaps` | Invalid delivery with reason, excluded duplicate delivery with classification, and missing transport interval. | Daily inventory Spark. Audit evidence and replay investigation. |
| `silver.inventory_partition_coverage`, `silver.inventory_cutoff` | One row per expected partition, plus one row per run binding coverage and the candidate exclusive hour to the Bronze snapshot. | Daily inventory Spark. Finance staging and audits. |
| `staging.stg_inventory_events` and `intermediate.int_inventory_cutoff` | Cast canonical event and cutoff fields at their upstream grains. | Warehouse DAG, daily and on replay. |
| `intermediate.int_inventory_hourly`, `intermediate.int_inventory_reconciliation_hourly` | UTC hour × natural product × natural store. The first holds covered canonical sums and counts. The second compares movements to Flink. | Warehouse DAG, daily. Fact construction and movement audit. |
| `reference.inventory_opening_balance` | One opening count per natural product/store. The fixture defines the opening at the start of represented movement history. | Governed reference seed. Fact, dense summary and serving. |
| `finance.fact_inventory_snapshot` | `(snapshot_date_key, snapshot_hour, product_id, store_key)` with accepted movements or retained zero-movement observations. `product_key` is the resolved SCD2 version or `-1`. | Warehouse DAG, daily. Pending keyed replacement followed by finance WAP. Summaries and operational serving. |
| `summary.inventory_daily_product_store` | Sparse `(snapshot_date_key, product_id, product_key, store_key)` with the latest observed balance per day and version. The natural ID separates unmapped products that share key `-1`. | Warehouse DAG, complete candidate rebuild and finance WAP. Product-version drilldown. Rekeying replaces obsolete version rows. |
| `summary.inventory_position_daily` | Dense `(snapshot_date_key, product_id, store_id)` for completed days. | Warehouse DAG, finance WAP. Dashboard and semantic on-hand, availability and stockout metrics. |
| `control.inventory_publication` | One row binding the live inventory run, Bronze snapshot, exclusive cutoff, coverage status and WAP timestamp. | Warehouse DAG, in the fact and summaries transaction. Serving, recovery and publication freshness. |
| `inventory_frontier/run=<id>.json` and `published.json` | Candidate manifest per Spark run and one live pointer. Per-partition end offsets and cumulative accepted retention losses. | Spark produces the candidate. The warehouse runner reconciles the pointer against live control before Spark and after WAP. |
| `serving.inventory_current_position` | One row per natural product/store across opening balances, live facts and eligible provisional windows. | dbt view, reads the live release and the speed snapshot at query time. DuckDB sees the last bridge refresh. |
| `meta.pipeline_signal` / WAP evidence | Per-execution signal such as `inventory_spark_held`, and publication evidence for written tables. | Existing metadata collector. A held inventory run can have a successful POS release and old inventory freshness. |

The hourly running balance uses opening units plus cumulative deltas.
A product category change can rekey historical facts without resetting the
natural-product balance. A missing product version retains its movements
under `-1` and produces a warning. The movement-to-fact test blocks publication
if an allowed movement or quantity is missing. Unknown required store keys
still fail the fact audit. Rebuilding an older day recomputes later balances.
Hours whose movements were removed remain as zero-delta observations on
incremental replay, with event count zero.

`had_movement` is the historical flag for the presence of a fact observation.
Use `movement_event_count > 0` for actual events and `qty_delta_day <> 0` for
net change. `qty_received_hour` sums **all positive deltas**, including
eligible adjustments and transfers. Available units are `greatest(on_hand, 0)`.
On-hand remains visible below zero. Stockout hours estimate time at or below
zero by carrying each hourly balance until the next observation. Only hourly
boundaries are known.

The opening seed lacks an authoritative physical count timestamp or assortment
start date. Its effective boundary is the start of the represented ledger.
To import older history, obtain a balance preceding the earliest included
movement or provide an authoritative count boundary and restrict movements to
that boundary. Recomputing from an already inclusive opening count would
double-count older movements. Changes to the opening count require a full
history recomputation and audit.

## Example for PROD-0001 at STORE-001

The reference opening balance is **115**. Times are UTC in 2026. The executable
fixtures use UUIDs. E1 through E6 below are labels for readability. Other
partitions are healthy, and other activity advances Flink's watermark.

| Offset | Delivery | Event UTC | Kafka UTC | Delta | Outcome |
|---:|---|---|---|---:|---|
| 100 | E1 | Nov 20 09:10 | Nov 20 09:10 | -5 | Accepted |
| 101 | E2 | Nov 20 09:25 | Nov 20 09:25 | +10 | Accepted |
| 102 | E1 | Nov 20 09:10 | Nov 20 09:30 | -5 | Business duplicate, separate transport offset |
| 103 | E3 | Nov 20 10:05 | Nov 20 10:05 | -3 | Accepted |
| 104 | E5 | Nov 21 11:05 | Nov 21 11:05 | -2 | Accepted |
| 105 | E4 | Nov 20 09:45 | Nov 21 12:10 | +4 | Spark accepts the correction after the Flink window closes |
| 106 | BAD | Nov 21 12:15 | Nov 21 12:15 | -8 | `missing_scanner_id`, excluded from both movement paths |
| 107 | E6 | Nov 22 08:10 | Nov 22 08:10 | +3 | Accepted |

Bronze keeps every delivery, including 102 and 106. At R2 the partition's
scoped snapshot has seven records. Canonical Silver and staging have five
events. The duplicate and quarantine exports have one each. Flink commits
`(20261120,09,+5)`, `(20261120,10,-3)`, `(20261121,11,-2)` and then
`(20261122,08,+3)`. A conflicting copy with the same ID and different
payload is separately classified as `payload_conflict` by Spark.

| Run | Required offset interval for this example partition | Candidate and published exclusive cutoff | Published balance |
|---|---|---:|---:|
| R1 | `[100,104)` | 2026112100 | 117 |
| R2 | `[104,107)` | 2026112200 | 119 |
| R3 | `[107,108)` | 2026112300 | 122 |
| R4 | `[108,108)` | 2026112400 | 122 |

This partition already has a proven frontier of 100 before R1. On a new
installation the interval starts at zero. R2 coverage has zero missing
offsets and `COMPLETE` status. Its pending control row carries `R2`,
the pinned snapshot ID and `2026112200`. WAP makes that row and the matching
fact visible together, stamps `published_at`, then the operator copies
`run=R2.json` (partition end 107) to `published.json`.

| R2 canonical hour | Events | Net units | Positive units | Flink units | Late correction | Unexplained | Fact balance |
|---|---:|---:|---:|---:|---:|---:|---:|
| Nov 20 09 | 3 | +9 | 14 | +5 | +4 | 0 | 124 |
| Nov 20 10 | 1 | -3 | 0 | -3 | 0 | 0 | 121 |
| Nov 21 11 | 1 | -2 | 0 | -2 | 0 | 0 | 119 |

| Serving phase | Live run | Published units | Provisional units | Current units |
|---|---|---:|---:|---:|
| Before R2 WAP | R1 | 117 | -2 | 115 |
| After R2 WAP | R2 | 119 | 0 | 119 |
| E6 window commits | R2 | 119 | +3 | 122 |
| After R3 WAP | R3 | 122 | 0 | 122 |

The sparse summary includes Nov 20, 21 and 22. R4's dense series adds the
quiet day, so the end-of-day balance remains usable for trend reporting.

| Date | Ending units | `had_movement` | `movement_event_count` | `qty_delta_day` |
|---|---:|---|---:|---:|
| Nov 20 | 121 | true | 4 | +6 |
| Nov 21 | 119 | true | 1 | -2 |
| Nov 22 | 122 | true | 1 | +3 |
| Nov 23 | 122 | false | 0 | 0 |

Example operational evidence is `inventory_spark_held=0` for the successful R2
Spark step and WAP records for the four inventory tables after publication.
The Flink snapshot timestamp comes from Iceberg and the last eligible
observation comes from the serving row. They describe distinct events.
See the [operations and recovery procedure](../runbooks/inventory-publication.md).
