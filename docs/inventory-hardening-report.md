# Inventory hardening engineering report

## Baseline and findings

Reviewed `local-testing-version` at `d7020b1` against
`7fc57bea417857a33fd479c5ab13b609de0891b1`. The direct Iceberg speed path,
live cutoff in serving, pinned canonical Bronze snapshots and Spark-failure
exclusions in the warehouse DAG were already present.

| Finding | Decision |
|---|---|
| A malformed record could move provisional stock before Spark quarantined it. | Share the raw-payload contract and validate before Flink assigns event time or watermarks. Keep the independent raw Bronze sink. |
| A valid movement with a missing catalog mapping could disappear once the cutoff absorbed the Flink hour. | Retain the natural product ID with surrogate key `-1`, rekey from the SCD2 catalog when the version is available, and reconcile candidate facts to canonical hours and event counts. |
| Spark could bootstrap from mutable Silver and skip an unpublished offset range. Kafka timestamp interpolation could advance a cutoff on unproven evidence. | Repair the published pointer from the live control row, sample Kafka end offsets before pinning Bronze, hold on evidence gaps and carry the acknowledged retention ledger forward. |
| Spark-held inventory could still appear in finance WAP freshness records. | Omit inventory from the held run's clone, audits, WAP and new row-count observations. Keep its previous baseline and canonical publication time. |
| The local Iceberg bridge scanned manifest bytes for strings. | Read Avro manifest entries from one pinned snapshot and reject unsupported row-level deletes. Use the same reader in the optional local dashboard. |
| An out-of-cutoff retained fact observation could mask a provisional contribution. | Bound canonical facts strictly below the live cutoff and include Flink observations at or above it. Expose the cutoff, run, publication timestamp and observation separately. |

Before the change, provisional inputs could bypass the canonical validation
rules, and uncommitted or incomplete evidence could influence the next
publication. After the change, the speed path validates before aggregation,
the canonical path proves its coverage and quantities before WAP, and
serving reads the two committed sources against the same live boundary.

## Change map and contracts

| Area | Files |
|---|---|
| Streaming and canonical | `streaming/flink_jobs/inventory_silver_job.py`, `spark/identity_resolution/{event_contract,kafka_frontier,identity_resolution_job}.py`, and Flink submit packaging |
| Publication and recovery | Warehouse DAG, `orchestration/airflow/plugins/{spark_steps,inventory_frontier,row_count_reconciliation,wap_publish}.py`, local runner, and `scripts/common/metadata_observer.py` |
| Committed snapshot reads | `scripts/local/load_iceberg_to_duckdb.py`, `pyproject.toml`, `uv.lock`, CI, dashboard data/view and optional Compose configuration |
| Model contracts | Inventory hourly aggregate, fact, control, sparse and dense summaries, serving model, and metadata catalog. The two added dbt tests reconcile movement counts and units, and warn on unknown product versions. |
| Regression fixtures | `tests/integration/{verify_bronze_replay,verify_flink_inventory_dedup,verify_inventory_lambda}.py`, unit tests and inventory dbt unit fixtures |
| Architecture and operations | README, architecture, branch guide, dbt rule, ADRs 012/016/017, ERD, dimensional model, table catalog and runbooks |

The [inventory data model and sample records](data-model/inventory.md)
cover all existing boundaries and the R1–R4 replay. The revised sparse
summary includes `product_id` in its key and rebuilds from the candidate
fact. This keeps distinct unresolved products separate and replaces
superseded catalog versions. It writes the full sparse candidate each run.
The canonical fact and dense summary retain keyed writes and full-history
computation. The [runbook](runbooks/inventory-publication.md) covers
publication evidence, recovery, and the dev cloud integration gate.

## Verification and failure recovery

Commands used the repository root for Python tests and
`transformation/dbt_project` for dbt. dbt ran against isolated profiles and
DuckDB files created by the integration fixtures.

| Check | Command and evidence |
|---|---|
| Python unit suite | `.\.venv\Scripts\python.exe -m pytest tests/unit/ -q -m unit` exited 0 with 607 passed and 42 deselected. Includes parser, coverage, frontier recovery, held WAP and committed Avro manifest tests. |
| DuckDB daily replay and WAP | `.\.venv\Scripts\python.exe -m pytest tests/integration/verify_inventory_lambda.py -m integration_duckdb -q --basetemp .local/scratch/inventory-wap-final` exited 0 with 2 passed. Intentional movement deletion and mixed Silver run IDs both left the live release intact. |
| dbt inventory unit suite | `dbt test --profiles-dir <isolated-profile-dir> --target local --threads 1 --select int_inventory_hourly,test_type:unit fact_inventory_snapshot,test_type:unit inventory_position_daily,test_type:unit inventory_current_position,test_type:unit inventory_publication,test_type:unit` exited 0 with 12 passed. |
| Spark replay and pinned Iceberg snapshots | `.\.venv\Scripts\python.exe tests/integration/verify_bronze_replay.py --iceberg` with PySpark 3.4.1 and the Iceberg 1.4.3 Spark runtime in scratch exited 0. R2 had 7 captured records, 5 accepted events, 1 duplicate and 1 quarantine. Repeat promotion preserved Bronze snapshots. |
| Static checks | Scoped Ruff, PowerShell parse, Docker Compose configuration, `uv lock --check` and `git diff --check` exited 0. |

The R1–R4 DuckDB replay verified 115, 119, 122 and 122 units in serving.
Daily positions ended at 121, 119, 122 and 122 units. It proved that a
missing product version survives canonical handoff, rekeying preserves its
balance, and movement removal clears the retained hour's count and delta.
WAP and pointer tests exercise transactional rollback, rejection of an
unaudited candidate, a POS-only release preserving inventory freshness, and
recovery after Gold commits before pointer promotion.

The bounded Flink window fixture and live Kafka-to-Flink checkpoint replay
remain unexecuted because the Docker engine was unavailable. The Spark and
DuckDB tests used isolated records. Managed Airflow, EMR Flink, Glue and
Redshift still require the dev procedure below.

## Local measurements

The existing local lake supplied one committed slice. A 30-day benchmark
reused the 8,993 accepted event rows with controlled event times and unique
IDs, for 269,790 inputs. The local 10,000-pair opening seed was unchanged.
These measurements describe the local fixtures.

| Measurement | Result |
|---|---:|
| Pinned Bronze snapshot | 9,000 rows, 4 live Parquet files, 402,582 bytes |
| Spark canonicalization and all three result counts, local two-worker session | 25.974 s, excluding JVM start, prior raw count and output writes |
| Canonical reconciliation on that snapshot | 8,993 accepted, 7 duplicates, 0 quarantined, net +1,630 units. Accepted count and net units match the archived canonical snapshot. |
| Archived canonical snapshot | 200 live Parquet files, 1,470,077 bytes |
| Committed Flink snapshot read into DuckDB | 2,342 rows, 2 files, 11,480 bytes. 21.29 ms first load, 9.57 ms second load. |
| 30-day canonical hourly aggregate | 178,200 rows, 0.287 s dbt model time |
| 30-day running-balance fact | 178,200 rows, 0.367 s dbt model time |
| 30-day sparse summary | 178,200 rows, 0.235 s initial candidate model time |
| 30-day dense grid | 300,000 rows, 0.823 s dbt model time |
| Eight-model dbt candidate build | 2.465 s reported by dbt, excluding publication and process setup |

Serving measurement used 11 warm single-threaded DuckDB executions per
query, including Python result fetch. The baseline serving SQL and the
hardened SQL matched on all shared columns for the all-mapped fixture.

| Serving variant | Rows | Median |
|---|---:|---:|
| Baseline SQL on existing shared columns | 10,000 | 108.553 ms |
| Hardened SQL on the same columns | 10,000 | 105.957 ms |
| Hardened SQL including new provenance fields | 10,000 | 112.957 ms |
| Latest-position prototype with full serving output | 10,000 | 69.512 ms |

The prototype produced zero differences across all output columns. Building
it took 99.798 ms and the compressed Parquet sample occupied 37,723 bytes.
It included opening-only pairs and used the published cutoff. The roughly
43 ms local query saving is insufficient evidence for a new WAP asset at
this scale without a measured operating workload or Redshift latency target.

## Deferred designs and deployment gate

- `finance.inventory_latest_position` would be finance-owned at
  `(product_id, store_id)`. A retryable build would publish with the same fact
  and cutoff, including opening-only pairs, negative units and run ID.
  The prototype stayed in scratch.
- A daily movement rollup could reuse day/product/store totals for a concrete
  consumer. Hourly facts are still required for stockout estimation. Keep
  both summaries for their distinct sparse and dense consumers.
- A checkpoint would represent a validated balance at an exclusive hour
  per natural pair. Corrections to event time, quantity, pair assignment,
  removal or opening balances would invalidate affected checkpoints and
  require replay from an earlier valid boundary. Retain the full-history
  reconstruction as the reference. The sample workload leaves this and
  incremental canonicalization deferred.
- Full post-Spark POS isolation would need independent candidates and gates.
  Spark and its preflight already hold independently. The combined dbt and
  WAP failure boundary still preserves the previous release for both domains.
- Cloud readiness depends on the live Flink validator, watermark and
  checkpoint restore, Glue/IAM/Lake Formation permissions, Redshift Iceberg
  visibility and serving parity, and MWAA failure injection. The
  [dev validation commands](runbooks/inventory-publication.md#cloud-integration-gate)
  identify the evidence required for deployment.
