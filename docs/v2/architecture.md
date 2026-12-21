# 4. Physical execution architecture

The runnable V2 slice is the warehouse-first baseline (Option A):

```text
Python fixture deliveries → versioned Parquet + manifest
  → isolated DuckDB Bronze → dbt candidate models and gates
  → one DuckDB publication transaction per domain → CLI report
```

Python validates file delivery and records outcomes; dbt owns business
canonicalization, quality assertions and dimensional SQL. No Docker, AWS,
Airflow, Kafka, Flink, Spark, Iceberg, MetricFlow or GE process is needed to
run the local path. Dependencies are Python, DuckDB and dbt Core with the
DuckDB adapter. Finance and inventory are independently recoverable.
Marketing reads a published finance release at the same business cutoff, and
its candidate records that input publication's identity.

The demo deliberately rebuilds a small domain from its pinned full delivery.
That makes replay straightforward and prevents corrections from being missed
by lookback windows. It does **not** show that entire history should be rebuilt
on Redshift. SQL tests run against disposable candidates. Only after they
pass does one transaction replace the domain's published tables, write
source-vs-warehouse finance controls, and advance its release record.
`audit.pipeline_run` records success, no-op or failure;
`audit.reconciliation_result` records finance measures and their differences;
`audit.publication` records the active release and business cutoff.

## What would justify another engine?

Start with Redshift staging and dbt for POS, no Spark or Flink. Use
representative daily and correction-window inputs to compare Redshift SQL
with Spark for inventory and clickstream. Compare end-to-end wall time,
resource cost, failure recovery, correction parity, and input-file handling.
If there is a measured need, use shared Spark code with independent inventory
and clickstream entry points. Keep financial and inventory measures in dbt.
Keep S3 for durable raw history; retain Iceberg only if snapshot-based
replay, table evolution or update scale justifies its operation.

## Gates before replacing V1

1. Establish matched input and output controls for a V1 baseline. Compare
   totals, historical stock positions, consent states and failed publication.
2. Deploy a parallel finance workflow on Redshift only after proving
   incremental corrections, locking/atomicity and release observability in
   the real warehouse. Do not copy DuckDB transaction assumptions to AWS.
3. Confirm daily inventory/marketing SLAs and prove batch-source completeness.
   Compare late/missing delivery cases, returns, historical lookups, stock
   resets, identity and consent at point of use before switching consumers.
4. Move unique GE checks into contracts or dbt before retiring its runtime.
   Retire streaming and lakehouse infrastructure only after its consumers,
   replay responsibilities and recovery procedures have an approved home.

V1 Terraform, Airflow and dashboards remain available. A production
`retail_daily`/`retail_backfill` workflow, translated Redshift SQL and
performance comparison, Streamlit V2 and cloud infrastructure changes are
follow-on work. This demo makes none of those deployment claims.
