"""
SCD2 product refresh DAG.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from alerting import notify_task_failure
from dbt_selectors import CATALOG_LIVE_MODELS, select
from metadata_airflow import (
    dbt_task_bash,
    on_dag_failure,
    on_dag_start,
    on_dag_success,
)
from row_count_reconciliation import (
    reconcile_gold_row_counts_task,
    save_row_count_baseline_task,
)
from pos_delivery import pos_delivery_check
from wap_publish import DIM_PRODUCT_TABLES, clone_dim_product_task, publish_dim_product_task

WAP_VARS = '{"wap_phase": "pending"}'
# int_product_catalog builds live (intermediate is never WAP-routed);
# dim_product builds into marketing_pending.
SELECT = select(CATALOG_LIVE_MODELS, "dim_product")

OWNED_TABLES = [f"{schema}.{table}" for schema, table in DIM_PRODUCT_TABLES]

DAG_DOC_MD = """
## catalog_daily_product_scd2_refresh

Refreshes `marketing.dim_product` (the only SCD Type 2 dimension in the
platform, per `docs/data-model/dimensional-model.md`).

### Purpose
Re-processes the dim_product dbt model once a day at 00:00 UTC so that
product catalog changes (price, category, brand, status) are captured as
new SCD2 rows with `valid_from = now()` and the prior row is closed out
with `valid_to = now()` and `is_current = false`.

### Refresh frequency (ADR-014)
Product attributes are assumed to change rarely and POS reporting is daily,
so one refresh a day is enough. SCD2 keeps the version observed at each
refresh: if a product changes twice between refreshes, only the later state
is recorded. The source is the generated `reference.product_master` seed,
not a delivered daily feed, so a run only adds versions when that seed
changes. Intraday history and change data capture are deferred.

### Sole owner of marketing.dim_product
This DAG is the only writer of `marketing.dim_product` and of its
`marketing_pending` twin (ADR-009). `warehouse_daily_batch_pipeline` reads the
last published version through the `wap_live_ref` dbt macro rather than
rebuilding it, so the two DAGs never write each other's pending table.

### Ordering with finance
`warehouse_daily_batch_pipeline` runs at 01:15 UTC and waits up to two hours
for this DAG's `wap_publish_dim_product` of the same day. If this run fails
or is late, finance alerts and continues on the last published version.

### Why separate from warehouse_daily_batch_pipeline
- Clear ownership of the one SCD2 dimension, and independent recovery: a
  failed catalog run is re-run alone without rebuilding finance.
- Its WAP audit blocks a bad catalog change before any consumer reads it.

### Idempotency
`dbt run --select dim_product` uses `incremental_strategy='delete+insert'`
with `unique_key='product_key'` for SCD2 close-out rows. Re-running for the
same effective_from timestamp will close + re-open the same SCD2 row, so
operators should only force-rerun this DAG if the upstream catalog source
has actually changed. There is no full-refresh needed.

### Row-count gate
SCD2 history only grows, so `row_count_reconciliation` blocks the publish when
pending `dim_product` is unreadable or shrank past the threshold against
`gold_row_counts_baseline_catalog`. A deliberate shrink is published only when
the run lists `marketing.dim_product` in the `acknowledge_shrink` param.

### Recovery
If `dbt_test_dim_product` fails:
1. Inspect the failing test (often `dbt_utils.unique_combination_of_columns`
   on `(product_id, valid_from)` or the `valid_to >= valid_from` assertion).
2. Roll back the upstream catalog source if a bad write happened.
3. Re-run the DAG — dbt's incremental model will issue corrective SCD2 rows
   (a new row with `valid_from = now()` for the correct attributes; the
   erroneous row remains in history with `valid_to = now()`).
4. If the bad row has propagated to `fact_sales` (its `product_key` FK now
   points at the erroneous SCD2 row), re-run `warehouse_daily_batch_pipeline` for the
   affected date partition.

### Related
- `docs/decisions/ADR-014-catalog-refresh-frequency.md`
- `docs/decisions/ADR-009-write-audit-publish.md`
- `transformation/dbt_project/models/marts/marketing/dim_product.sql`
"""

with DAG(
    dag_id="catalog_daily_product_scd2_refresh",
    max_active_runs=1,
    default_args={
        "owner": "data-platform",
        "start_date": datetime(2024, 1, 1),
        "retries": 2,
        "retry_delay": timedelta(minutes=10),
        "execution_timeout": timedelta(minutes=30),
        "on_failure_callback": notify_task_failure,
    },
    schedule_interval="0 0 * * *",
    catchup=False,
    tags=["dbt", "scd2", "daily"],
    doc_md=DAG_DOC_MD,
    params={
        "acknowledge_shrink": Param(
            [],
            type="array",
            items={"type": "string"},
            description="Owned schema.table names allowed to shrink in this run (row-count gate).",
        ),
    },
    on_success_callback=on_dag_success,
    on_failure_callback=on_dag_failure,
) as dag:
    pin_pos_delivery = pos_delivery_check("pin_pos_delivery")
    verify_pos_delivery = pos_delivery_check("verify_pos_delivery", after_read=True)

    metadata_start = PythonOperator(
        task_id="metadata_start",
        python_callable=on_dag_start,
    )
    # WAP step 1: clone live marketing.dim_product into marketing_pending. This
    # is what preserves SCD2 history — a pending schema that starts empty would
    # make is_incremental() false and rebuild the dimension as current-only rows.
    clone_dim_product = PythonOperator(
        task_id="wap_clone_live_to_pending",
        python_callable=clone_dim_product_task,
    )

    refresh_dim_product = BashOperator(
        task_id="dbt_run_dim_product",
        bash_command=dbt_task_bash(f"run --select {SELECT} --vars '{WAP_VARS}'"),
    )

    test_dim_product = BashOperator(
        task_id="dbt_test_dim_product",
        bash_command=dbt_task_bash(f"test --indirect-selection buildable --select {SELECT} --vars '{WAP_VARS}'"),
    )

    row_count_reconcile = PythonOperator(
        task_id="row_count_reconciliation",
        python_callable=reconcile_gold_row_counts_task,
        op_kwargs={"scope": "catalog", "tables": OWNED_TABLES, "save_baseline": False},
    )

    publish_dim_product = PythonOperator(
        task_id="wap_publish_dim_product",
        python_callable=publish_dim_product_task,
    )

    save_baseline = PythonOperator(
        task_id="save_row_count_baseline",
        python_callable=save_row_count_baseline_task,
    )

    (
        metadata_start
        >> pin_pos_delivery
        >> clone_dim_product
        >> refresh_dim_product
        >> test_dim_product
        >> row_count_reconcile
        >> verify_pos_delivery
        >> publish_dim_product
        >> save_baseline
    )
