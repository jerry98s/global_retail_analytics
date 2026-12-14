"""
Hourly Customer 360 refresh DAG.
Runs Spark identity resolution (EMR) → WAP clone live→pending →
clickstream/POS staging → C360 intermediate → marketing marts (pending) →
audits → WAP publish → C360 view refresh, on an hourly cadence
(ADR-002 ~75min SLA).

Identity resolution (ADR-010): the Spark job
`spark/identity_resolution/identity_resolution_job.py` rebuilds
`silver.identity_resolution` (Iceberg) from bronze clickstream and the
daily POS loyalty-id extract before
dbt runs; `int_identity_resolution` is a thin view over that source, so the
rest of the C360 chain is unchanged.

Write-Audit-Publish (ADR-009): live marketing/summary Gold is cloned into
`marketing_pending` / `summary_pending`, dbt rebuilds the marts there
(`wap_phase='pending'`), dbt tests audit them, and they are promoted to live only
on success. A failing run leaves live `marketing` / `summary` untouched. The
clone is what lets the incremental models resume from prior state.

The audit gate here is dbt tests plus the row-count gate on this DAG's pending
tables (baseline `gold_row_counts_baseline_marketing`). An expected shrink, such
as a full rebuild that drops merged customers, is published only when the run
lists the table in the `acknowledge_shrink` param. Great Expectations checks
the Silver event contract hourly via `quality_hourly_ge_checkpoint`.

Owns marketing Gold: dim_customer, fact_customer_session, identity_graph,
customer_360_view, serving.customer_360_serving, plus the live clickstream
staging and identity/session/RFM/consent intermediates
(`plugins/dbt_selectors.py`). RFM reads one committed loyalty financial release from the warehouse
DAG; the Marketing candidate records the release it read and the exact Spark attempt.
Finance facts remain on warehouse_daily_batch_pipeline;
dim_product SCD2 + int_product_catalog stay on
catalog_daily_product_scd2_refresh. Also builds
`summary.sessions_daily_platform`.

Each dbt task syncs its own copy of the project (`dbt_task_bash`). Failed
tasks alert through SNS (`alert_topic_arn`).

Enable MWAA and set the same Redshift Variables as warehouse_daily_batch_pipeline,
plus `emr_cluster_id`, `bronze_iceberg_warehouse`, `silver_iceberg_warehouse`,
`checkpoints_bucket`, and `pos_loyalty_ids_s3_path` for the Spark step.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.sensors.emr import EmrStepSensor
from airflow.sensors.python import PythonSensor

from alerting import notify_task_failure
from dbt_selectors import MARKETING_LIVE_MODELS, MARKETING_MART_SELECT, select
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
from spark_steps import (
    IDLE_POKE_INTERVAL,
    IDLE_TIMEOUT,
    SPARK_EXECUTION_XCOM,
    spark_step,
    submit_spark_step_task,
    wait_spark_idle_task,
)
from spark_steps import POOL as SPARK_POOL
from wap_publish import MARKETING_TABLES, clone_marketing_task, publish_marketing_task

# WAP: owned staging + intermediate write in place; marketing/summary mart
# *tables* route to *_pending via wap_phase. Exclusions:
#   dim_product — owned by catalog_daily_product_scd2_refresh.
#   customer_360_view / customer_360_serving — views are never published, so they
#   are built after publish (SELECT_SERVING) against live tables.
SELECT_PENDING = (
    select(MARKETING_LIVE_MODELS, MARKETING_MART_SELECT)
    + " --exclude dim_product customer_360_view"
)
VARS_PENDING = (
    '{"wap_phase": "pending", "spark_execution_id": "'
    "{{ ti.xcom_pull(task_ids='spark_identity_resolution', key='" + SPARK_EXECUTION_XCOM + "') }}\"}"
)

SELECT_SERVING = "customer_360_view customer_360_serving"

OWNED_TABLES = [f"{schema}.{table}" for schema, table in MARKETING_TABLES]

DEFAULT_ARGS = {
    "owner":               "data-platform",
    "depends_on_past":     False,
    "start_date":          datetime(2024, 1, 1),
    "retries":             1,
    "retry_delay":         timedelta(minutes=5),
    "execution_timeout":   timedelta(minutes=45),
    "on_failure_callback": notify_task_failure,
}

with DAG(
    dag_id           = "marketing_hourly_customer_360_pipeline",
    default_args     = DEFAULT_ARGS,
    schedule_interval= "0 * * * *",
    catchup          = False,
    max_active_runs  = 1,
    tags             = ["batch", "marketing", "hourly"],
    doc_md           = __doc__,
    params           = {
        "acknowledge_shrink": Param(
            [],
            type="array",
            items={"type": "string"},
            description="Owned schema.table names allowed to shrink in this run (row-count gate).",
        ),
    },
    on_success_callback = on_dag_success,
    on_failure_callback = on_dag_failure,
) as dag:

    metadata_start = PythonOperator(
        task_id="metadata_start",
        python_callable=on_dag_start,
    )

    # ADR-010: refresh silver.identity_resolution (Iceberg) before dbt reads
    # it. Batch step — the DAG waits for COMPLETED, unlike the long-running
    # streaming Flink steps.
    # Hourly mode: clickstream, the Flink inventory_hourly export, and identity.
    # Inventory canonicalization runs daily on the warehouse DAG. Both DAGs
    # wait for an idle cluster and submit in the emr_spark pool only when no
    # other Spark step is pending or running, so the two jobs never overlap.
    wait_spark_idle = PythonSensor(
        task_id         = "wait_emr_spark_idle_hourly",
        python_callable = wait_spark_idle_task,
        op_kwargs       = {"cluster_id": "{{ var.value.emr_cluster_id }}"},
        mode            = "reschedule",
        poke_interval   = IDLE_POKE_INTERVAL.total_seconds(),
        timeout         = IDLE_TIMEOUT.total_seconds(),
    )

    spark_identity = PythonOperator(
        task_id         = "spark_identity_resolution",
        python_callable = submit_spark_step_task,
        op_kwargs       = {
            "cluster_id": "{{ var.value.emr_cluster_id }}",
            "steps":      [spark_step("hourly")],
            "track_execution_attempt": True,
            "identity_link_manifest": "{{ var.value.get('identity_link_manifest_uri', '') }}",
            "identity_link_sha256": "{{ var.value.get('identity_link_manifest_sha256', '') }}",
        },
        pool            = SPARK_POOL,
    )

    wait_spark_identity = EmrStepSensor(
        task_id       = "wait_spark_identity_resolution",
        job_flow_id   = "{{ var.value.emr_cluster_id }}",
        step_id       = "{{ task_instance.xcom_pull('spark_identity_resolution')[0] }}",
        target_states = {"COMPLETED"},
        poke_interval = 30,
        timeout       = 1800,
        pool          = SPARK_POOL,
    )

    # WAP step 1: clone live marketing/summary Gold into the pending schemas so
    # the incremental models resume from prior state instead of full-refreshing.
    wap_clone = PythonOperator(
        task_id         = "wap_clone_live_to_pending",
        python_callable = clone_marketing_task,
    )

    dbt_run_pending = BashOperator(
        task_id      = "dbt_customer_360_write_pending",
        bash_command = dbt_task_bash(
            f"run --select {SELECT_PENDING} --vars '{VARS_PENDING}'"
        ),
    )

    dbt_test_pending = BashOperator(
        task_id      = "dbt_customer_360_audit_pending",
        bash_command = dbt_task_bash(
            f"test --indirect-selection buildable --select {SELECT_PENDING} --vars '{VARS_PENDING}'"
        ),
    )

    # Publish gate: an owned table that cannot be read, or shrank without an
    # acknowledge_shrink entry, fails here.
    row_count_reconcile = PythonOperator(
        task_id          = "row_count_reconciliation",
        python_callable  = reconcile_gold_row_counts_task,
        op_kwargs        = {"scope": "marketing", "tables": OWNED_TABLES, "save_baseline": False},
    )

    wap_publish = PythonOperator(
        task_id         = "wap_publish_marketing",
        python_callable = publish_marketing_task,
    )

    # Runs only after a successful publish, so the next gate compares against
    # counts that actually went live.
    save_baseline = PythonOperator(
        task_id         = "save_row_count_baseline",
        python_callable = save_row_count_baseline_task,
    )

    # Build the C360 views against the freshly published live marketing Gold.
    # Views are not WAP-published, so this is the only place they are created
    # and tested; a failing grain test fails the task after the publish.
    dbt_serving = BashOperator(
        task_id      = "dbt_customer_360_serving_refresh",
        bash_command = dbt_task_bash(f"build --select {SELECT_SERVING}"),
    )

    (
        metadata_start
        >> wait_spark_idle
        >> spark_identity
        >> wait_spark_identity
        >> wap_clone
        >> dbt_run_pending
        >> dbt_test_pending
        >> row_count_reconcile
        >> wap_publish
        >> [save_baseline, dbt_serving]
    )
