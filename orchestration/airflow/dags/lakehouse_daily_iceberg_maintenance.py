"""
Read-only Iceberg maintenance inspection, scheduled daily at 03:00 UTC.

The Spark step inspects snapshots and refs in the configured Hadoop catalogs
and previews maintenance. It does not compact, expire snapshots, drop tags, or
delete orphan files. The schedule and EMR step guard are not an exclusive
window for Flink, Spark, or external readers. There is no Airflow mutation
parameter: enabling destructive scheduling would first require a verified
coordinated catalog, reader/writer exclusion, and tested recovery.

Required Airflow Variables:
  - emr_cluster_id
  - artifacts_bucket
  - bronze_iceberg_warehouse
  - silver_iceberg_warehouse

Preview retention: Bronze 7 days, Silver 30 days, and at least 5 snapshots
on the main branch by default. Any non-main ref blocks expiration on its table.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import boto3
from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.providers.amazon.aws.operators.emr import EmrAddStepsOperator
from airflow.providers.amazon.aws.sensors.emr import EmrStepSensor

from alerting import notify_task_failure
from metadata_airflow import on_dag_failure, on_dag_start, on_dag_success

STEP_NAME = "iceberg-maintenance"
SPARK_PACKAGES = "org.apache.iceberg:iceberg-spark-runtime-3.4_2.12:1.4.3"

DEFAULT_ARGS = {
    "owner":               "data-platform",
    "depends_on_past":     False,
    "start_date":          datetime(2024, 1, 1, tzinfo=timezone.utc),
    "retries":             1,
    "retry_delay":         timedelta(minutes=5),
    "execution_timeout":   timedelta(hours=1),
    "on_failure_callback": notify_task_failure,
}


def _iceberg_maintenance_step() -> dict:
    """EMR step: read-only snapshot and ref inspection."""
    cmd = (
        'aws s3 sync "s3://$1/spark" /opt/spark-maintenance '
        "&& cd /opt/spark-maintenance/maintenance "
        f"&& spark-submit --master yarn --deploy-mode cluster --packages {SPARK_PACKAGES} "
        "iceberg_maintenance.py "
        '--dry-run --bronze-warehouse "$2" --silver-warehouse "$3"'
    )
    return {
        "Name":            STEP_NAME,
        "ActionOnFailure": "CONTINUE",
        "HadoopJarStep": {
            "Jar":  "command-runner.jar",
            "Args": [
                "bash", "-lc", cmd, STEP_NAME,
                "{{ var.value.artifacts_bucket }}",
                "{{ var.value.bronze_iceberg_warehouse }}",
                "{{ var.value.silver_iceberg_warehouse }}",
            ],
        },
    }


def _no_existing_maintenance_step() -> bool:
    """Skip submission while an earlier inspection is active on EMR."""
    cluster_id = Variable.get("emr_cluster_id")
    pages = boto3.client("emr").get_paginator("list_steps").paginate(
        ClusterId=cluster_id,
        StepStates=["PENDING", "RUNNING", "CANCEL_PENDING"],
    )
    for page in pages:
        for step in page.get("Steps", []):
            if step.get("Name") == STEP_NAME:
                state = step.get("Status", {}).get("State", "UNKNOWN")
                print(f"EMR step {step['Id']} is {state}; skipping duplicate maintenance run.")
                return False
    return True


with DAG(
    dag_id              = "lakehouse_daily_iceberg_maintenance",
    default_args        = DEFAULT_ARGS,
    schedule_interval   = "0 3 * * *",
    catchup             = False,
    max_active_runs     = 1,
    tags                = ["iceberg", "maintenance", "lakehouse"],
    doc_md              = __doc__,
    on_success_callback = on_dag_success,
    on_failure_callback = on_dag_failure,
) as dag:

    metadata_start = PythonOperator(
        task_id="metadata_start",
        python_callable=on_dag_start,
    )

    check_no_existing = ShortCircuitOperator(
        task_id="check_no_existing_maintenance",
        python_callable=_no_existing_maintenance_step,
    )

    submit = EmrAddStepsOperator(
        task_id     = "submit_iceberg_maintenance",
        job_flow_id = "{{ var.value.emr_cluster_id }}",
        steps       = [_iceberg_maintenance_step()],
    )

    wait = EmrStepSensor(
        task_id       = "wait_iceberg_maintenance_completed",
        job_flow_id   = "{{ var.value.emr_cluster_id }}",
        step_id       = "{{ task_instance.xcom_pull('submit_iceberg_maintenance')[0] }}",
        target_states = {"COMPLETED"},
        poke_interval = 60,
        timeout       = 3000,
    )

    metadata_start >> check_no_existing >> submit >> wait
