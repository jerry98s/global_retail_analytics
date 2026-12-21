"""Load the DAG folder in real Airflow (CI, MWAA constraints).

Fails on import errors, DAG drift, missing execution timeouts, or missing
failure alerts. Run with the plugins folder on Airflow's plugins path, as
MWAA extracts plugins.zip::

    python tests/integration/verify_dagbag.py orchestration/airflow/dags
"""
from __future__ import annotations

import sys

from airflow.models import DagBag
from airflow.utils.trigger_rule import TriggerRule

EXPECTED_DAGS = {
    "warehouse_daily_batch_pipeline",
    "marketing_hourly_customer_360_pipeline",
    "streaming_manual_flink_jobs",
    "catalog_daily_product_scd2_refresh",
    "quality_hourly_ge_checkpoint",
    "lakehouse_daily_iceberg_maintenance",
}

CATALOG_WAIT = ("warehouse_daily_batch_pipeline", "wait_for_catalog_publish")

# These tasks have a single alert owner elsewhere in the DAG.
NO_FAILURE_ALERT = {
    CATALOG_WAIT,  # catalog_publish_check warns on any unsuccessful wait
    ("warehouse_daily_batch_pipeline", "gold_publish_outcome"),
}


def main(dag_folder: str) -> int:
    bag = DagBag(dag_folder=dag_folder, include_examples=False)
    problems = [f"import error in {path}: {err}" for path, err in bag.import_errors.items()]
    found = set(bag.dag_ids)
    problems += [f"missing DAG {dag_id}" for dag_id in sorted(EXPECTED_DAGS - found)]
    problems += [f"unexpected DAG {dag_id}" for dag_id in sorted(found - EXPECTED_DAGS)]
    for dag in bag.dags.values():
        for task in dag.tasks:
            if task.execution_timeout is None:
                problems.append(f"{dag.dag_id}.{task.task_id}: no execution_timeout")
            silent = (dag.dag_id, task.task_id) in NO_FAILURE_ALERT
            if task.on_failure_callback is None and not silent:
                problems.append(f"{dag.dag_id}.{task.task_id}: no on_failure_callback")
            if task.on_failure_callback is not None and silent:
                problems.append(f"{dag.dag_id}.{task.task_id}: listed in NO_FAILURE_ALERT but alerts")
    problems += [
        f"NO_FAILURE_ALERT entry {dag_id}.{task_id} is not a loaded task"
        for dag_id, task_id in sorted(NO_FAILURE_ALERT)
        if dag_id not in bag.dags or task_id not in bag.dags[dag_id].task_ids
    ]
    warehouse = bag.dags.get(CATALOG_WAIT[0])
    if warehouse is not None and CATALOG_WAIT[1] in warehouse.task_ids:
        wait = warehouse.get_task(CATALOG_WAIT[1])
        check = warehouse.task_dict.get("catalog_publish_check")
        if (
            not getattr(wait, "soft_fail", False)
            or check is None
            or check.task_id not in wait.downstream_task_ids
            or check.trigger_rule != TriggerRule.ALL_DONE
            or getattr(getattr(check, "python_callable", None), "__name__", None)
            != "catalog_publish_check_task"
        ):
            problems.append(f"{'.'.join(CATALOG_WAIT)}: missing soft-fail warning handoff")
    for problem in problems:
        print(f"FAIL: {problem}")
    if problems:
        return 1
    print(f"PASS: {len(found)} DAGs, {sum(len(d.tasks) for d in bag.dags.values())} tasks")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
