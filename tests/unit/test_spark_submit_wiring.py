"""Verify that both cloud Spark entry points stage all replay dependencies."""
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from uuid import NAMESPACE_URL, uuid5

from orchestration.airflow.plugins import spark_steps

_REPO = Path(__file__).resolve().parents[2]
_MODULES = {"execution_manifest.py", "replay_inputs.py", "snapshot_lineage.py"}


def test_scheduled_spark_submits_ship_replay_modules_and_keep_s3_and_msk() -> None:
    step = spark_steps.spark_step("inventory")
    dag_run = SimpleNamespace(dag_id="warehouse", run_id="""manual::unquoted run '" $HOME ; *""")
    date = datetime(2026, 12, 6, 8, tzinfo=timezone.utc)
    original = step["HadoopJarStep"]["Args"][-1]
    rendered = spark_steps._with_logical_run(step, dag_run, date)["HadoopJarStep"]["Args"][-1]
    logical_id = uuid5(NAMESPACE_URL, f"{dag_run.dag_id}:{dag_run.run_id}")
    assert rendered == f"{original.rstrip()} --logical-run-id {logical_id} --logical-date 2026-12-06"
    assert dag_run.run_id not in rendered
    for arg in ("--master yarn", "--run-mode scheduled", "--kafka-sasl-mechanism AWS_MSK_IAM"):
        assert arg in rendered
    script = (_REPO / "scripts/cloud/deploy_platform.ps1").read_text(encoding="utf-8")
    assert _MODULES <= set(spark_steps.PY_FILES.split(","))
    assert _MODULES <= set(script.split("--py-files ", 1)[1].split()[0].split(","))
