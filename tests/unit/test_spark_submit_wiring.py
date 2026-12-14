"""Verify Spark submit argument boundaries without Airflow or Docker services."""
from __future__ import annotations

import os
import shutil
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from uuid import NAMESPACE_URL, uuid5

import boto3
import pytest
import yaml

from orchestration.airflow.plugins import spark_steps

pytestmark = pytest.mark.unit

_REPO = Path(__file__).resolve().parents[2]
_COMPOSE = _REPO / "infra/docker/compose/docker-compose.yml"
_SPARK_MODULES = {
    "execution_manifest.py", "replay_inputs.py", "snapshot_lineage.py", "customer_keys.py", "identity_link_events.py",
}


def _bash() -> str:
    if os.name == "nt" and (git := shutil.which("git")):
        git_bash = Path(git).resolve().parents[1] / "bin/bash.exe"
        if git_bash.is_file():
            return str(git_bash)
    if os.name != "nt" and (bash := shutil.which("bash")):
        return bash
    pytest.skip("Bash is required to exercise the Compose container command")


def _compose_spark_args(**env_overrides: str) -> list[str]:
    service = yaml.safe_load(_COMPOSE.read_text(encoding="utf-8"))["services"]["spark-identity"]
    command = service["command"][0].replace("$$", "$")
    command = command.replace("exec /opt/spark/bin/spark-submit", "capture")
    preamble = r"""mkdir() { :; }; capture() { printf '%s\0' "$@"; }"""
    empty_env = dict.fromkeys(service["environment"], "")
    proc = subprocess.run(
        [_bash(), "--noprofile", "--norc", "-s"],
        input=f"{preamble}\n{command}".encode(),
        capture_output=True,
        env={**os.environ, **empty_env, **env_overrides},
        check=True,
    )
    return proc.stdout.decode().rstrip("\0").split("\0")


def test_compose_historical_arguments_preserve_literal_values_and_omit_live_options() -> None:
    label = """user run: '" $HOME ; *"""
    args = _compose_spark_args(
        SPARK_MODE="hourly",
        SPARK_RUN_MODE="replay",
        SPARK_REPLAY_OF_EXECUTION_ID="original",
        SPARK_EXECUTION_ID="attempt",
        SPARK_LOGICAL_RUN_ID=label,
        SPARK_LOGICAL_DATE="2026-12-06",
        SPARK_BUSINESS_DATE_FROM="2026-11-30",
        SPARK_BUSINESS_DATE_TO="2026-12-04",
        SPARK_INVENTORY_SNAPSHOT_ID="6392746760992403042",
        SPARK_CLICKSTREAM_SNAPSHOT_REF=label,
        SPARK_GIT_SHA="45d7a74",
        KAFKA_BOOTSTRAP_SERVERS="live-kafka:29092",
        ACKNOWLEDGE_KAFKA_LOSS="1,2",
    )
    assert args[args.index("--mode") + 1] == "hourly"
    assert args[args.index("--run-mode") + 1] == "replay"
    assert _SPARK_MODULES <= set(args[args.index("--py-files") + 1].split(","))
    assert {
        "--replay-of-execution-id=original",
        "--execution-id=attempt",
        f"--logical-run-id={label}",
        "--logical-date=2026-12-06",
        "--business-date-from=2026-11-30",
        "--business-date-to=2026-12-04",
        "--inventory-snapshot-id=6392746760992403042",
        f"--clickstream-snapshot-ref={label}",
        "--git-sha=45d7a74",
    } <= set(args)
    assert not any(arg.startswith((
        "--inventory-snapshot-ref", "--clickstream-snapshot-id",
        "--packages", "--kafka-bootstrap-servers", "--acknowledge-kafka-loss", "--checkpoint-dir",
        "--identity-link-manifest", "--identity-link-sha256", "--simulated-login-links",
    )) for arg in args)


def test_compose_scheduled_keeps_kafka_and_leaves_attempt_id_to_spark() -> None:
    args = _compose_spark_args(ACKNOWLEDGE_KAFKA_LOSS="1,2")
    assert args[args.index("--run-mode") + 1] == "scheduled"
    assert "--kafka-bootstrap-servers=kafka:29092" in args
    assert "--acknowledge-kafka-loss=1,2" in args
    assert "--checkpoint-dir=/tmp/spark-identity-checkpoints" in args
    assert "--simulated-login-links" in args
    assert not any(arg.startswith("--execution-id") for arg in args)


def test_airflow_submits_scheduled_identity_with_safe_logical_run_context(monkeypatch) -> None:
    submissions = []
    client = object()

    def submit(actual_client: object, cluster_id: str, steps: list[dict]) -> list[str]:
        assert actual_client is client
        assert cluster_id == "j-test"
        submissions.append(steps)
        return ["s-test"]

    monkeypatch.setattr(boto3, "client", lambda service: client)
    monkeypatch.setattr(spark_steps, "submit_when_idle", submit)
    step = spark_steps.spark_step("hourly")
    dag_run = SimpleNamespace(dag_id="hourly", run_id="""manual::unquoted run '" $HOME ; *""")
    logical_date = datetime(2026, 12, 6, 8, tzinfo=timezone.utc)
    authority_path = "s3://test-bucket/authority/release.json"
    pin = "f" * 64
    result = spark_steps.submit_spark_step_task(
        "j-test", [step], dag_run=dag_run, logical_date=logical_date,
        identity_link_manifest=authority_path, identity_link_sha256=pin,
    )

    assert result == ["s-test"]
    assert [len(submission) for submission in submissions] == [1]
    original = step["HadoopJarStep"]["Args"][-1]
    command = submissions[0][0]["HadoopJarStep"]["Args"][-1]
    logical_id = uuid5(NAMESPACE_URL, f"{dag_run.dag_id}:{dag_run.run_id}")
    assert command == (
        f"{original.rstrip()} --logical-run-id {logical_id} --logical-date 2026-12-06"
        f" --identity-link-manifest {authority_path} --identity-link-sha256 {pin}"
    )
    assert "--run-mode scheduled" in command
    assert _SPARK_MODULES <= set(spark_steps.PY_FILES.split(","))
    assert dag_run.run_id not in command
    assert "--logical-run-id" not in original
    assert "--execution-id" not in command
