"""Iceberg maintenance CLI, SQL execution boundaries, and Airflow contract."""
from __future__ import annotations

import ast
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from spark.maintenance import iceberg_maintenance as job

pytestmark = pytest.mark.unit

NOW = datetime(2026, 12, 6, 12, tzinfo=timezone.utc)
LOCAL = ["--bronze-warehouse", "file:///lake/bronze", "--silver-warehouse", "file:///lake/silver"]
REMOTE = ["--bronze-warehouse", "s3://bronze/lake", "--silver-warehouse", "s3a://silver/lake"]
APPLY = ["--apply", "--exclusive-window-confirmed", "--recovery-verified"]


def test_maintenance_targets_include_current_tables_and_only_compact_streaming_sinks() -> None:
    tables = {t.table: t for t in job.TARGETS}
    assert {name for name, t in tables.items() if t.compact} == {
        "bronze.inventory_records",
        "bronze.clickstream_records",
        "silver.inventory_hourly",
    }
    for name in (
        "silver.identity_resolution",
        "silver.identity_edges",
        "silver.loyalty_link_claims",
        "silver.device_session_associations",
        "silver.clickstream_events",
        "silver.inventory_quarantine",
        "silver.inventory_offset_gaps",
        "silver.inventory_partition_coverage",
        "silver.inventory_cutoff",
    ):
        assert name in tables and tables[name].catalog == job.SILVER_CATALOG
    assert all(t.catalog == job.BRONZE_CATALOG for t in job.TARGETS if t.layer == "bronze")


def test_procedure_sql_uses_named_arguments_and_explicit_utc() -> None:
    target = job.TARGETS[0]
    rewrite = job.rewrite_sql(target, 5, 268435456)
    assert rewrite.startswith("CALL iceberg_bronze.system.rewrite_data_files(")
    assert "table => 'bronze.inventory_records'" in rewrite
    assert "'min-input-files', '5'" in rewrite

    expire = job.expire_sql(target, datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone(timedelta(hours=8))), 5)
    assert "older_than => TIMESTAMP '2026-01-01 19:04:05 UTC'" in expire
    assert "retain_last => 5" in expire


@pytest.mark.parametrize("flag", [
    "--bronze-retention-days", "--silver-retention-days", "--retain-last",
    "--min-input-files", "--target-file-size-bytes",
])
def test_rejects_non_positive_options(flag: str) -> None:
    with pytest.raises(SystemExit):
        job.parse_args([*LOCAL, flag, "0"])


@pytest.mark.parametrize(("flags", "message"), [
    (APPLY, "requires --compact and/or --expire-snapshots"),
    (["--apply", "--compact", "--recovery-verified"], "requires --exclusive-window-confirmed"),
    (["--apply", "--expire-snapshots", "--exclusive-window-confirmed"], "and --recovery-verified"),
    ([*APPLY, "--compact", "--dry-run"], "not allowed"),
    (["--remove-orphan-files"], "unrecognized arguments"),
])
def test_apply_requires_operation_and_explicit_gates(
    flags: list[str], message: str, capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(SystemExit):
        job.parse_args([*LOCAL, *flags])
    assert message in capsys.readouterr().err


@pytest.mark.parametrize("warehouse", [
    "s3://bucket/lake", "s3a://bucket/lake", "hdfs://namenode/lake", "/lake",
    "file://server/share", "file:////server/share", "file:///%2Fserver/share",
])
def test_apply_rejects_remote_or_ambiguous_hadoop_warehouses(
    warehouse: str, capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(SystemExit):
        job.parse_args([*LOCAL[:2], "--silver-warehouse", warehouse, *APPLY, "--expire-snapshots"])
    assert "remote Hadoop is inspect-only" in capsys.readouterr().err


@pytest.fixture
def spark(monkeypatch: pytest.MonkeyPatch) -> Mock:
    monkeypatch.setattr(job, "TARGETS", (
        job.Target(job.BRONZE_CATALOG, "bronze.inventory_records", "bronze", True),
        job.Target(job.SILVER_CATALOG, "silver.identity_resolution", "silver", False),
        job.Target(job.SILVER_CATALOG, "silver.inventory_events", "silver", False),
    ))
    spark = Mock()
    spark.sparkContext.master = "local[2]"
    spark.catalog.tableExists.side_effect = lambda name: not name.endswith("inventory_events")

    def sql(statement: str) -> SimpleNamespace:
        if ".snapshots" in statement:
            rows = [(8,)]
        elif ".refs" in statement:
            assert "WHERE name <> 'main'" in statement
            rows = []
        else:
            assert statement.startswith("CALL ")
            rows = [Mock(asDict=Mock(return_value={"result": 1}))]
        return SimpleNamespace(collect=lambda: rows)

    spark.sql.side_effect = sql
    return spark


def _calls(spark: Mock) -> list[str]:
    return [call.args[0] for call in spark.sql.call_args_list if call.args[0].startswith("CALL ")]


@pytest.mark.parametrize("flags", [[], ["--dry-run"], ["--compact", "--expire-snapshots"]])
def test_remote_default_and_dry_run_only_query_metadata(
    spark: Mock, flags: list[str], capsys: pytest.CaptureFixture[str],
) -> None:
    job.run_maintenance(spark, job.parse_args([*REMOTE, *flags]), NOW)
    assert not _calls(spark)
    assert len(spark.sql.call_args_list) == 4  # snapshots + refs for both existing tables
    output = capsys.readouterr().out
    assert "snapshots=8" in output
    assert "preview only: CALL iceberg_bronze.system.rewrite_data_files" in output
    assert "2026-11-29 12:00:00 UTC" in output
    assert "2026-11-06 12:00:00 UTC" in output
    assert "silver.inventory_events: table not found" in output


@pytest.mark.parametrize(("operation", "expected"), [
    ("--compact", ["iceberg_bronze.system.rewrite_data_files"]),
    ("--expire-snapshots", ["iceberg_bronze.system.expire_snapshots", "iceberg_silver.system.expire_snapshots"]),
])
def test_apply_executes_only_explicitly_selected_eligible_operations(
    spark: Mock, operation: str, expected: list[str],
) -> None:
    job.run_maintenance(spark, job.parse_args([*LOCAL, *APPLY, operation]), NOW)
    assert [sql.split()[1].split("(")[0] for sql in _calls(spark)] == expected


def test_apply_refuses_distributed_spark_before_table_access(spark: Mock) -> None:
    spark.sparkContext.master = "yarn"
    with pytest.raises(ValueError, match="requires a local Spark master"):
        job.run_maintenance(spark, job.parse_args([*LOCAL, *APPLY, "--compact"]), NOW)
    spark.catalog.tableExists.assert_not_called()
    spark.sql.assert_not_called()


@pytest.mark.parametrize(("ref_name", "ref_type"), [("attempt_42", "TAG"), ("audit", "BRANCH")])
@pytest.mark.parametrize("first_seen", [1, 2])
def test_registered_refs_block_expiration_before_or_after_rewrite(
    spark: Mock, ref_name: str, ref_type: str, first_seen: int, capsys: pytest.CaptureFixture[str],
) -> None:
    sql = spark.sql.side_effect
    bronze_refs = 0

    def read_with_ref(statement: str) -> SimpleNamespace:
        nonlocal bronze_refs
        if "bronze.inventory_records.refs" in statement:
            bronze_refs += 1
            if bronze_refs == first_seen:
                row = Mock(asDict=Mock(return_value={"name": ref_name, "type": ref_type, "snapshot_id": 42}))
                return SimpleNamespace(collect=lambda: [row])
        return sql(statement)

    spark.sql.side_effect = read_with_ref
    job.run_maintenance(spark, job.parse_args([*LOCAL, *APPLY, "--compact", "--expire-snapshots"]), NOW)
    assert bronze_refs == first_seen
    assert not any("iceberg_bronze.system.expire_snapshots" in call for call in _calls(spark))
    assert any("iceberg_silver.system.expire_snapshots" in call for call in _calls(spark))
    assert f"registered non-main refs [{{'name': '{ref_name}'" in capsys.readouterr().out


def test_ref_inspection_failure_is_not_treated_as_no_pins(spark: Mock) -> None:
    sql = spark.sql.side_effect

    def read_without_refs(statement: str) -> SimpleNamespace:
        if ".refs" in statement:
            raise RuntimeError("refs metadata unavailable")
        return sql(statement)

    spark.sql.side_effect = read_without_refs
    with pytest.raises(RuntimeError, match="refs metadata unavailable"):
        job.run_maintenance(spark, job.parse_args([*LOCAL, *APPLY, "--expire-snapshots"]), NOW)
    assert not _calls(spark)


def test_interrupted_rewrite_does_not_continue_to_expiration(spark: Mock) -> None:
    sql = spark.sql.side_effect

    def interrupted(statement: str) -> SimpleNamespace:
        if ".rewrite_data_files(" in statement:
            raise RuntimeError("rewrite commit outcome unknown")
        return sql(statement)

    spark.sql.side_effect = interrupted
    with pytest.raises(RuntimeError, match="rewrite commit outcome unknown"):
        job.run_maintenance(spark, job.parse_args([*LOCAL, *APPLY, "--compact", "--expire-snapshots"]), NOW)
    assert len(_calls(spark)) == 1
    assert ".rewrite_data_files(" in _calls(spark)[0]


def test_airflow_step_pins_dry_run_and_passes_config_as_shell_arguments() -> None:
    dag = (
        Path(__file__).resolve().parents[2] / "orchestration" / "airflow" / "dags"
        / "lakehouse_daily_iceberg_maintenance.py"
    )
    module = ast.parse(dag.read_text(encoding="utf-8"))
    step = next(node for node in module.body if isinstance(node, ast.FunctionDef)
                and node.name == "_iceberg_maintenance_step")
    namespace = {"STEP_NAME": "iceberg-maintenance", "SPARK_PACKAGES": "spark-package"}
    exec(compile(ast.Module(body=[step], type_ignores=[]), str(dag), "exec"), namespace)
    args = namespace["_iceberg_maintenance_step"]()["HadoopJarStep"]["Args"]
    assert args[:2] == ["bash", "-lc"]
    assert '--dry-run --bronze-warehouse "$2" --silver-warehouse "$3"' in args[2]
    assert "{{" not in args[2]
    assert "--apply" not in args[2]
    assert args[4:] == [
        "{{ var.value.artifacts_bucket }}",
        "{{ var.value.bronze_iceberg_warehouse }}",
        "{{ var.value.silver_iceberg_warehouse }}",
    ]
