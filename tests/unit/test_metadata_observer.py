"""Unit tests for scripts/common/metadata_observer.py."""

from __future__ import annotations

import json
import re
from datetime import datetime
from pathlib import Path

import pytest
import yaml

from scripts.common import metadata_observer as mo

pytestmark = pytest.mark.unit

_REPO = Path(__file__).resolve().parents[2]


def test_layer_catalog_yaml_has_summary_and_gold() -> None:
    raw = yaml.safe_load(
        (_REPO / "metadata" / "catalog" / "layer_catalog.yml").read_text(
            encoding="utf-8"
        )
    )
    fqns = {o["object_fqn"] for o in raw["objects"]}
    assert "summary.sales_daily_store" in fqns
    assert "finance.fact_sales" in fqns
    assert "silver.clickstream_events" in fqns
    for obj in raw["objects"]:
        assert obj["platform_layer"] in {
            "bronze",
            "silver",
            "staging",
            "intermediate",
            "gold",
            "summary",
            "serving",
        }


_DBT = _REPO / "transformation" / "dbt_project"


def _model_unique_keys() -> dict[str, set[str]]:
    keys: dict[str, set[str]] = {}
    for path in (_DBT / "models").rglob("*.sql"):
        match = re.search(r"unique_key\s*=\s*(\[[^\]]*\]|'[^']*')", path.read_text(encoding="utf-8"))
        if match:
            keys[path.stem] = set(re.findall(r"'([^']+)'", match.group(1)))
    return keys


def _model_grain_tests() -> dict[str, set[str]]:
    """Columns of each model's dbt_utils.unique_combination_of_columns test."""
    grains: dict[str, set[str]] = {}
    for path in [*(_DBT / "models").rglob("*.yml"), *(_DBT / "tests").rglob("*.yml")]:
        for model in (yaml.safe_load(path.read_text(encoding="utf-8")) or {}).get("models") or []:
            for test in model.get("tests") or []:
                if isinstance(test, dict) and "dbt_utils.unique_combination_of_columns" in test:
                    spec = test["dbt_utils.unique_combination_of_columns"]
                    columns = (spec.get("arguments") or spec)["combination_of_columns"]
                    grains[model["name"]] = set(columns)
    return grains


def test_layer_catalog_grain_matches_model_grain() -> None:
    """Catalog grain equals the model's grain test, else its unique_key.

    A model may replace whole days (unique_key=['date_key']) while its grain
    is finer; the uniqueness test is what states the grain.
    """
    raw = yaml.safe_load(
        (_REPO / "metadata" / "catalog" / "layer_catalog.yml").read_text(encoding="utf-8")
    )
    grains = {**_model_unique_keys(), **_model_grain_tests()}
    checked = 0
    for obj in raw["objects"]:
        table = obj["object_fqn"].split(".", 1)[1]
        grain = obj.get("grain") or ""
        if table not in grains:
            continue
        assert grain.startswith("("), (obj["object_fqn"], "grain must be the key tuple")
        columns = {c.strip() for c in grain[1:grain.index(")")].split(",")}
        assert columns == grains[table], (obj["object_fqn"], columns, grains[table])
        checked += 1
    assert checked >= 4


def test_date_replacement_models_keep_a_grain_test() -> None:
    """Whole-day delete+insert must not drop the finer uniqueness guarantee."""
    grain_tests = _model_grain_tests()
    for model, key in _model_unique_keys().items():
        if key == {"date_key"}:
            assert model in grain_tests and grain_tests[model] != key, model


def test_layer_catalog_lists_inventory_lambda_views() -> None:
    raw = yaml.safe_load(
        (_REPO / "metadata" / "catalog" / "layer_catalog.yml").read_text(encoding="utf-8")
    )
    fqns = {o["object_fqn"] for o in raw["objects"]}
    assert "intermediate.int_inventory_hourly" in fqns
    assert "intermediate.int_inventory_cutoff" in fqns
    assert "control.inventory_publication" in fqns


def test_layer_catalog_includes_critical_spark_outputs() -> None:
    """P1: Catalog must track identity resolution and other critical Spark outputs."""
    raw = yaml.safe_load(
        (_REPO / "metadata" / "catalog" / "layer_catalog.yml").read_text(encoding="utf-8")
    )
    fqns = {o["object_fqn"] for o in raw["objects"]}
    # Spark identity resolution outputs (ADR-010)
    assert "silver.identity_resolution" in fqns, "Missing identity_resolution table"
    assert "silver.identity_edges" in fqns, "Missing identity_edges table"


def test_metric_expressions_run_on_duckdb_and_redshift() -> None:
    # Redshift has no aggregate FILTER clause; integer / integer truncates.
    raw = yaml.safe_load(
        (_REPO / "metadata" / "catalog" / "metric_catalog.yml").read_text(encoding="utf-8")
    )
    for met in raw["metrics"]:
        expr = met["expression"]
        assert "FILTER" not in expr.upper(), met["metric_name"]
        assert "::" not in expr, met["metric_name"]
        # Every metric aggregates. Semi-additive ones (non_additive_dimension in
        # the semantic layer) roll up across keys but not across days.
        assert re.match(r"^(SUM|COUNT|CAST\(SUM)\(", expr), met["metric_name"]
        if met["unit"] == "ratio":
            assert "AS DOUBLE PRECISION" in expr.upper(), met["metric_name"]


def test_metric_catalog_yaml_non_empty() -> None:
    raw = yaml.safe_load(
        (_REPO / "metadata" / "catalog" / "metric_catalog.yml").read_text(
            encoding="utf-8"
        )
    )
    names = {m["metric_name"] for m in raw["metrics"]}
    assert "pipeline_success_rate" in names


def test_metadata_ddl_files_exist() -> None:
    root = _REPO / "transformation" / "redshift" / "metadata"
    assert (root / "00_create_database.sql").is_file()
    schema = (root / "01_meta_schema.sql").read_text(encoding="utf-8")
    for table in (
        "layer_catalog",
        "metric_catalog",
        "pipeline_run",
        "table_freshness",
        "dq_check_result",
        "pipeline_signal",
    ):
        assert f"meta.{table}" in schema
    assert "meta.pipeline_run_input" in mo._DUCKDB_DDL


@pytest.fixture
def input_manifest(tmp_path: Path) -> tuple[Path, dict]:
    path = tmp_path / "registry" / "run=exec-2" / "inputs.json"
    path.parent.mkdir(parents=True)
    manifest = {
        "schema_version": 1,
        "execution_id": "exec-2",
        "logical_run_id": "daily-2026-12-05",
        "logical_date": "2026-12-05",
        "run_mode": "replay",
        "replay_of_execution_id": "exec-1",
        "inputs": [
            {
                "input_role": "raw_inventory",
                "dataset_fqn": "local.bronze.inventory_records",
                "dataset_identity": "inventory-table-uuid",
                "version_type": "ICEBERG_SNAPSHOT",
                "version_id": "9223372036854775807",
                "snapshot_committed_at": "2026-12-05T00:01:02.123456Z",
                "pinned_at": "2026-12-05T00:02:00+00:00",
                "retention_until": "2026-12-20T00:02:00Z",
                "snapshot": {"metadata_location": "warehouse/inventory.metadata.json"},
            },
            {
                "input_role": "raw_clickstream",
                "dataset_fqn": "local.bronze.clickstream_records",
                "dataset_identity": "clickstream-table-uuid",
                "version_type": "ICEBERG_SNAPSHOT",
                "version_id": None,
                "snapshot_committed_at": None,
                "pinned_at": "2026-12-05T00:02:00Z",
                "retention_until": None,
                "snapshot": {"snapshot_id": None},
            },
            {
                "input_role": "loyalty_evidence",
                "dataset_fqn": "bronze.pos_loyalty_ids",
                "dataset_identity": "warehouse/bronze/pos_loyalty_ids",
                "version_type": "PARQUET_MANIFEST",
                "version_id": "pos-commit-1",
                "snapshot_committed_at": "2026-12-05T00:01:00Z",
                "pinned_at": "2026-12-05T00:02:00Z",
                "retention_until": None,
                "manifest": {"files": ["2026-12-05.parquet"]},
            },
        ],
    }
    path.write_text(json.dumps(manifest), encoding="utf-8")
    return path, manifest


def test_import_run_inputs_preserves_pinned_versions(
    input_manifest: tuple[Path, dict], tmp_path: Path, capsys, caplog
) -> None:
    path, manifest = input_manifest
    content = path.read_bytes()
    db = tmp_path / "local_metadata.duckdb"
    args = ["import-run-inputs", "--backend", "local", "--metadata-duckdb", str(db)]
    assert mo.main([*args, "--manifest", str(path)]) == 0
    assert "Recorded 3" in capsys.readouterr().out
    assert mo.main([*args, "--manifest", str(path)]) == 0
    assert "Recorded 0" in capsys.readouterr().out
    assert "conflicts" not in caplog.text

    conflict = tmp_path / "other_registry" / path.parent.name / path.name
    conflict.parent.mkdir(parents=True)
    manifest["inputs"][0]["version_id"] = "2"
    manifest["inputs"][1]["version_id"] = "3"
    conflict.write_text(json.dumps(manifest), encoding="utf-8")
    assert mo.main([*args, "--manifest", str(conflict)]) == 0
    assert "Recorded 0" in capsys.readouterr().out
    assert "input_role=raw_inventory; keeping existing row" in caplog.text
    assert "input_role=raw_clickstream; keeping existing row" in caplog.text
    assert path.read_bytes() == content

    writer = mo.DuckDBMetadataWriter(db)
    try:
        assert writer.fetchall(
            "SELECT execution_id, input_role, logical_run_id, logical_date, run_mode, "
            "replay_of_execution_id, dataset_fqn, dataset_identity, version_type, version_id, "
            "snapshot_committed_at, pinned_at, retention_until "
            "FROM meta.pipeline_run_input ORDER BY input_role"
        ) == [
            (
                "exec-2", "loyalty_evidence", "daily-2026-12-05", datetime(2026, 12, 5),
                "replay", "exec-1", "bronze.pos_loyalty_ids", "warehouse/bronze/pos_loyalty_ids",
                "PARQUET_MANIFEST", "pos-commit-1", datetime(2026, 12, 5, 0, 1),
                datetime(2026, 12, 5, 0, 2), None,
            ),
            (
                "exec-2", "raw_clickstream", "daily-2026-12-05", datetime(2026, 12, 5),
                "replay", "exec-1", "local.bronze.clickstream_records", "clickstream-table-uuid",
                "ICEBERG_SNAPSHOT", None, None, datetime(2026, 12, 5, 0, 2), None,
            ),
            (
                "exec-2", "raw_inventory", "daily-2026-12-05", datetime(2026, 12, 5),
                "replay", "exec-1", "local.bronze.inventory_records", "inventory-table-uuid",
                "ICEBERG_SNAPSHOT", "9223372036854775807", datetime(2026, 12, 5, 0, 1, 2, 123456),
                datetime(2026, 12, 5, 0, 2), datetime(2026, 12, 20, 0, 2),
            ),
        ]
        assert writer.fetchone("SELECT COUNT(*) FROM meta.pipeline_run") == (0,)
    finally:
        writer.close()


@pytest.mark.parametrize(
    "field, value, message",
    [
        ("schema_version", 2, "Unsupported input manifest schema_version"),
        ("input_role", "raw_inventory", "Duplicate input_role"),
        ("version_id", 2, "version_id must be a nonempty string"),
        ("version_type", "PARQUET_MANIFEST", "version_id must be a nonempty string"),
        ("pinned_at", "2026-12-05T00:02:00+01:00", "pinned_at must be a UTC timestamp"),
    ],
)
def test_import_run_inputs_validates_before_writing(
    input_manifest: tuple[Path, dict], tmp_path: Path, field: str, value: object, message: str
) -> None:
    path, manifest = input_manifest
    target = manifest if field == "schema_version" else manifest["inputs"][1]
    target[field] = value
    path.write_text(json.dumps(manifest), encoding="utf-8")
    writer = mo.DuckDBMetadataWriter(tmp_path / "local_metadata.duckdb")
    try:
        writer.ensure_schema()
        with pytest.raises(ValueError, match=message):
            mo.import_pipeline_run_inputs(writer, manifest_path=path)
        assert writer.fetchone("SELECT COUNT(*) FROM meta.pipeline_run_input") == (0,)
    finally:
        writer.close()


def test_import_run_inputs_cli_is_fail_open(
    input_manifest: tuple[Path, dict], tmp_path: Path, capsys
) -> None:
    path, _ = input_manifest
    original = path.read_bytes()
    # An existing directory cannot be opened as a metadata database.
    assert mo.main([
        "import-run-inputs", "--metadata-duckdb", str(tmp_path), "--manifest", str(path),
    ]) == 0
    output = capsys.readouterr()
    assert "metadata observer failed (ignored)" in output.err
    assert "Recorded" not in output.out
    assert path.read_bytes() == original


def test_parse_dbt_run_results_success_and_failure(tmp_path: Path) -> None:
    payload = {
        "results": [
            {
                "unique_id": "model.global_retail_analytics.fact_sales",
                "status": "success",
                "execution_time": 1.2,
                "relation_name": "finance.fact_sales",
            },
            {
                "unique_id": "test.global_retail_analytics.not_null_fact_sales_date_key",
                "status": "fail",
                "failures": 3,
                "execution_time": 0.4,
                "message": "Got 3 results, configured to fail if != 0",
            },
        ]
    }
    path = tmp_path / "run_results.json"
    path.write_text(json.dumps(payload), encoding="utf-8")
    rows = mo.parse_dbt_run_results(path)
    assert len(rows) == 2
    assert rows[0].status == "pass"
    assert rows[1].status == "fail"
    assert rows[1].failed_count == 3


def test_idempotent_pipeline_and_dq_writes(tmp_path: Path) -> None:
    # Avoid naming the file meta.duckdb — DuckDB uses the stem as catalog name
    # and then CREATE SCHEMA meta becomes ambiguous (meta.meta).
    db = tmp_path / "local_metadata.duckdb"
    writer = mo.DuckDBMetadataWriter(db)
    writer.ensure_schema()
    eid = "exec-1"
    mo.start_pipeline_run(
        writer,
        execution_id=eid,
        pipeline_name="local_quality",
        environment="local",
        trigger_type="manual",
    )
    mo.start_pipeline_run(
        writer,
        execution_id=eid,
        pipeline_name="local_quality",
        environment="local",
        trigger_type="manual",
    )
    mo.record_dq_results(
        writer,
        execution_id=eid,
        results=[
            mo.DqCheckResult(
                check_system="dbt",
                check_name="test.a",
                target_object="finance.fact_sales",
                status="pass",
            )
        ],
    )
    mo.record_dq_results(
        writer,
        execution_id=eid,
        results=[
            mo.DqCheckResult(
                check_system="dbt",
                check_name="test.a",
                target_object="finance.fact_sales",
                status="fail",
                failed_count=1,
            )
        ],
    )
    mo.finish_pipeline_run(writer, execution_id=eid, status="FAILED", error_text="boom")
    runs = writer.fetchone(
        "SELECT COUNT(*), MAX(status) FROM meta.pipeline_run WHERE execution_id = ?",
        (eid,),
    )
    assert runs[0] == 1
    assert runs[1] == "FAILED"
    dq = writer.fetchone(
        "SELECT COUNT(*), MAX(status) FROM meta.dq_check_result WHERE execution_id = ?",
        (eid,),
    )
    assert dq[0] == 1
    assert dq[1] == "fail"
    writer.close()


def test_seed_catalogs_upsert(tmp_path: Path) -> None:
    db = tmp_path / "local_metadata.duckdb"
    writer = mo.DuckDBMetadataWriter(db)
    writer.ensure_schema()
    writer.execute(
        "INSERT INTO meta.metric_catalog (metric_name, source_relation, expression) "
        "VALUES ('retired_metric', 'summary.gone', 'SUM(x)')"
    )
    mo.seed_catalogs(writer, _REPO / "metadata" / "catalog")
    mo.seed_catalogs(writer, _REPO / "metadata" / "catalog")
    row = writer.fetchone("SELECT COUNT(*) FROM meta.layer_catalog")
    assert row[0] >= 10
    names = set(writer.fetchone("SELECT list(metric_name) FROM meta.metric_catalog")[0])
    assert {"pipeline_success_rate", "net_revenue", "ending_on_hand_qty"} <= names
    assert "retired_metric" not in names
    writer.close()


def test_seed_catalogs_refuses_partial_sources(tmp_path: Path) -> None:
    writer = mo.DuckDBMetadataWriter(tmp_path / "local_metadata.duckdb")
    writer.ensure_schema()
    mo.seed_catalogs(writer, _REPO / "metadata" / "catalog")
    before = writer.fetchone("SELECT COUNT(*) FROM meta.metric_catalog")[0]
    with pytest.raises(FileNotFoundError):
        mo.seed_catalogs(writer, _REPO / "metadata" / "catalog", tmp_path / "no_semantic")
    assert writer.fetchone("SELECT COUNT(*) FROM meta.metric_catalog")[0] == before
    writer.close()


def test_freshness_targets_come_from_layer_catalog() -> None:
    targets = {
        f"{t.schema}.{t.table}": t for t in mo.freshness_targets(_REPO / "metadata" / "catalog")
    }
    assert targets["bronze.clickstream_records"][2:4] == ("ingested_at", 60)
    assert targets["summary.inventory_position_daily"][2:4] == ("snapshot_date_key", 1440)
    assert targets["bronze.clickstream_records"].basis == "event"
    assert "bronze.clickstream_events" not in targets
    # No SLA, no freshness probe.
    assert "finance.dim_store" not in targets


def test_daily_inventory_is_measured_by_its_run_not_by_event_time() -> None:
    targets = {
        f"{t.schema}.{t.table}": t for t in mo.freshness_targets(_REPO / "metadata" / "catalog")
    }
    # A quiet speed layer has no event-age SLA. Its health is established
    # from Flink checkpoints and Iceberg commits.
    assert "silver.inventory_hourly" not in targets
    assert "summary.inventory_daily_product_store" not in targets
    assert "silver.inventory_events" not in targets
    cutoff = targets["silver.inventory_cutoff"]
    assert (cutoff.basis, cutoff.cutoff_column, cutoff.sla_minutes) == (
        "cutoff", "closed_hour_exclusive", 1680,
    )
    publication = targets["control.inventory_publication"]
    assert (publication.basis, publication.published_column, publication.cutoff_column) == (
        "published", "published_at", "closed_hour_exclusive",
    )


def test_freshness_basis_without_its_column_is_rejected(tmp_path: Path) -> None:
    (tmp_path / "layer_catalog.yml").write_text(
        "objects:\n"
        "  - object_fqn: control.x\n"
        "    timestamp_column: null\n"
        "    freshness_basis: published\n"
        "    freshness_sla_minutes: 60\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="has no column"):
        mo.freshness_targets(tmp_path)


def test_freshness_records_publication_and_cutoff_apart_from_events(tmp_path: Path) -> None:
    import duckdb

    analytics = duckdb.connect(str(tmp_path / "analytics.duckdb"))
    analytics.execute("CREATE SCHEMA control")
    analytics.execute(
        "CREATE TABLE control.inventory_publication AS SELECT "
        "TIMESTAMP '2026-11-25 02:00:00' AS published_at, 2026112500 AS closed_hour_exclusive"
    )
    writer = mo.DuckDBMetadataWriter(tmp_path / "local_metadata.duckdb")
    writer.ensure_schema()
    targets = [
        mo.FreshnessTarget(
            "control", "inventory_publication", None, 1680,
            "published_at", "closed_hour_exclusive", "published",
        ),
    ]
    mo.collect_table_freshness(
        writer, analytics, execution_id="e1", targets=targets,
        measured_at=datetime(2026, 11, 25, 12, 0),
    )
    row = writer.fetchone(
        "SELECT freshness_basis, max_event_ts, last_published_at, coverage_cutoff_at, "
        "lag_minutes, sla_status FROM meta.table_freshness WHERE execution_id = 'e1'"
    )
    assert row == (
        "published",
        None,
        datetime(2026, 11, 25, 2, 0),
        datetime(2026, 11, 25, 0, 0),
        600,
        "ok",
    )
    writer.close()
    analytics.close()


def test_held_inventory_cutoff_breaches_even_when_the_run_succeeds(tmp_path: Path) -> None:
    import duckdb

    analytics = duckdb.connect(str(tmp_path / "analytics.duckdb"))
    analytics.execute("CREATE SCHEMA silver")
    # Incomplete coverage held the cutoff three days ago.
    analytics.execute("CREATE TABLE silver.inventory_cutoff AS SELECT 2026112200 AS closed_hour_exclusive")
    writer = mo.DuckDBMetadataWriter(tmp_path / "local_metadata.duckdb")
    writer.ensure_schema()
    mo.collect_table_freshness(
        writer, analytics, execution_id="e1",
        targets=[mo.FreshnessTarget(
            "silver", "inventory_cutoff", None, 1680, None, "closed_hour_exclusive", "cutoff",
        )],
        measured_at=datetime(2026, 11, 25, 12, 0),
    )
    lag, status = writer.fetchone(
        "SELECT lag_minutes, sla_status FROM meta.table_freshness WHERE execution_id = 'e1'"
    )
    assert (lag, status) == (84 * 60, "breach")
    writer.close()
    analytics.close()


def test_existing_local_freshness_table_gains_the_new_columns(tmp_path: Path) -> None:
    import duckdb

    path = tmp_path / "local_metadata.duckdb"
    con = duckdb.connect(str(path))
    con.execute("CREATE SCHEMA meta")
    con.execute(
        "CREATE TABLE meta.table_freshness (execution_id VARCHAR NOT NULL, "
        "schema_name VARCHAR NOT NULL, table_name VARCHAR NOT NULL, row_count BIGINT, "
        "max_event_ts TIMESTAMP, lag_minutes INTEGER, sla_status VARCHAR, "
        "measured_at TIMESTAMP NOT NULL, collector_version VARCHAR, "
        "created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP, "
        "PRIMARY KEY (execution_id, schema_name, table_name))"
    )
    con.close()
    writer = mo.DuckDBMetadataWriter(path)
    writer.ensure_schema()
    columns = {
        r[0] for r in writer.fetchall(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = 'meta' AND table_name = 'table_freshness'"
        )
    }
    assert {name for name, _ in mo.FRESHNESS_COLUMNS} <= columns
    writer.close()


def test_redshift_ddl_declares_the_freshness_columns_the_collector_migrates() -> None:
    ddl = (_REPO / "transformation/redshift/metadata/01_meta_schema.sql").read_text(encoding="utf-8")
    table = ddl.split("CREATE TABLE IF NOT EXISTS meta.table_freshness", 1)[1].split(");", 1)[0]
    for name, redshift_type in mo.FRESHNESS_COLUMNS:
        assert re.search(rf"\b{name}\s+{re.escape(redshift_type)}", table), name


def test_redshift_writer_adds_only_missing_freshness_columns() -> None:
    statements: list[str] = []

    class Cursor:
        rows: list[tuple[str]] = []

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def execute(self, sql, params=None):
            statements.append(sql)
            if "information_schema.columns" in sql:
                Cursor.rows = [("execution_id",), ("freshness_basis",)]

        def fetchall(self):
            return Cursor.rows

    class Conn:
        def cursor(self):
            return Cursor()

    writer = object.__new__(mo.RedshiftMetadataWriter)
    writer._conn = Conn()
    writer.ensure_schema()
    alters = [s for s in statements if s.startswith("ALTER TABLE")]
    assert alters == [
        "ALTER TABLE meta.table_freshness ADD COLUMN last_published_at TIMESTAMP",
        "ALTER TABLE meta.table_freshness ADD COLUMN coverage_cutoff_at TIMESTAMP",
    ]


def test_freshness_reads_date_keys_as_end_of_day(tmp_path: Path) -> None:
    import duckdb

    analytics = duckdb.connect(str(tmp_path / "analytics.duckdb"))
    analytics.execute("CREATE SCHEMA summary")
    analytics.execute("CREATE TABLE summary.daily AS SELECT 20261023 AS date_key")
    writer = mo.DuckDBMetadataWriter(tmp_path / "local_metadata.duckdb")
    writer.ensure_schema()
    mo.collect_table_freshness(
        writer,
        analytics,
        execution_id="e1",
        targets=[("summary", "daily", "date_key", 1440)],
        measured_at=datetime(2026, 10, 24, 12, 0),
    )
    lag, status = writer.fetchone(
        "SELECT lag_minutes, sla_status FROM meta.table_freshness WHERE execution_id = 'e1'"
    )
    assert (lag, status) == (720, "ok")
    writer.close()
    analytics.close()


def test_freshness_breaches_lists_only_breached_tables_of_the_run(tmp_path: Path) -> None:
    import duckdb

    analytics = duckdb.connect(str(tmp_path / "analytics.duckdb"))
    analytics.execute("CREATE SCHEMA summary")
    analytics.execute("CREATE TABLE summary.fresh AS SELECT 20261024 AS date_key")
    analytics.execute("CREATE TABLE summary.stale AS SELECT 20261020 AS date_key")
    writer = mo.DuckDBMetadataWriter(tmp_path / "local_metadata.duckdb")
    writer.ensure_schema()
    for execution_id in ("e1", "e2"):
        mo.collect_table_freshness(
            writer,
            analytics,
            execution_id=execution_id,
            targets=[
                ("summary", "fresh", "date_key", 1440),
                ("summary", "stale", "date_key", 1440),
            ],
            measured_at=datetime(2026, 10, 24, 12, 0),
        )
    breaches = mo.freshness_breaches(writer, execution_id="e1")
    assert len(breaches) == 1
    assert breaches[0].startswith("summary.stale (lag ")
    writer.close()
    analytics.close()


def test_hourly_inventory_freshness_with_stale_data_breaches_sla(tmp_path: Path) -> None:
    """P0: Hourly tables with date keys must measure actual event time, not assume end of day."""
    import duckdb

    analytics = duckdb.connect(str(tmp_path / "analytics.duckdb"))
    analytics.execute("CREATE SCHEMA silver")
    analytics.execute(
        "CREATE TABLE silver.inventory_hourly AS "
        "SELECT 20261024 AS snapshot_date_key, 7 AS snapshot_hour"
    )
    writer = mo.DuckDBMetadataWriter(tmp_path / "local_metadata.duckdb")
    writer.ensure_schema()
    
    # Measured at 4 PM (16:00) same day. Last data is from hour 7 (7-8 AM).
    # Gap is from 8:00 AM to 4:00 PM = 8 hours = 480 minutes, which exceeds 120-minute SLA.
    mo.collect_table_freshness(
        writer,
        analytics,
        execution_id="e1",
        targets=[("silver", "inventory_hourly", "snapshot_date_key", 120)],
        measured_at=datetime(2026, 10, 24, 16, 0),
    )
    lag, status = writer.fetchone(
        "SELECT lag_minutes, sla_status FROM meta.table_freshness WHERE execution_id = 'e1'"
    )
    # Should breach because 480 minutes > 120-minute SLA
    assert lag == 480, f"Expected lag = 480 min (8 hours), got {lag}"
    assert status == "breach", f"Expected breach, got {status}"
    
    breaches = mo.freshness_breaches(writer, execution_id="e1")
    assert len(breaches) == 1
    writer.close()
    analytics.close()


def test_freshness_unknown_status_is_observable(tmp_path: Path) -> None:
    """P1: Unknown freshness (metadata failures) should be trackable separately."""
    import duckdb

    analytics = duckdb.connect(str(tmp_path / "analytics.duckdb"))
    analytics.execute("CREATE SCHEMA summary")
    analytics.execute("CREATE TABLE summary.good AS SELECT 20261024 AS date_key")
    # Missing table will result in unknown status
    writer = mo.DuckDBMetadataWriter(tmp_path / "local_metadata.duckdb")
    writer.ensure_schema()
    
    mo.collect_table_freshness(
        writer,
        analytics,
        execution_id="e1",
        targets=[
            ("summary", "good", "date_key", 1440),
            ("summary", "missing", "date_key", 1440),
        ],
        measured_at=datetime(2026, 10, 24, 12, 0),
    )
    
    # Query for unknown status count
    unknown_count = writer.fetchone(
        "SELECT COUNT(*) FROM meta.table_freshness "
        "WHERE execution_id = 'e1' AND sla_status = 'unknown'"
    )[0]
    assert unknown_count == 1, "Should have 1 table with unknown status"
    
    # Verify metric can be computed
    metric_value = writer.fetchone(
        "SELECT SUM(CASE WHEN sla_status = 'unknown' THEN 1 ELSE 0 END) "
        "FROM meta.table_freshness WHERE execution_id = 'e1'"
    )[0]
    assert metric_value == 1
    
    writer.close()
    analytics.close()


def test_publish_and_gate_outcomes_are_recorded(tmp_path: Path) -> None:
    writer = mo.DuckDBMetadataWriter(tmp_path / "local_metadata.duckdb")
    writer.ensure_schema()
    mo.record_wap_publish(writer, execution_id="e1", published=["finance.fact_sales"])
    mo.record_reconciliation_results(
        writer,
        execution_id="e1",
        deltas={
            "finance.fact_sales": {"status": "WARN"},
            "summary.sales_daily_store": {"status": "WARN"},
            "finance.dim_date": {"status": "ok"},
        },
        warned=True,
        blocked=["finance.fact_sales"],
    )
    rows = dict(
        writer.fetchall(
            "SELECT check_name, status FROM meta.dq_check_result WHERE execution_id = ?",
            ("e1",),
        )
    )
    assert rows == {
        "publish:finance.fact_sales": "pass",
        "row_count:finance.fact_sales": "fail",
        "row_count:summary.sales_daily_store": "warn",
        "row_count:finance.dim_date": "pass",
        "row_count_reconciliation_summary": "fail",
    }
    writer.close()


def test_fail_open_wrapper_swallows() -> None:
    def _boom() -> None:
        raise RuntimeError("nope")

    assert mo.fail_open(_boom) is None


def test_cli_new_id() -> None:
    assert mo.main(["new-id"]) == 0


def test_summary_models_exist_and_single_fact_source() -> None:
    summary_dir = (
        _REPO / "transformation" / "dbt_project" / "models" / "marts" / "summary"
    )
    # One fact per summary. sales_daily_store is the ADR-015 exception: it
    # aggregates fact_sales and fact_returns separately before joining.
    expected = {
        "sales_daily_store.sql": ["fact_returns", "fact_sales"],
        "inventory_daily_product_store.sql": ["fact_inventory_snapshot"],
        "inventory_position_daily.sql": ["fact_inventory_snapshot"],
        "sessions_daily_platform.sql": ["fact_customer_session"],
        "consent_identity_daily.sql": ["fact_customer_session"],
    }
    for fname, facts in expected.items():
        text = (summary_dir / fname).read_text(encoding="utf-8")
        assert sorted(set(re.findall(r"ref\('(fact_\w+)'\)", text))) == facts
    segments = (summary_dir / "customer_segments.sql").read_text(encoding="utf-8")
    assert "ref('dim_customer')" in segments
    assert "ref('fact_" not in segments
    assert (_REPO / "transformation" / "dbt_project" / "tests" / "summary.yml").is_file()


def test_pipeline_signals_record_identity_changes_and_replay(tmp_path: Path) -> None:
    import duckdb

    analytics = tmp_path / "analytics.duckdb"
    con = duckdb.connect(str(analytics))
    con.execute("create schema intermediate")
    con.execute(
        "create table intermediate.int_identity_changes (change_type varchar, identifier_value varchar)"
    )
    con.execute("insert into intermediate.int_identity_changes values ('rekeyed', 'a'), ('added', 'b')")
    con.close()
    replay = tmp_path / "replay"
    replay.mkdir()
    snapshot = json.dumps({"silver.t": {"rows": 1, "hash": "1", "columns": ["k"]}})
    (replay / "first.json").write_text(snapshot, encoding="utf-8")
    (replay / "second.json").write_text(snapshot, encoding="utf-8")

    writer = mo.DuckDBMetadataWriter(tmp_path / "local_metadata.duckdb")
    writer.ensure_schema()
    written = mo.record_pipeline_signals(
        writer,
        execution_id="exec-1",
        analytics_duckdb=analytics,
        iceberg_dir=tmp_path / "missing-iceberg",
        replay_dir=replay,
    )
    rows = dict(writer.fetchall(
        "select signal_name, signal_value from meta.pipeline_signal where execution_id = 'exec-1'"
    ))
    assert written == 4
    assert rows["identity_changes_rekeyed"] == 1
    assert rows["identity_changes_added"] == 1
    assert rows["identity_changes_removed"] == 0
    assert rows["replay_match"] == 1
    assert "quarantine_rate" not in rows
