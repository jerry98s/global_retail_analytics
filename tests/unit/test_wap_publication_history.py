"""Warehouse WAP receipt, audit binding, and commit recovery tests."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from types import SimpleNamespace
from uuid import UUID

import boto3
import duckdb
import pytest

from orchestration.airflow.plugins import spark_steps
from orchestration.airflow.plugins import wap_publish as wap
from orchestration.airflow.plugins.metadata_airflow import execution_id_for_context

pytestmark = pytest.mark.unit

CANDIDATE = [("marketing", "dim_product")]
HISTORY = "control.dataset_publication_history"


def _catalog_candidate(conn, value: str = "first") -> None:
    conn.execute("CREATE SCHEMA IF NOT EXISTS marketing")
    conn.execute("CREATE SCHEMA IF NOT EXISTS marketing_pending")
    conn.execute("CREATE TABLE marketing_pending.dim_product AS SELECT ? AS label", [value])


def _finance_candidate(conn, *, held: bool = False) -> list[tuple[str, str]]:
    tables = wap.finance_publication_tables("held" if held else None)
    for schema, table in tables:
        conn.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
        conn.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}_pending")
        if (schema, table) == ("control", "pos_financial_publication"):
            conn.execute(
                "CREATE TABLE control_pending.pos_financial_publication AS SELECT "
                "? AS finance_release_id, 'delivery-3' AS source_delivery_id, "
                "20261204 AS coverage_through_date_key, CAST(NULL AS TIMESTAMP) AS published_at",
                ["finance-2" if held else "finance-1"],
            )
        elif (schema, table) == ("control", "inventory_publication"):
            conn.execute(
                "CREATE TABLE control_pending.inventory_publication AS SELECT "
                "'inventory-7' AS inventory_run_id, 123456789012345 AS bronze_snapshot_id, "
                "2026120400 AS closed_hour_exclusive, 'INCOMPLETE' AS coverage_status, "
                "1 AS incomplete_partitions, CAST(NULL AS TIMESTAMP) AS published_at",
            )
        else:
            conn.execute(f"CREATE TABLE {schema}_pending.{table} AS SELECT 1 AS id")
    return tables


def _marketing_candidate(conn, spark_id: str | None, finance_id: str | None, *, customers: bool = True) -> None:
    for schema, table in wap.MARKETING_TABLES:
        conn.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
        conn.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}_pending")
        if (schema, table) == wap.CUSTOMER_360_CONTROL:
            conn.execute(
                "CREATE TABLE control_pending.customer_360_publication AS SELECT "
                "CAST(? AS VARCHAR) AS spark_execution_id, CAST(? AS VARCHAR) AS consumed_finance_release_id, "
                "CAST(NULL AS TIMESTAMP) AS published_at",
                [spark_id, finance_id],
            )
        elif table == "dim_customer":
            conn.execute(
                "CREATE TABLE marketing_pending.dim_customer AS SELECT 1 AS customer_key, "
                "CAST(? AS VARCHAR) AS finance_release_id WHERE ?",
                [finance_id, customers],
            )
        else:
            conn.execute(f"CREATE TABLE {schema}_pending.{table} AS SELECT 1 AS id")


def test_marketing_receipt_retains_consumed_finance_when_live_finance_advances():
    with duckdb.connect() as conn:
        finance = _finance_candidate(conn)
        first_finance = wap.publish_gold(conn, finance, dialect="duckdb", execution_id="first-finance")
        _marketing_candidate(conn, "spark-17", first_finance["finance_release_id"])
        finance = _finance_candidate(conn, held=True)
        next_finance = wap.publish_gold(conn, finance, dialect="duckdb", execution_id="next-finance")
        assert next_finance["finance_release_id"] == "finance-2"

        kwargs = dict(dialect="duckdb", execution_id="marketing-run", expected_spark_execution_id="spark-17")
        result = wap.publish_gold(conn, wap.MARKETING_TABLES, **kwargs)
        assert result["spark_execution_id"] == "spark-17"
        assert result["consumed_finance_release_id"] == "finance-1"
        assert result["finance_release_id"] is None  # Marketing did not publish Finance.
        assert conn.execute(
            "SELECT c.spark_execution_id, c.consumed_finance_release_id "
            f"FROM control.customer_360_publication c JOIN {HISTORY} h ON c.published_at = h.published_at "
            "WHERE h.publication_id = ?",
            [result["publication_id"]],
        ).fetchall() == [("spark-17", "finance-1")]

        _marketing_candidate(conn, "spark-18", "finance-2")
        assert wap.publish_gold(conn, wap.MARKETING_TABLES, **kwargs) == {**result, "replayed": True}
        assert conn.execute("SELECT spark_execution_id FROM control_pending.customer_360_publication").fetchone() == (
            "spark-18",
        )
        with pytest.raises(ValueError, match="expected Spark attempt"):
            wap.publish_gold(conn, wap.MARKETING_TABLES, **{**kwargs, "expected_spark_execution_id": "spark-18"})


@pytest.mark.parametrize(
    ("statement", "error"),
    [
        ("INSERT INTO marketing_pending.dim_customer VALUES (2, 'finance-2')", "mixed or mismatched Finance lineage"),
        ("UPDATE marketing_pending.dim_customer SET finance_release_id = NULL", "mixed or mismatched Finance lineage"),
        ("UPDATE control_pending.customer_360_publication SET spark_execution_id = 'spark-16'", "pinned Spark attempt"),
        ("UPDATE control_pending.customer_360_publication SET published_at = current_timestamp", "fresh, unstamped"),
        ("DELETE FROM control_pending.customer_360_publication", "fresh, unstamped"),
        (
            "INSERT INTO control_pending.customer_360_publication "
            "SELECT * FROM control_pending.customer_360_publication",
            "fresh, unstamped",
        ),
    ],
)
def test_invalid_marketing_lineage_leaves_previous_release_intact(statement, error):
    with duckdb.connect() as conn:
        _marketing_candidate(conn, "spark-15", "finance-0")
        first = wap.publish_gold(conn, wap.MARKETING_TABLES, dialect="duckdb", execution_id="old")
        _marketing_candidate(conn, "spark-17", "finance-1")
        conn.execute(statement)

        with pytest.raises(RuntimeError, match=error):
            wap.publish_gold(
                conn, wap.MARKETING_TABLES, dialect="duckdb", execution_id="bad",
                expected_spark_execution_id="spark-17",
            )
        assert wap.get_committed_publication(conn, "marketing", "bad", dialect="duckdb") is None
        assert conn.execute(f"SELECT publication_id FROM {HISTORY}").fetchall() == [(first["publication_id"],)]
        assert conn.execute("SELECT spark_execution_id FROM control.customer_360_publication").fetchone() == ("spark-15",)
        assert conn.execute("SELECT finance_release_id FROM marketing.dim_customer").fetchone() == ("finance-0",)


def test_marketing_receipt_preserves_lineage_for_empty_dimension():
    with duckdb.connect() as conn:
        _marketing_candidate(conn, "spark-17", "finance-1", customers=False)
        result = wap.publish_gold(conn, wap.MARKETING_TABLES, dialect="duckdb")
        assert result["spark_execution_id"] == "spark-17"
        assert result["consumed_finance_release_id"] == "finance-1"
        assert conn.execute("SELECT COUNT(*) FROM marketing.dim_customer").fetchone() == (0,)


def test_fixture_can_explicitly_publish_without_a_spark_or_finance_release():
    with duckdb.connect() as conn:
        _marketing_candidate(conn, None, None)
        with pytest.raises(ValueError, match="Spark execution ID"):
            wap.publish_gold(conn, wap.MARKETING_TABLES, dialect="duckdb")
        result = wap.publish_gold(conn, wap.MARKETING_TABLES, dialect="duckdb", allow_untracked_spark=True)
        assert result["spark_execution_id"] is result["consumed_finance_release_id"] is None


def test_marketing_receipt_failure_rolls_back_control_and_still_allows_retry(monkeypatch):
    with duckdb.connect() as conn:
        _marketing_candidate(conn, "spark-17", "finance-1")
        real_append = wap._append_receipt

        def fail_receipt(*args, **kwargs):
            real_append(*args, **kwargs)
            raise RuntimeError("interrupted before commit")

        kwargs = dict(dialect="duckdb", idempotency_key="marketing-retry", expected_spark_execution_id="spark-17")
        monkeypatch.setattr(wap, "_append_receipt", fail_receipt)
        with pytest.raises(RuntimeError, match="interrupted before commit"):
            wap.publish_gold(conn, wap.MARKETING_TABLES, **kwargs)
        assert wap.get_committed_publication(conn, "marketing", "marketing-retry", dialect="duckdb") is None
        assert not wap._table_exists(conn, "control", "customer_360_publication", "duckdb")
        assert conn.execute("SELECT published_at FROM control_pending.customer_360_publication").fetchone() == (None,)

        monkeypatch.setattr(wap, "_append_receipt", real_append)
        result = wap.publish_gold(conn, wap.MARKETING_TABLES, **kwargs)
        assert wap.publish_gold(conn, wap.MARKETING_TABLES, **kwargs) == {**result, "replayed": True}


def test_pre_lineage_marketing_receipt_is_readable_and_retryable_after_upgrade():
    legacy_tables = [table for table in wap.MARKETING_TABLES if table != wap.CUSTOMER_360_CONTROL]
    with duckdb.connect() as conn:
        _marketing_candidate(conn, None, None)
        old = wap.publish_gold(conn, legacy_tables, scope="marketing", dialect="duckdb", execution_id="old")
        for column in ("spark_execution_id", "consumed_finance_release_id"):
            conn.execute(f"ALTER TABLE {HISTORY} DROP COLUMN {column}")

        expected = {key: value for key, value in old.items() if key != "replayed"}
        assert wap.get_committed_publication(conn, "marketing", "old", dialect="duckdb") == expected
        assert "spark_execution_id" not in wap._columns(conn, "control", "dataset_publication_history", "duckdb")
        assert wap.publish_gold(
            conn, wap.MARKETING_TABLES, dialect="duckdb", execution_id="old",
        ) == {**expected, "replayed": True}
        assert conn.execute("SELECT COUNT(*) FROM control_pending.customer_360_publication").fetchone() == (1,)


def test_marketing_publish_binds_the_exact_spark_attempt_submitted_by_airflow(monkeypatch):
    xcom = {}
    steps = []
    monkeypatch.setattr(boto3, "client", lambda _: object())

    def submit(_, cluster_id, dispatched):
        assert cluster_id == "test-emr"
        steps.extend(dispatched)
        return ["test-step"]

    monkeypatch.setattr(spark_steps, "submit_when_idle", submit)
    dag_run = SimpleNamespace(dag_id="marketing", run_id="manual-42")
    context = {
        "dag": SimpleNamespace(dag_id=dag_run.dag_id),
        "dag_run": dag_run,
        "logical_date": datetime(2026, 12, 6, tzinfo=timezone.utc),
        "ti": SimpleNamespace(
            xcom_push=lambda key, value: xcom.update({("spark_identity_resolution", key): value}),
            xcom_pull=lambda task_ids, key=None: xcom.get((task_ids, key)),
        ),
    }
    with pytest.raises(ValueError, match="authority manifest"):
        spark_steps.submit_spark_step_task(
            "test-emr", [spark_steps.spark_step("hourly")], track_execution_attempt=True, **context,
        )
    digest = "a" * 64
    return_value = spark_steps.submit_spark_step_task(
        "test-emr", [spark_steps.spark_step("hourly")], track_execution_attempt=True,
        identity_link_manifest="s3://test-bucket/authority/release.json",
        identity_link_sha256=digest, **context,
    )
    expected = xcom["spark_identity_resolution", spark_steps.SPARK_EXECUTION_XCOM]
    assert UUID(expected).hex == expected
    assert f" --execution-id {expected} " in steps[0]["HadoopJarStep"]["Args"][-1]
    assert steps[0]["HadoopJarStep"]["Args"][-1].endswith(f" --identity-link-sha256 {digest}")
    assert return_value == ["test-step"]

    with duckdb.connect() as conn:
        _marketing_candidate(conn, "different-attempt", "finance-1")
        audit = {
            "scope": "marketing",
            "blocked": [],
            "deltas": {f"{schema}.{table}": {"current": 1} for schema, table in wap.MARKETING_TABLES},
        }
        xcom["row_count_reconciliation", None] = audit
        duckdb_publish = wap.publish_gold
        monkeypatch.setattr(wap, "publish_gold", lambda _, tables, **kw: duckdb_publish(
            conn, tables, dialect="duckdb", **kw,
        ))
        monkeypatch.setattr(wap, "_connect_redshift", lambda: SimpleNamespace(close=lambda: None))
        monkeypatch.setattr(wap, "_emit_metadata", lambda *_: None)
        with pytest.raises(RuntimeError, match="pinned Spark attempt"):
            wap.publish_marketing_task(**context)

        conn.execute("UPDATE control_pending.customer_360_publication SET spark_execution_id = ?", [expected])
        first = wap.publish_marketing_task(**context)
        xcom.clear()  # A retry need not have the original audit, pin or pending tables.
        assert first["spark_execution_id"] == expected
        assert wap.publish_marketing_task(**context) == {**first, "replayed": True}


def test_history_links_scope_releases_and_records_only_committed_control_provenance():
    with duckdb.connect() as conn:
        full = _finance_candidate(conn)
        first = wap.publish_gold(
            conn, full, dialect="duckdb", scope="finance", execution_id="task1", idempotency_key="k1",
        )
        _catalog_candidate(conn)
        catalog = wap.publish_gold(
            conn, CANDIDATE, dialect="duckdb", scope="catalog", idempotency_key="k1",
        )
        held = _finance_candidate(conn, held=True)
        second = wap.publish_gold(conn, held, dialect="duckdb", execution_id="task2")

        assert first["prior_publication_id"] is None
        assert catalog["prior_publication_id"] is None
        assert second["prior_publication_id"] == first["publication_id"]
        assert [first["publication_sequence"], second["publication_sequence"], catalog["publication_sequence"]] == [1, 2, 1]
        assert first["execution_id"] == "task1"
        assert second["scope"] == "finance"
        assert second["execution_id"] == second["idempotency_key"] == "task2"
        assert second["finance_release_id"] == "finance-2"
        assert first["source_delivery_id"] == second["source_delivery_id"] == "delivery-3"
        assert first["coverage_through_date_key"] == 20261204
        assert first["inventory_run_id"] == "inventory-7"
        assert first["bronze_snapshot_id"] == 123456789012345
        assert first["closed_hour_exclusive"] == 2026120400
        assert first["coverage_status"] == "INCOMPLETE"
        assert first["incomplete_partitions"] == 1
        assert second["inventory_run_id"] is None
        assert second["closed_hour_exclusive"] is None
        assert catalog["finance_release_id"] is None
        assert json.loads(conn.execute(
            f"SELECT published_tables FROM {HISTORY} WHERE publication_id = ?", [second["publication_id"]],
        ).fetchone()[0]) == [f"{schema}.{table}" for schema, table in held]
        assert conn.execute(
            f"SELECT h.inventory_run_id, h.closed_hour_exclusive FROM {HISTORY} h "
            "JOIN control.inventory_publication l ON h.published_at = l.published_at "
            "WHERE h.publication_id = ?", [first["publication_id"]],
        ).fetchall() == [("inventory-7", 2026120400)]


def test_failure_inserting_the_receipt_rolls_back_live_and_pending_stamp(monkeypatch):
    with duckdb.connect() as conn:
        tables = _finance_candidate(conn)
        first = wap.publish_gold(conn, tables, dialect="duckdb", execution_id="old")
        _finance_candidate(conn)
        conn.execute("UPDATE control_pending.inventory_publication SET inventory_run_id='inventory-8'")
        real_exec = wap._exec

        def fail_receipt(conn, sql, dialect, params=()):
            if sql.startswith(f"INSERT INTO {HISTORY}"):
                raise RuntimeError("history write failed")
            return real_exec(conn, sql, dialect, params)

        monkeypatch.setattr(wap, "_exec", fail_receipt)
        with pytest.raises(RuntimeError, match="history write failed"):
            wap.publish_gold(conn, tables, dialect="duckdb", execution_id="new")

        assert conn.execute(f"SELECT publication_id FROM {HISTORY}").fetchall() == [(first["publication_id"],)]
        assert conn.execute("SELECT inventory_run_id FROM control.inventory_publication").fetchone() == ("inventory-7",)
        assert conn.execute("SELECT published_at FROM control_pending.inventory_publication").fetchone() == (None,)
        monkeypatch.setattr(wap, "_exec", real_exec)
        second = wap.publish_gold(conn, tables, dialect="duckdb", execution_id="new")
        assert second["prior_publication_id"] == first["publication_id"]
        assert second["inventory_run_id"] == "inventory-8"


def test_recover_after_ambiguous_commit_and_do_not_touch_pending(tmp_path, monkeypatch):
    db = tmp_path / "receipt.duckdb"
    real_commit = wap._commit

    def commit_then_lose_ack(conn, dialect):
        real_commit(conn, dialect)
        raise ConnectionError("commit acknowledgment lost")

    with duckdb.connect(str(db)) as conn:
        _catalog_candidate(conn)
        monkeypatch.setattr(wap, "_commit", commit_then_lose_ack)
        with pytest.raises(ConnectionError, match="acknowledgment lost"):
            wap.publish_gold(conn, CANDIDATE, dialect="duckdb", idempotency_key="stable")
    monkeypatch.setattr(wap, "_commit", real_commit)
    with duckdb.connect(str(db)) as conn:
        conn.execute("DROP TABLE marketing_pending.dim_product")
        durable = wap.get_committed_publication(conn, "catalog", "stable", dialect="duckdb")
        assert durable is not None
        assert wap.publish_gold(
            conn, CANDIDATE, dialect="duckdb", idempotency_key="stable", audit_result={},
        ) == {**durable, "replayed": True}
        _catalog_candidate(conn, "next candidate")
        assert wap.publish_gold(
            conn, CANDIDATE, dialect="duckdb", idempotency_key="stable",
        ) == {**durable, "replayed": True}
        assert conn.execute("SELECT label FROM marketing.dim_product").fetchone() == ("first",)
        assert conn.execute("SELECT label FROM marketing_pending.dim_product").fetchone() == ("next candidate",)
        assert conn.execute(f"SELECT COUNT(*) FROM {HISTORY}").fetchone() == (1,)


def test_cleanup_failure_does_not_change_success_or_repeat_the_release(monkeypatch):
    with duckdb.connect() as conn:
        _catalog_candidate(conn)
        real_exec = wap._exec

        def fail_cleanup(conn, sql, dialect, params=()):
            if sql.startswith("DROP TABLE IF EXISTS marketing_pending.dim_product"):
                raise RuntimeError("cleanup failed")
            return real_exec(conn, sql, dialect, params)

        monkeypatch.setattr(wap, "_exec", fail_cleanup)
        first = wap.publish_gold(conn, CANDIDATE, dialect="duckdb", execution_id="stable")
        assert not first["replayed"]
        assert conn.execute("SELECT label FROM marketing_pending.dim_product").fetchone() == ("first",)
        retry = wap.publish_gold(conn, CANDIDATE, dialect="duckdb", execution_id="stable")
        assert retry == {**first, "replayed": True}
        assert conn.execute(f"SELECT COUNT(*) FROM {HISTORY}").fetchone() == (1,)


def test_reusing_key_for_different_request_is_rejected():
    with duckdb.connect() as conn:
        _catalog_candidate(conn)
        wap.publish_gold(conn, CANDIDATE, dialect="duckdb", scope="catalog", idempotency_key="same")
        with pytest.raises(ValueError, match="different execution or table set"):
            wap.publish_gold(
                conn, CANDIDATE, dialect="duckdb", scope="catalog", idempotency_key="same", execution_id="changed",
            )
        with pytest.raises(ValueError, match="different execution or table set"):
            wap.publish_gold(
                conn, wap.MARKETING_TABLES, dialect="duckdb", scope="catalog", idempotency_key="same",
            )


@pytest.mark.parametrize(
    ("audit", "message"),
    [
        ({}, "exact publication set"),
        ({"scope": "marketing", "blocked": [], "deltas": {"marketing.dim_product": {"current": 1}}}, "exact publication set"),
        ({"scope": "catalog", "blocked": ["marketing.dim_product"], "deltas": {}}, "exact publication set"),
        ({"scope": "catalog", "blocked": [], "deltas": {"marketing.dim_product": {"current": 0}}}, "audit counted 0"),
    ],
)
def test_bad_row_count_audit_cannot_publish_or_leave_receipt(audit, message):
    with duckdb.connect() as conn:
        _catalog_candidate(conn)
        with pytest.raises(RuntimeError, match=message):
            wap.publish_gold(conn, CANDIDATE, dialect="duckdb", execution_id="bad", audit_result=audit)
        assert wap.get_committed_publication(conn, "catalog", "bad", dialect="duckdb") is None
        assert not wap._table_exists(conn, "marketing", "dim_product", "duckdb")
        assert wap._table_exists(conn, "marketing_pending", "dim_product", "duckdb")


def test_airflow_finance_binds_audit_and_pin_and_replays_with_missing_pending(monkeypatch):
    with duckdb.connect() as conn:
        tables = _finance_candidate(conn, held=True)
        audit = {
            "scope": "finance",
            "blocked": [],
            "deltas": {f"{schema}.{table}": {"current": 1} for schema, table in tables},
        }
        xcom = {"pin_pos_delivery": json.dumps({"run_id": "wrong"}), "row_count_reconciliation": audit}
        context = {
            "dag": SimpleNamespace(dag_id="warehouse"),
            "dag_run": SimpleNamespace(run_id="manual-42"),
            "ti": SimpleNamespace(xcom_pull=lambda task_ids: xcom.get(task_ids)),
        }
        duckdb_publish = wap.publish_gold
        monkeypatch.setattr(wap, "publish_gold", lambda _, tables, **kw: duckdb_publish(
            conn, tables, dialect="duckdb", **kw,
        ))
        monkeypatch.setattr(wap, "_connect_redshift", lambda: SimpleNamespace(close=lambda: None))
        monkeypatch.setattr(wap, "_emit_metadata", lambda *_: None)
        with pytest.raises(RuntimeError, match="does not match the pinned delivery"):
            wap.publish_finance_summary_task(inventory_outcome="held", **context)
        xcom["pin_pos_delivery"] = json.dumps({"run_id": "delivery-3"})
        first = wap.publish_finance_summary_task(inventory_outcome="held", **context)
        xcom.clear()  # A committed receipt is authoritative even when audit results are gone.
        retry = wap.publish_finance_summary_task(inventory_outcome="held", **context)
        assert first["idempotency_key"] == first["execution_id"] == execution_id_for_context(context)
        assert retry == {**first, "replayed": True}


def test_redshift_locks_before_history_reads_and_commits_receipt_with_live_sql():
    class Connection:
        def __init__(self):
            self.events = []
            self.receipt = None

        def cursor(self):
            return Cursor(self)

        def commit(self):
            self.events.append("COMMIT")

    class Cursor:
        def __init__(self, conn):
            self.conn = conn
            self.rows = []

        def execute(self, sql, params=()):
            self.conn.events.append(sql)
            if "FROM information_schema.tables" in sql:
                self.rows = [(1,)]
            elif "SELECT column_name, data_type" in sql:
                self.rows = [("label", "character varying", 32, None, None)]
            elif "SELECT column_name FROM" in sql:
                self.rows = (
                    [("spark_execution_id",), ("consumed_finance_release_id",)]
                    if params == ("control", "dataset_publication_history") else [("label",)]
                )
            elif f"INSERT INTO {HISTORY}" in sql:
                assert "SYSDATE" in sql
                self.conn.receipt = [*params[:6], datetime(2026, 12, 6), *params[6:]]
            elif f"FROM {HISTORY} WHERE scope = %s AND idempotency_key = %s" in sql and self.conn.receipt:
                self.rows = [self.conn.receipt]

        def fetchall(self):
            return self.rows

        def close(self):
            pass

    conn = Connection()
    result = wap.publish_gold(conn, CANDIDATE, execution_id="redshift-test")
    bootstrap_commit, publication_commit, cleanup_commit = [
        i for i, sql in enumerate(conn.events) if sql == "COMMIT"
    ]
    assert conn.events[bootstrap_commit + 1] == f"LOCK TABLE {HISTORY}"
    publish_stmts = conn.events[bootstrap_commit + 2:publication_commit]
    assert "FROM information_schema.columns" in publish_stmts[0]
    assert f"FROM {HISTORY} WHERE scope = %s AND idempotency_key = %s" in publish_stmts[1]
    assert "DELETE FROM marketing.dim_product" in publish_stmts
    assert any(sql.startswith(f"INSERT INTO {HISTORY}") for sql in publish_stmts)
    assert conn.events[publication_commit + 1:cleanup_commit] == [
        "DROP TABLE IF EXISTS marketing_pending.dim_product",
    ]
    assert result["count"] == 1


def test_redshift_autocommit_cannot_partially_publish():
    with pytest.raises(ValueError, match="autocommit disabled"):
        wap.publish_gold(SimpleNamespace(autocommit=True), CANDIDATE)
