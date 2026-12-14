"""Verify the finance publication boundary in a disposable dbt warehouse.

Run with pytest tests/integration/verify_customer_finance_publication.py
-m integration_duckdb. The fixture supplies finance candidates at fact grain,
then uses the production dbt models and WAP helpers. It never opens the local
stack's DuckDB database or a cloud connection.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest

from orchestration.airflow.plugins.wap_publish import (
    FINANCE_SUMMARY_TABLES,
    clone_live_to_pending,
    publish_gold,
)

_DBT = shutil.which("dbt", path=str(Path(sys.executable).parent)) or shutil.which("dbt")
_DBT_DIR = Path(__file__).resolve().parents[2] / "transformation" / "dbt_project"
_PUBLISH = [
    ("finance", "fact_sales"),
    ("finance", "fact_returns"),
    ("finance", "loyalty_purchase_daily"),
    ("finance", "loyalty_refunds_daily"),
    ("control", "pos_financial_publication"),
]
_PRODUCTS = ("loyalty_purchase_daily", "loyalty_refunds_daily", "pos_financial_publication")
_CUSTOMER = ("int_customer_financial_activity", "int_rfm_scoring", "dim_customer")

pytestmark = [
    pytest.mark.integration_duckdb,
    pytest.mark.skipif(_DBT is None, reason="dbt not installed (uv sync --group dev)"),
]


def _dbt(
    tmp: Path, command: str, models: tuple[str, ...], *,
    exit_code: int = 0, **variables: str | int,
) -> str:
    cmd = [_DBT, command, "--profiles-dir", str(tmp), "--target", "local"]
    if models:
        cmd += ["--select", *models]
    if command == "build":
        cmd += ["--indirect-selection", "cautious"]
    if variables:
        cmd += ["--vars", json.dumps(variables)]
    env = {
        **os.environ,
        "DBT_TARGET_PATH": str(tmp / "target"),
        "DBT_LOG_PATH": str(tmp / "logs"),
    }
    result = subprocess.run(
        cmd, cwd=_DBT_DIR, env=env, encoding="utf-8", errors="replace",
        capture_output=True, check=False,
    )
    assert result.returncode == exit_code, f"{' '.join(cmd)}\n{result.stdout}\n{result.stderr}"
    return result.stdout


@pytest.fixture
def finance_db(tmp_path: Path) -> Path:
    db = tmp_path / "local_retail.duckdb"
    (tmp_path / "profiles.yml").write_text(
        "global_retail_analytics:\n"
        "  target: local\n"
        "  outputs:\n"
        "    local:\n"
        "      type: duckdb\n"
        f"      path: '{db.as_posix()}'\n"
        "      threads: 1\n",
        encoding="utf-8",
    )
    with duckdb.connect(str(db)) as con:
        for schema in ("finance", "finance_pending", "control", "intermediate"):
            con.execute(f"create schema {schema}")
        con.execute(
            """
            create table finance_pending.fact_sales (
                date_key integer, transaction_id varchar, line_item_number integer,
                loyalty_id varchar, store_key integer, is_voided boolean,
                quantity_sold integer, gross_revenue decimal(18,2),
                net_revenue decimal(18,2), gross_margin decimal(18,2)
            );
            insert into finance_pending.fact_sales values
              (20261120, 'T1', 1, 'L1001', 1, false, 2, 21.00, 20.10, 4.01),
              (20261120, 'T1', 2, 'L1001', 1, false, 2, 27.00, 25.90, 5.19),
              (20261121, 'T2', 1, 'L2002', 1, false, 1, 31.00, 30.00, 6.00),
              (20261121, 'T3', 1, 'L2002', 1, false, 1, 46.00, 45.00, 9.00),
              (20261121, 'T4', 1, 'L3003', 1, false, 1, 23.00, 22.00, 4.40),
              (20261122, 'T5', 1, 'L1001', 1, false, 1, 51.00, 50.00, 10.00),
              (20261122, 'VOID', 1, 'L1001', 1, true, 1, 100.00, 100.00, 20.00),
              (20261123, 'ANON', 1, null, 1, false, 2, 8.00, 7.00, 1.40);
            create table finance_pending.fact_returns (
                date_key integer, original_date_key integer, return_id varchar,
                return_line_number integer, original_transaction_id varchar,
                original_line_item_number integer, original_loyalty_id varchar, store_key integer,
                return_status varchar, eligibility_status varchar, is_refund_recognized boolean,
                quantity_returned integer, refund_amount decimal(18,2)
            );
            insert into finance_pending.fact_returns values
              (20261122, 20261120, 'R1', 1, 'T1', 1, 'L1001', 2, 'COMPLETED', 'ELIGIBLE', true, 1, 10.05),
              (20261122, 20261120, 'R1', 2, 'T1', 2, 'L1001', 2, 'COMPLETED', 'ELIGIBLE', true, 1, 12.95),
              (20261123, 20261120, 'R2', 1, 'T1', 1, 'L1001', 2, 'COMPLETED', 'ELIGIBLE', true, 1, 10.05),
              (20261123, 20261120, 'R2', 2, 'T1', 2, 'L1001', 2, 'COMPLETED', 'ELIGIBLE', true, 1, 12.95),
              (20261123, 20261120, 'RJ', 1, 'T1', 1, 'L1001', 2, 'REJECTED', 'ELIGIBLE', false, 1, 1.00),
              (20261123, 20261122, 'RV', 1, 'VOID', 1, 'L1001', 2, 'COMPLETED', 'VOIDED_SALE', false, 1, 100.00),
              (20261123, 20261123, 'RA', 1, 'ANON', 1, null, 2, 'COMPLETED', 'ELIGIBLE', true, 1, 2.10);
            create table intermediate.int_identity_resolution (
                identifier_type varchar, identifier_value varchar, customer_key bigint,
                component_rep_type varchar, component_rep_node varchar
            );
            insert into intermediate.int_identity_resolution values
                ('loyalty_id', 'L1001', 101, 'loyalty_id', 'loyalty:L1001'),
                ('loyalty_id', 'L2002', 202, 'loyalty_id', 'loyalty:L2002'),
                ('customer_id', 'C4004', 404, 'customer_id', 'customer:C4004');
            create table intermediate.int_customer_consent (
                customer_key bigint, marketing_consent boolean, analytics_consent boolean
            );
            """
        )
    if not (_DBT_DIR / "dbt_packages" / "dbt_utils").is_dir():
        _dbt(tmp_path, "deps", ())
    return db


def _rows(db: Path, query: str) -> list[tuple]:
    with duckdb.connect(str(db), read_only=True) as con:
        return con.sql(query).fetchall()


def _publish(db: Path) -> None:
    assert set(_PUBLISH) <= set(FINANCE_SUMMARY_TABLES)
    with duckdb.connect(str(db)) as con:
        result = publish_gold(con, _PUBLISH, dialect="duckdb")
    assert result["count"] == len(_PUBLISH)


def _candidate(db: Path, source: str) -> None:
    _dbt(
        db.parent, "run", _PRODUCTS, wap_phase="pending",
        pos_source_delivery_id=source, pos_coverage_through_date_key=20261124,
    )


def _rfm(db: Path) -> dict[int, tuple]:
    _dbt(db.parent, "run", _CUSTOMER, wap_phase="pending")
    return {
        key: (recency, orders, monetary, refunded, net)
        for key, recency, orders, monetary, refunded, net in _rows(
            db,
            """
            select customer_key, recency_days, frequency_orders, monetary_value,
                   recognized_refund_amount, refund_adjusted_spend
            from intermediate.int_rfm_scoring
            """,
        )
    }


def _profiles(db: Path) -> list[tuple]:
    return _rows(
        db,
        """
        select customer_key, loyalty_id, graph_anchor_type, graph_anchor_value, associated_loyalty_count,
               sales_before_refunds, recognized_refund_amount, refund_adjusted_spend,
               purchase_frequency, last_purchase_date
        from marketing_pending.dim_customer
        order by customer_key
        """,
    )


_NO_RELEASE = (404, None, "customer_id", "C4004", 0, None, None, None, None, None)
_NO_ACTIVITY = (404, None, "customer_id", "C4004", 0, Decimal(0), Decimal(0), Decimal(0), 0, None)


def _financial_totals(db: Path) -> list[tuple]:
    return _rows(
        db,
        """
        select attribution_status, sum(purchase_frequency), sum(sales_before_refunds),
               sum(recognized_refund_amount), sum(refund_adjusted_spend)
        from intermediate.int_customer_financial_activity
        group by attribution_status
        order by attribution_status
        """,
    )


def test_committed_finance_replay_merge_and_empty_day(finance_db: Path) -> None:
    db = finance_db
    _candidate(db, "delivery-a")
    _dbt(
        db.parent, "test", ("pos_loyalty_finance_reconciles", "pos_returns_stay_within_original_sale"),
        wap_phase="pending",
    )
    assert not _rows(
        db, "select * from information_schema.tables where table_schema = 'finance'"
    )
    # A complete pending release is still invisible to a first marketing run.
    assert _rfm(db) == {}
    assert _profiles(db)[-1] == _NO_RELEASE
    assert _rows(
        db, "select distinct finance_release_id from intermediate.int_customer_financial_activity"
    ) == [(None,)]
    before_invocation = datetime.now(timezone.utc).replace(tzinfo=None)
    _dbt(db.parent, "build", ("dim_customer",), wap_phase="pending")
    after_invocation = datetime.now(timezone.utc).replace(tzinfo=None)
    clock_query = (
        "select distinct marketing_eligibility_checked_at, marketing_eligibility_expires_at "
        "from marketing_pending.dim_customer"
    )
    (checked_at, expires_at), = _rows(db, clock_query)
    assert before_invocation <= checked_at <= after_invocation
    assert expires_at == checked_at + timedelta(hours=2)
    _dbt(
        db.parent, "run", ("dim_customer",), wap_phase="pending",
        marketing_eligibility_horizon_hours=1,
    )
    (checked_at, expires_at), = _rows(db, clock_query)
    assert expires_at == checked_at + timedelta(hours=1)
    invalid_horizon = _dbt(
        db.parent, "run", ("dim_customer",), wap_phase="pending",
        marketing_eligibility_horizon_hours=0, exit_code=2,
    )
    assert "marketing_eligibility_horizon_hours must be a positive integer" in invalid_horizon

    _publish(db)
    assert _rows(
        db, "select source_delivery_id, coverage_through_date_key, last_purchase_date_key, "
        "published_at is not null from control.pos_financial_publication"
    ) == [("delivery-a", 20261124, 20261123, True)]
    assert _rows(
        db, "select date_key, loyalty_id, transaction_count, units_sold, net_revenue "
        "from finance.loyalty_purchase_daily order by date_key, loyalty_id"
    ) == [
        (20261120, "L1001", 1, 4, Decimal("46.00")),
        (20261121, "L2002", 2, 2, Decimal("75.00")),
        (20261121, "L3003", 1, 1, Decimal("22.00")),
        (20261122, "L1001", 1, 1, Decimal("50.00")),
    ]
    assert _rows(
        db, "select date_key, loyalty_id, refund_transaction_count, units_returned, refund_amount "
        "from finance.loyalty_refunds_daily order by date_key"
    ) == [
        (20261122, "L1001", 1, 2, Decimal("23.00")),
        (20261123, "L1001", 1, 2, Decimal("23.00")),
    ]
    assert _rfm(db) == {
        101: (1, 2, Decimal("96.00"), Decimal("46.00"), Decimal("50.00")),
        202: (2, 2, Decimal("75.00"), Decimal("0.00"), Decimal("75.00")),
    }
    finance_totals = _financial_totals(db)
    _dbt(db.parent, "test", ("customer_financial_activity_reconciles",), wap_phase="pending")
    assert finance_totals == [
        ("anonymous", 1, Decimal("7.00"), Decimal("2.10"), Decimal("4.90")),
        ("mapped", 4, Decimal("171.00"), Decimal("46.00"), Decimal("125.00")),
        ("unmapped", 1, Decimal("22.00"), Decimal("0.00"), Decimal("22.00")),
    ]

    # Give the first two cards one current profile and map the previously
    # unmapped card to a second profile. The committed release does not change.
    with duckdb.connect(str(db)) as con:
        con.execute(
            "update intermediate.int_identity_resolution "
            "set customer_key = 101, component_rep_node = 'loyalty:L1001' "
            "where identifier_value = 'L2002'"
        )
        con.execute(
            "insert into intermediate.int_identity_resolution values "
            "('loyalty_id', 'L3003', 303, 'loyalty_id', 'loyalty:L3003')"
        )
    assert _rfm(db) == {
        101: (1, 4, Decimal("171.00"), Decimal("46.00"), Decimal("125.00")),
        303: (2, 1, Decimal("22.00"), Decimal("0.00"), Decimal("22.00")),
    }
    assert _profiles(db) == [
        (101, "L2002", "loyalty_id", "L1001", 2, Decimal(171), Decimal(46), Decimal(125), 4, date(2026, 11, 22)),
        (303, "L3003", "loyalty_id", "L3003", 1, Decimal(22), Decimal(0), Decimal(22), 1, date(2026, 11, 21)),
        _NO_ACTIVITY,
    ]

    with duckdb.connect(str(db)) as con:
        con.execute(
            "update intermediate.int_identity_resolution "
            "set customer_key = 101, component_rep_node = 'loyalty:L1001' "
            "where identifier_value = 'L3003'"
        )
        clone_live_to_pending(con, _PUBLISH, dialect="duckdb")
        con.execute("update finance_pending.fact_sales set is_voided = true where transaction_id = 'T1'")
        con.execute(
            "update finance_pending.fact_returns "
            "set is_refund_recognized = false, eligibility_status = 'VOIDED_SALE' "
            "where original_transaction_id = 'T1'"
        )
    _candidate(db, "delivery-b")
    assert _rfm(db) == {101: (1, 5, Decimal("193.00"), Decimal("46.00"), Decimal("147.00"))}
    assert _profiles(db) == [
        (101, "L3003", "loyalty_id", "L1001", 3, Decimal(193), Decimal(46), Decimal(147), 5, date(2026, 11, 22)),
        _NO_ACTIVITY,
    ]

    previous_control = _rows(db, "select * from control.pos_financial_publication")
    with duckdb.connect(str(db)) as con:
        con.execute("update finance_pending.loyalty_purchase_daily set net_revenue = net_revenue + 0.01")
    failure = _dbt(
        db.parent, "test", ("pos_loyalty_finance_reconciles",),
        exit_code=1, wap_phase="pending",
    )
    assert "Failure in test pos_loyalty_finance_reconciles" in failure
    assert _rows(db, "select * from control.pos_financial_publication") == previous_control
    assert _rows(db, "select sum(net_revenue) from finance.loyalty_purchase_daily") == [(Decimal("193.00"),)]

    _candidate(db, "delivery-b")
    with duckdb.connect(str(db)) as con:
        # The last insert fails after WAP has attempted to replace the fact
        # rows and aggregate tables. Its transaction must roll them all back.
        con.execute(
            "alter table control_pending.pos_financial_publication "
            "alter column coverage_through_date_key type varchar"
        )
        con.execute("update control_pending.pos_financial_publication set coverage_through_date_key = 'bad'")
        with pytest.raises(duckdb.ConversionException):
            publish_gold(con, _PUBLISH, dialect="duckdb")
    assert _rows(db, "select * from control.pos_financial_publication") == previous_control
    assert _rows(db, "select sum(net_revenue) from finance.loyalty_purchase_daily") == [(Decimal("193.00"),)]

    _candidate(db, "delivery-b")
    _dbt(db.parent, "test", ("pos_loyalty_finance_reconciles",), wap_phase="pending")
    _publish(db)
    expected = {101: (1, 4, Decimal("147.00"), Decimal("0.00"), Decimal("147.00"))}
    restated_profiles = [
        (101, "L3003", "loyalty_id", "L1001", 3, Decimal(147), Decimal(0), Decimal(147), 4, date(2026, 11, 22)),
        _NO_ACTIVITY,
    ]
    assert _rfm(db) == expected
    assert _profiles(db) == restated_profiles
    assert not _rows(db, "select * from finance.loyalty_purchase_daily where date_key = 20261120")
    assert not _rows(db, "select * from finance.loyalty_refunds_daily")

    with duckdb.connect(str(db)) as con:
        clone_live_to_pending(con, _PUBLISH, dialect="duckdb")
    _candidate(db, "delivery-b")
    _publish(db)
    assert _rfm(db) == expected
    assert _profiles(db) == restated_profiles


def test_sale_restatement_changes_attribution_on_later_return_days(finance_db: Path) -> None:
    db = finance_db
    returns = [("finance", "fact_returns")]
    with duckdb.connect(str(db)) as con:
        con.execute(
            """
            drop table finance_pending.fact_returns;
            create schema staging;
            create schema marketing;
            create table finance.dim_store as select 'S2' as store_id, 2 as store_key;
            create table marketing.dim_product (
                product_id varchar, product_key bigint, effective_from date, effective_to date
            );
            insert into marketing.dim_product values ('P1', 11, date '2026-01-01', null);
            create table staging.stg_pos_transactions (
                transaction_id varchar, line_item_number integer, product_id varchar,
                loyalty_id varchar, transaction_date date, dt date, is_voided boolean
            );
            insert into staging.stg_pos_transactions values
              ('T1', 1, 'P1', ' L1001 ', date '2026-11-20', date '2026-11-20', false),
              ('T2', 1, 'P1', 'OTHER', date '2026-11-21', date '2026-11-21', false);
            create table staging.stg_pos_returns (
                return_id varchar, return_line_number integer, return_date date, dt date,
                original_transaction_id varchar, original_line_item_number integer,
                product_id varchar, return_store_id varchar, quantity_returned integer,
                refund_amount decimal(18,2), return_status varchar, reason_code varchar, processed_at timestamp
            );
            insert into staging.stg_pos_returns values
              ('R1', 1, date '2026-11-22', date '2026-11-22', 'T1', 1, 'P1', 'S2', 1, 10.05,
                'COMPLETED', 'OTHER', timestamp '2026-11-22 12:00:00'),
              ('R2', 1, date '2026-11-23', date '2026-11-23', 'T1', 1, 'P1', 'S2', 1, 10.05,
                'COMPLETED', 'OTHER', timestamp '2026-11-23 12:00:00'),
              ('KEEP', 1, date '2026-11-24', date '2026-11-24', 'T2', 1, 'P1', 'S2', 1, 2.00,
                'COMPLETED', 'OTHER', timestamp '2026-11-24 12:00:00');
            """
        )

    _dbt(db.parent, "run", ("fact_returns",), wap_phase="pending")
    with duckdb.connect(str(db)) as con:
        publish_gold(con, returns, dialect="duckdb")
        con.execute("alter table finance.fact_returns drop column original_loyalty_id")

    restate = {
        "wap_phase": "pending",
        "pos_restate_from": "2026-11-20",
        "pos_restate_to": "2026-11-20",
    }
    sql = (
        "select return_id, date_key, store_key, original_loyalty_id, refund_amount "
        "from finance_pending.fact_returns order by date_key"
    )
    with duckdb.connect(str(db)) as con:
        clone_live_to_pending(con, returns, dialect="duckdb")
    _dbt(db.parent, "run", ("fact_returns",), **restate)
    assert _rows(db, sql) == [
        ("R1", 20261122, 2, "L1001", Decimal("10.05")),
        ("R2", 20261123, 2, "L1001", Decimal("10.05")),
        ("KEEP", 20261124, 2, "OTHER", Decimal("2.00")),
    ]
    with duckdb.connect(str(db)) as con:
        publish_gold(con, returns, dialect="duckdb")
        clone_live_to_pending(con, returns, dialect="duckdb")
        con.execute("update staging.stg_pos_transactions set loyalty_id = 'L2002' where transaction_id = 'T1'")
        con.execute("update staging.stg_pos_returns set refund_amount = 9.00 where return_id = 'KEEP'")
    _dbt(db.parent, "run", ("fact_returns",), **restate)
    assert _rows(db, sql) == [
        ("R1", 20261122, 2, "L2002", Decimal("10.05")),
        ("R2", 20261123, 2, "L2002", Decimal("10.05")),
        ("KEEP", 20261124, 2, "OTHER", Decimal("2.00")),
    ]
