"""Reconcile a reversible identity release through real dbt and DuckDB WAP."""

from __future__ import annotations

import hashlib
import json
from dataclasses import astuple
from datetime import datetime
from shutil import copyfile
from uuid import NAMESPACE_URL, uuid5

import duckdb

from orchestration.airflow.plugins.wap_publish import clone_live_to_pending, publish_gold
from spark.identity_resolution.customer_keys import plan_registry
from spark.identity_resolution.event_contract import parse_event
from spark.identity_resolution.graph_logic import assign_resolution, device_session_associations
from spark.identity_resolution.identity_link_events import active_identity_edges, parse_identity_link_manifest
from verify_customer_finance_publication import _candidate, _dbt, _publish, _rows
from verify_customer_finance_publication import finance_db as finance_db
from verify_customer_finance_publication import pytestmark as pytestmark

_MODELS = (
    "stg_clickstream_events", "int_identity_resolution", "int_identity_changes",
    "int_consent_events", "int_customer_consent", "int_session_reconstruction",
    "int_order_reconciliation", "int_customer_financial_activity", "int_rfm_scoring",
    "dim_customer", "fact_customer_session", "identity_graph", "customer_segments",
    "customer_360_publication",
)
_MARTS = [
    ("marketing", "dim_customer"), ("marketing", "fact_customer_session"),
    ("marketing", "identity_graph"), ("summary", "customer_segments"), ("control", "customer_360_publication"),
]
_NODES = {"customer:C1001", "customer:C2002", "customer:C2003", "loyalty:L1001", "loyalty:L2002"}
_KEYS = plan_registry(["loyalty:L1001", "loyalty:L2002"])
_A, _B = _KEYS["loyalty:L1001"], _KEYS["loyalty:L2002"]


def _event(identifier, minute, event_type, account, properties, *, client="web-a", instance="si-a1"):
    time = f"2026-11-23T10:{minute:02d}:00Z"
    raw = json.dumps({
        "event_id": str(uuid5(NAMESPACE_URL, "customer-360-fixture:" + identifier)),
        "event_time": time, "event_type": event_type,
        "session_id": "producer-" + instance, "session_instance_id": instance,
        "client_id": client, "customer_id": account, "platform": "web",
        "app_version": "1.0.0", "schema_version": "1.3.0", "properties": properties,
    }).encode()
    canonical = parse_event(raw, "clickstream")
    assert canonical.pop("error_reason") is None
    return canonical


def _events(revoke=False):
    base = [
        _event("A1", 0, "product_view", None, {"product_id": "PROD-0001"}),
        _event("A2", 1, "login", "C1001", {
            "loyalty_id": "L1001", "loyalty_link_verified": True,
            "marketing_consent": True, "analytics_consent": True, "consent_source": "account_settings",
        }),
        _event("A3", 3, "checkout", "C1001", {"order_id": "ORDER-ABCDEF123456", "cart_value": 95.00}),
        _event("A4", 4, "logout", "C1001", {}),
        _event("B1", 0, "page_view", "C2002", {}, client="web-b", instance="si-b1"),
    ]
    if revoke:
        base.append(_event("A5", 5, "page_view", "C1001",
                           {"marketing_consent": False, "consent_source": "account_settings"},
                           instance="si-a2"))
    return base


def _links(version):
    def evidence(identifier, account, card, action, day, revision=1):
        return {
            "event_id": identifier, "effective_at": f"2026-11-{day}T08:00:00Z", "operation": action,
            "relationship": {"customer_id": account, "loyalty_id": card, "revision": revision},
        }

    events = [
        evidence("E101", "C1001", "L1001", "verify", 20),
        evidence("E102", "C2002", "L2002", "verify", 20),
        evidence("E103", "C2003", "L2002", "verify", 20),
    ]
    if version >= 2:
        events.append(evidence("E104", "C2002", "L1001", "verify", 21))
    if version >= 3:
        events.append(evidence("E105", "C2002", "L1001", "revoke", 22, 2))
    raw = json.dumps({
        "schema_version": "1.0.0", "source": "local-loyalty-authority",
        "manifest_version": version, "events": events,
    }).encode()
    manifest = parse_identity_link_manifest(raw, expected_sha256=hashlib.sha256(raw).hexdigest())
    return active_identity_edges(manifest, as_of=datetime.fromisoformat("2026-11-23T11:00:00+00:00"))


def _load_silver(db, version, revoke=False):
    events = _events(revoke)
    graph = assign_resolution(_NODES, _links(version), registry=_KEYS)
    associations = device_session_associations(events)
    attempt = f"lifecycle-S{version}" + ("-consent-revoke" if revoke else "")
    with duckdb.connect(str(db)) as con:
        con.execute("""
            create schema if not exists silver;
            create schema if not exists marketing;
            create schema if not exists summary;
            create or replace table silver.clickstream_events (
                event_id varchar, event_time timestamp, event_type varchar, session_id varchar,
                session_instance_id varchar, client_id varchar, customer_id varchar, platform varchar,
                app_version varchar, schema_version varchar, properties varchar, event_date date, export_run_id varchar
            );
            create or replace table silver.identity_resolution (
                identifier_type varchar, identifier_value varchar, customer_key bigint, confidence_score decimal(5,4),
                resolution_method varchar, component_rep_node varchar, component_rep_type varchar, export_run_id varchar
            );
            create or replace table silver.device_session_associations (
                client_id varchar, session_instance_id varchar, customer_id varchar, valid_from timestamp,
                valid_to timestamp, end_reason varchar, evidence varchar, event_count bigint, is_ambiguous boolean,
                export_run_id varchar
            );
            create table if not exists finance.dim_date as
              select 20261123 as date_key, date '2026-11-23' as full_date;
        """)
        con.execute("create or replace table silver.customer_identity_release as select ? as execution_id", [attempt])
        for name in ("int_identity_resolution", "int_customer_consent"):
            table = con.execute(
                "select table_type from information_schema.tables where table_schema='intermediate' and table_name=?",
                [name],
            ).fetchone()
            if table == ("BASE TABLE",):
                con.execute(f"drop table intermediate.{name}")
        for event in events:
            con.execute(
                """insert into silver.clickstream_events by name
                   select unnest(?)""",
                [{**event, "export_run_id": attempt}],
            )
        con.executemany("insert into silver.identity_resolution values (?, ?, ?, ?, ?, ?, ?, ?)",
                        [(*astuple(row), attempt) for row in graph])
        con.executemany("insert into silver.device_session_associations values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        [(*astuple(row), attempt) for row in associations])
    return attempt


def _profile_candidate(db):
    with duckdb.connect(str(db)) as con:
        clone_live_to_pending(con, _MARTS, dialect="duckdb")
    _dbt(db.parent, "run", _MODELS, wap_phase="pending")
    return dict((key, (sales, refunds, adjusted, purchases, consent)) for key, sales, refunds, adjusted, purchases,
                consent in _rows(db, """
        select customer_key, sales_before_refunds, recognized_refund_amount, refund_adjusted_spend,
               purchase_frequency, marketing_consent from marketing_pending.dim_customer
    """))


def _publish_marketing(db, expected_spark):
    with duckdb.connect(str(db)) as con:
        receipt = publish_gold(con, _MARTS, dialect="duckdb", scope="marketing",
                               expected_spark_execution_id=expected_spark)
    _dbt(db.parent, "run", ("customer_360_view", "customer_360_serving"))
    return receipt


def test_link_merge_split_and_marketing_revoke_keep_finance_reconciled(request):
    db = request.getfixturevalue("finance_db")
    with duckdb.connect(str(db)) as con:
        con.execute("""
            update finance_pending.fact_sales set loyalty_id = 'L1001' where transaction_id in ('T2', 'T3');
            update finance_pending.fact_sales set loyalty_id = 'L2002' where transaction_id = 'T4';
            delete from finance_pending.fact_sales where transaction_id = 'ANON';
            delete from finance_pending.fact_returns where return_id = 'RA';
        """)
    _candidate(db, "lifecycle-original")
    _publish(db)
    finance_id = _rows(db, "select finance_release_id from control.pos_financial_publication")
    first_spark = _load_silver(db, 1)
    first = {_A: (171, 46, 125, 4, True), _B: (22, 0, 22, 1, False)}
    assert _profile_candidate(db) == first
    _dbt(db.parent, "test", ("identity_component_keys_are_bijective",), wap_phase="pending")
    assert _rows(db, """
        select session_duration_seconds, event_count, product_view_count, converted, customer_key, conversion_value
        from intermediate.int_session_reconstruction where session_instance_id = 'si-a1'
    """) == [(240, 4, 1, True, _A, 95)]
    assert _rows(db, "select order_id, reconciliation_status from intermediate.int_order_reconciliation") == [
        ("ORDER-ABCDEF123456", "unconfirmed"),
    ]
    first_receipt = _publish_marketing(db, first_spark)
    assert first_receipt["consumed_finance_release_id"] == finance_id[0][0]
    assert _rows(db, "select customer_key from serving.customer_360_serving") == [(_A,)]
    archive = db.parent / "isolated-history" / db.name
    archive.parent.mkdir()
    copyfile(db, archive)
    config = (db.parent / "profiles.yml").read_text(encoding="utf-8").replace(db.as_posix(), archive.as_posix())
    (archive.parent / "profiles.yml").write_text(config, encoding="utf-8")

    merged_spark = _load_silver(db, 2)
    with duckdb.connect(str(db)) as con:
        con.execute("update silver.device_session_associations set export_run_id = ?", [first_spark])
    mixed = _dbt(db.parent, "run", ("customer_360_publication",), wap_phase="pending", exit_code=1)
    assert "mixed or missing Spark execution IDs" in mixed
    _load_silver(db, 2)
    assert _profile_candidate(db) == {_A: (193, 46, 147, 5, False)}
    assert _rows(db, "select distinct customer_key from marketing_pending.fact_customer_session") == [(_A,)]
    assert _rows(db, "select finance_release_id from control.pos_financial_publication") == finance_id
    _publish_marketing(db, merged_spark)
    assert _rows(db, "select customer_key from serving.customer_360_serving") == []

    split_spark = _load_silver(db, 3)
    assert _profile_candidate(db) == first
    assert set(_rows(db, "select distinct customer_key from marketing_pending.fact_customer_session")) == {(_A,), (_B,)}
    assert _rows(db, "select finance_release_id from control.pos_financial_publication") == finance_id
    _publish_marketing(db, split_spark)

    with duckdb.connect(str(db)) as con:
        clone_live_to_pending(con, [("finance", "fact_sales"), ("finance", "fact_returns")], dialect="duckdb")
        con.execute("""
            update finance_pending.fact_sales set is_voided = true where transaction_id = 'T1';
            update finance_pending.fact_returns set eligibility_status = 'VOIDED_SALE', is_refund_recognized = false
            where original_transaction_id = 'T1';
        """)
    _candidate(db, "lifecycle-void")
    _publish(db)
    assert _rows(db, "select finance_release_id from control.pos_financial_publication") != finance_id
    revoked_spark = _load_silver(db, 3, revoke=True)
    assert _profile_candidate(db) == {_A: (125, 0, 125, 3, False), _B: (22, 0, 22, 1, False)}
    assert _rows(db, "select customer_key from serving.customer_360_serving") == [(_A,)]
    latest = _publish_marketing(db, revoked_spark)
    assert latest["consumed_finance_release_id"] != first_receipt["consumed_finance_release_id"]
    assert _rows(db, "select customer_key from serving.customer_360_serving") == []

    assert _rows(archive, "select finance_release_id from control.pos_financial_publication") == finance_id
    assert _profile_candidate(archive) == first
    assert _rows(db, "select spark_execution_id from control.customer_360_publication") == [(revoked_spark,)]
    assert _rows(db, "select customer_key from serving.customer_360_serving") == []
