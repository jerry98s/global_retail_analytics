"""Exercise the actual session dbt models against an isolated pending clone."""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from pathlib import Path

import duckdb
import pytest

from orchestration.airflow.plugins.wap_publish import clone_live_to_pending

_DBT = shutil.which("dbt", path=str(Path(sys.executable).parent)) or shutil.which("dbt")
_DBT_DIR = Path(__file__).resolve().parents[2] / "transformation" / "dbt_project"
_FACT = "fact_customer_session"
_TABLES = [("marketing", _FACT)]
_MODELS = (f"+{_FACT}", "int_order_reconciliation")

pytestmark = [
    pytest.mark.integration_duckdb,
    pytest.mark.skipif(_DBT is None, reason="dbt not installed (uv sync --group dev)"),
]


def _dbt(tmp: Path, command: str, *selectors: str) -> None:
    cmd = [
        _DBT, command, "--profiles-dir", str(tmp), "--target", "local",
        "--vars", '{"wap_phase": "pending"}', "--select", *selectors,
        "--indirect-selection", "cautious",
    ]
    env = {
        **os.environ,
        "DBT_TARGET_PATH": str(tmp / "target"),
        "DBT_LOG_PATH": str(tmp / "logs"),
        "GOLD_SCHEMA": "finance",
        "SILVER_SCHEMA": "silver",
    }
    result = subprocess.run(cmd, cwd=_DBT_DIR, env=env, encoding="utf-8", errors="replace",
                            capture_output=True, check=False)
    assert result.returncode == 0, f"{' '.join(cmd)}\n{result.stdout}\n{result.stderr}"
    for line in result.stdout.splitlines():
        if "Done. PASS=" in line:
            print(line)


@pytest.fixture
def session_db(tmp_path: Path) -> Path:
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
        con.execute("""
            create schema silver;
            create schema finance;
            create schema marketing;
            create table silver.clickstream_events (
                event_id varchar, event_type varchar, event_time timestamp,
                session_id varchar, session_instance_id varchar, client_id varchar,
                customer_id varchar, platform varchar, app_version varchar,
                properties varchar, schema_version varchar, event_date date
            );
            insert into silver.clickstream_events
                (event_id, event_type, event_time, session_id, session_instance_id,
                 client_id, platform, properties) values
                ('base', 'page_view', '2026-11-07 00:01:00', 'p-a', 'shared', 'a', 'web', '{}'),
                ('buy', 'checkout', '2026-11-07 00:02:00', 'p-a', 'shared', 'a', 'web',
                    '{"order_id":"ORDER-A","cart_value":10}'),
                ('retry', 'checkout', '2026-11-07 00:03:00', 'p-b', 'shared', 'b', 'ios',
                    '{"order_id":"ORDER-A","cart_value":99}'),
                ('gone', 'page_view', '2026-11-07 10:00:00', 'p-c', 'gone', 'c', 'web', '{}'),
                ('producer', 'search', '2026-11-07 10:00:00', 'old|id', 'one', 'd', 'web', '{}'),
                ('platform', 'search', '2026-11-07 10:00:00', 'p-e', 'one', 'e', null, '{}'),
                ('legacy', 'page_view', '2026-11-07 10:00:00', 'old', null, 'f', 'web', '{}');
            create table silver.device_session_associations (
                client_id varchar, session_instance_id varchar, customer_id varchar
            );
            insert into silver.device_session_associations values ('a', 'shared', 'C1'), ('b', 'shared', 'C2');
            create table silver.identity_resolution (
                identifier_type varchar, identifier_value varchar, customer_key bigint,
                confidence_score decimal(5,4), resolution_method varchar,
                component_rep_node varchar, component_rep_type varchar
            );
            insert into silver.identity_resolution
                (identifier_type, identifier_value, customer_key) values
                ('customer_id', 'C1', 100), ('customer_id', 'C2', 200);
            create table finance.dim_date (date_key integer, full_date date);
            insert into finance.dim_date values (20261106, '2026-11-06'), (20261107, '2026-11-07');
        """)
    return db


def _pending(db: Path) -> dict[str, tuple]:
    with duckdb.connect(str(db), read_only=True) as con:
        return {
            client: (session_id, date_key, duration, customer, producer, platform, order, fingerprint)
            for client, session_id, date_key, duration, customer, producer, platform, order, fingerprint
            in con.execute(f"""
                select client_id, session_id, session_date_key, session_duration_seconds, customer_key,
                       producer_session_id, platform, order_id, session_fingerprint
                from marketing_pending.{_FACT}
            """).fetchall()
        }


def test_session_restatement_on_existing_pending_clone(tmp_path: Path, session_db: Path) -> None:
    _dbt(tmp_path, "run", *_MODELS)
    _dbt(tmp_path, "test", _FACT, "int_session_reconstruction", "int_order_reconciliation")
    initial = _pending(session_db)
    assert set(initial) == {"a", "b", "c", "d", "e", "f"}
    assert initial["a"][:7] == ("instance:V1:a;V6:shared;", 20261107, 60, 100, "p-a", "web", "ORDER-A")
    assert initial["b"][0] == "instance:V1:b;V6:shared;"
    assert initial["f"][0] == "legacy:f:old"

    with duckdb.connect(str(session_db)) as con:
        # A pre-fingerprint published fact only had room for one row at bare
        # instance 'shared'. Migration runs incrementally against that schema.
        con.execute(f"""
            create table marketing.{_FACT} as
            select * exclude (session_fingerprint) from marketing_pending.{_FACT}
            where client_id in ('a', 'f');
            update marketing.{_FACT} set session_id = 'shared' where client_id = 'a';
        """)
        clone_live_to_pending(con, _TABLES, dialect="duckdb")
    _dbt(tmp_path, "run", *_MODELS)
    assert _pending(session_db) == initial

    with duckdb.connect(str(session_db)) as con:
        assert con.execute(f"select session_id from marketing.{_FACT} order by 1").fetchall() == [
            ("legacy:f:old",), ("shared",),
        ]
        con.execute(f"""
            create or replace table marketing.{_FACT} as select * from marketing_pending.{_FACT};
            delete from silver.clickstream_events where event_id = 'gone';
            update silver.clickstream_events set session_id = 'new|id' where event_id = 'producer';
            update silver.clickstream_events set platform = '' where event_id = 'platform';
            update silver.identity_resolution set customer_key = 201 where identifier_value = 'C2';
            insert into silver.clickstream_events
                (event_id, event_type, event_time, session_id, session_instance_id,
                 client_id, platform, properties) values
                ('late', 'checkout', '2026-11-06 23:59:00', 'p-a', 'shared', 'a', 'web',
                    '{{"order_id":"ORDER-LATE","cart_value":5}}');
        """)
        clone_live_to_pending(con, _TABLES, dialect="duckdb")

    _dbt(tmp_path, "run", *_MODELS)
    corrected = _pending(session_db)
    assert set(corrected) == set(initial) - {"c"}
    assert corrected["a"][1:3] == (20261106, 180)
    assert corrected["a"][6] == "ORDER-LATE"
    assert corrected["b"][3] == 201
    assert corrected["d"][4] == "new|id"
    assert corrected["e"][5] == ""
    for client in ("a", "b", "d", "e"):
        assert corrected[client][-1] != initial[client][-1]
    assert corrected["f"] == initial["f"]
    with duckdb.connect(str(session_db), read_only=True) as con:
        assert con.execute("""
            select order_id, customer_key, cart_value, reconciliation_status
            from intermediate.int_order_reconciliation order by order_id
        """).fetchall() == [("ORDER-A", 100, 10, "unconfirmed"), ("ORDER-LATE", 100, 5, "unconfirmed")]
        assert con.execute(f"select count(*) from marketing.{_FACT}").fetchone() == (6,)

    _dbt(tmp_path, "run", *_MODELS)
    assert _pending(session_db) == corrected

    with duckdb.connect(str(session_db)) as con:
        con.execute("delete from silver.clickstream_events")
    _dbt(tmp_path, "run", *_MODELS)
    assert _pending(session_db) == {}
