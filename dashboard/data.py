"""Data-access layer for the retail analytics dashboard.

Two modes, selected by the ``DASHBOARD_MODE`` environment variable:

* ``redshift`` (default) — query the Gold/serving tables on Amazon Redshift
  Serverless via ``redshift_connector`` (same ``RS_*`` env vars as dbt and the
  Airflow cost sensor).
* ``local`` — read the Parquet files written by the local Flink jobs into the
  Iceberg warehouse directory (``LOCAL_ICEBERG_DIR``, default ``/tmp/iceberg``).

Sales, inventory and session metrics come from the dbt semantic layer: the SQL
in ``semantic_queries.py`` is compiled by MetricFlow (ADR-013), so the
dashboard never re-defines a metric.

This module deliberately avoids importing Streamlit so it can be unit-tested
and reused outside the UI.
"""

from __future__ import annotations

import glob
import os
from pathlib import Path
from typing import Optional

import pandas as pd

from semantic_queries import QUERIES as SEMANTIC_QUERIES

MODE_REDSHIFT = "redshift"
MODE_LOCAL = "local"

# Local Iceberg paths relative to LOCAL_ICEBERG_DIR — see docs/data-model/naming-conventions.md
_LOCAL_TABLES = {
    "clickstream": "bronze/clickstream_events/data",
    "inventory": "silver/inventory_hourly/data",
}


def get_mode() -> str:
    """Return the active dashboard mode (``redshift`` or ``local``)."""
    mode = os.environ.get("DASHBOARD_MODE", MODE_REDSHIFT).strip().lower()
    return mode if mode in (MODE_REDSHIFT, MODE_LOCAL) else MODE_REDSHIFT


# --------------------------------------------------------------------------- #
# Local mode (Iceberg Parquet)
# --------------------------------------------------------------------------- #
def _local_dir() -> str:
    return os.environ.get("LOCAL_ICEBERG_DIR", "/tmp/iceberg")


def load_local_table(name: str) -> pd.DataFrame:
    """Read a local Iceberg table's Parquet data files into a DataFrame.

    Returns an empty DataFrame when no Parquet files exist yet (e.g. the Flink
    job has not produced a committed snapshot).
    """
    if name not in _LOCAL_TABLES:
        raise ValueError(f"Unknown local table '{name}'. Choices: {sorted(_LOCAL_TABLES)}")
    pattern = os.path.join(_local_dir(), _LOCAL_TABLES[name], "*.parquet")
    files = sorted(glob.glob(pattern))
    if not files:
        return pd.DataFrame()
    return pd.concat((pd.read_parquet(f) for f in files), ignore_index=True)


# --------------------------------------------------------------------------- #
# Redshift mode
# --------------------------------------------------------------------------- #
def _redshift_connect():
    """Open a Redshift Serverless connection from RS_* environment variables."""
    import redshift_connector  # imported lazily so local mode needs no driver

    missing = [v for v in ("RS_HOST", "RS_USER", "RS_PASSWORD") if not os.environ.get(v)]
    if missing:
        raise RuntimeError(
            "Missing Redshift environment variables: " + ", ".join(missing)
        )
    return redshift_connector.connect(
        host=os.environ["RS_HOST"],
        port=int(os.environ.get("RS_PORT", "5439")),
        database=os.environ.get("RS_DATABASE", "prod"),
        user=os.environ["RS_USER"],
        password=os.environ["RS_PASSWORD"],
    )


def run_query(sql: str) -> pd.DataFrame:
    """Execute a read-only SQL query against Redshift and return a DataFrame."""
    conn = _redshift_connect()
    try:
        cursor = conn.cursor()
        cursor.execute(sql)
        return cursor.fetch_dataframe()
    finally:
        conn.close()


def semantic_query(name: str) -> pd.DataFrame:
    """Run a MetricFlow-compiled dashboard query (see semantic_queries.py)."""
    return run_query(SEMANTIC_QUERIES[MODE_REDSHIFT][name])


def _metadata_duckdb() -> Path | None:
    override = os.environ.get("METADATA_DUCKDB_PATH")
    if override:
        path = Path(override)
        return path if path.is_file() else None
    return None


def _metadata_frame(sql: str) -> pd.DataFrame:
    """Latest metadata rows. DuckDB when METADATA_DUCKDB_PATH is set, else the metadata database."""
    path = _metadata_duckdb()
    if path is not None:
        import duckdb

        con = duckdb.connect(str(path), read_only=True)
        try:
            return con.execute(sql).df()
        finally:
            con.close()
    import redshift_connector

    missing = [v for v in ("RS_HOST", "RS_USER", "RS_PASSWORD") if not os.environ.get(v)]
    if missing:
        raise RuntimeError(
            "Missing Redshift environment variables: " + ", ".join(missing)
        )
    conn = redshift_connector.connect(
        host=os.environ["RS_HOST"],
        port=int(os.environ.get("RS_PORT", "5439")),
        database=os.environ.get("RS_METADATA_DATABASE", "metadata"),
        user=os.environ["RS_USER"],
        password=os.environ["RS_PASSWORD"],
    )
    try:
        cursor = conn.cursor()
        cursor.execute(sql)
        frame = cursor.fetch_dataframe()
        return frame if frame is not None else pd.DataFrame()
    finally:
        conn.close()


def load_pipeline_signals() -> pd.DataFrame:
    """Latest run's identity, quarantine and replay signals. Empty when unrecorded."""
    return _metadata_frame(_SIGNAL_SQL)


def load_freshness() -> pd.DataFrame:
    """Latest freshness measurement per table. Empty when unrecorded."""
    return _metadata_frame(_FRESHNESS_SQL)


def redshift_healthcheck() -> Optional[str]:
    """Return None when Redshift is reachable, else a short error string."""
    try:
        run_query("SELECT 1")
        return None
    except Exception as exc:  # noqa: BLE001 - surfaced to the UI as a banner
        return str(exc)


# Row-level Gold/serving queries that are not metrics. Metric queries live in
# semantic_queries.py. The UI wraps calls in try/except so a missing table (dbt
# not yet run) degrades to an informational message rather than a crash.
CUSTOMER_360 = """
    SELECT customer_key,
           loyalty_tier,
           rfm_segment,
           churn_risk_score,
           total_lifetime_value
    FROM serving.customer_360_serving
    LIMIT 500
"""

SESSION_ATTRIBUTION = """
    SELECT attribution_status,
           SUM(session_count) AS session_count,
           SUM(converted_sessions) AS converted_sessions,
           SUM(page_view_sessions) AS page_view_sessions,
           SUM(product_view_sessions) AS product_view_sessions,
           SUM(cart_sessions) AS cart_sessions
    FROM summary.consent_identity_daily
    GROUP BY attribution_status
"""

CUSTOMER_SEGMENTS = """
    SELECT rfm_segment,
           customer_count,
           marketing_eligible_count,
           excluded_count,
           lifetime_value
    FROM summary.customer_segments
    ORDER BY customer_count DESC
"""

SHARED_DEVICES = """
    SELECT COUNT(*) AS shared_device_count
    FROM intermediate.int_identity_shared_devices
"""

_SIGNAL_SQL = """
    SELECT signal_name, signal_value, detail, measured_at
    FROM meta.pipeline_signal
    WHERE execution_id = (
        SELECT execution_id FROM meta.pipeline_signal
        ORDER BY measured_at DESC LIMIT 1
    )
    ORDER BY signal_name
"""

_FRESHNESS_SQL = """
    SELECT schema_name, table_name, row_count, lag_minutes, sla_status, measured_at
    FROM meta.table_freshness
    WHERE execution_id = (
        SELECT execution_id FROM meta.table_freshness
        ORDER BY measured_at DESC LIMIT 1
    )
    ORDER BY schema_name, table_name
"""

# Speed-layer read (ADR-012): published balance plus Flink hours after it.
INVENTORY_LIVE = """
    WITH stock AS (
        SELECT SUM(published_on_hand_qty) AS published_on_hand_qty,
           SUM(provisional_qty_delta) AS provisional_qty_delta,
           SUM(current_on_hand_qty) AS current_on_hand_qty,
           SUM(current_available_qty) AS current_available_qty,
           MAX(as_of_hour_key) AS last_observation_hour_key,
           SUM(CASE WHEN is_provisional THEN 1 ELSE 0 END) AS provisional_pairs
        FROM serving.inventory_current_position
    ),
    publication AS (
        SELECT MAX(closed_hour_exclusive) AS canonical_cutoff_hour_exclusive,
               MAX(published_at) AS canonical_published_at,
               COALESCE(MAX(coverage_status), 'UNAVAILABLE') AS canonical_coverage_status
        FROM control.inventory_publication
    )
    SELECT stock.*, publication.*
    FROM stock CROSS JOIN publication
"""


def format_hour_key(hour_key: int | float | str | None) -> str:
    """Format a YYYYMMDDHH key as 'YYYY-MM-DD HH:00 UTC'; '—' when missing."""
    if hour_key is None or pd.isna(hour_key):
        return "—"
    text = str(int(hour_key))
    return f"{text[:4]}-{text[4:6]}-{text[6:8]} {text[8:10]}:00 UTC"


# --------------------------------------------------------------------------- #
# Inventory snapshot display helpers
# --------------------------------------------------------------------------- #
# snapshot_date_key is a Kimball integer date (YYYYMMDD, e.g. 20250613).
# snapshot_hour is the hour (0–23) when the Flink tumbling window started.
INVENTORY_SNAPSHOT_HELP = (
    "**Snapshot time** — each row is one Flink tumbling-window aggregate. "
    "`snapshot_date_key` is the warehouse date key (`YYYYMMDD`); "
    "`snapshot_hour` is the hour that window started (0 = midnight, 14 = 2 pm). "
    "On the local-testing branch the window is 1 minute (not hourly), but the "
    "hour still reflects when that minute bucket began."
)


def format_date_key(date_key: int | float | str) -> str:
    """Turn a Kimball date_key (YYYYMMDD int) into an ISO date string."""
    try:
        digits = str(int(date_key))
    except (TypeError, ValueError):
        return str(date_key)
    if len(digits) != 8:
        return digits
    return f"{digits[:4]}-{digits[4:6]}-{digits[6:8]}"


def format_snapshot_hour(hour: int | float | str) -> str:
    """Turn snapshot_hour (0–23) into a clock label like ``14:00``."""
    try:
        h = int(hour)
    except (TypeError, ValueError):
        return str(hour)
    if h < 0 or h > 23:
        return str(hour)
    return f"{h:02d}:00"


def enrich_inventory_snapshots(df: pd.DataFrame) -> pd.DataFrame:
    """Add human-readable snapshot columns and drop raw warehouse keys from view.

    Accepts both schemas:
      * Redshift ``finance.fact_inventory_snapshot`` — already has
        ``quantity_on_hand`` (running balance) and ``quantity_available``.
      * Local silver ``silver.inventory_hourly`` — has ``qty_delta_hour`` and
        ``qty_received_hour`` (per-hour deltas, NOT running balances). We
        compute the running balance here so downstream display code can treat
        both modes uniformly.
    """
    if df.empty:
        return df

    out = df.copy()
    if "snapshot_date_key" in out.columns:
        out["snapshot_date"] = out["snapshot_date_key"].map(format_date_key)
    if "snapshot_hour" in out.columns:
        out["snapshot_time"] = out["snapshot_hour"].map(format_snapshot_hour)
    if "snapshot_date" in out.columns and "snapshot_time" in out.columns:
        out["snapshot_at"] = out["snapshot_date"] + " " + out["snapshot_time"]

    # Local-silver path: derive running balance from hourly deltas.
    # Mirrors what dbt computes in fact_inventory_snapshot.sql so the dashboard
    # shows the same numbers in both modes.
    if (
        "quantity_on_hand" not in out.columns
        and "qty_delta_hour" in out.columns
        and "snapshot_date_key" in out.columns
        and "snapshot_hour" in out.columns
    ):
        group_cols = [
            c for c in ("product_id", "store_id") if c in out.columns
        ]
        ordered = out.sort_values(
            group_cols + ["snapshot_date_key", "snapshot_hour"]
        )
        ordered["quantity_on_hand"] = ordered.groupby(group_cols)[
            "qty_delta_hour"
        ].cumsum()
        ordered["quantity_available"] = ordered["quantity_on_hand"].clip(lower=0)
        out = ordered

    preferred = [
        "snapshot_at",
        "snapshot_date",
        "snapshot_time",
        "product_id",
        "store_id",
        "quantity_on_hand",
        "quantity_available",
        "qty_delta_hour",
        "qty_received_hour",
        "is_estimated",
    ]
    cols = [c for c in preferred if c in out.columns]
    cols += [c for c in out.columns if c not in cols and c not in ("snapshot_date_key", "snapshot_hour")]
    return out[cols]


def inventory_snapshot_summary(df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate inventory totals per snapshot window for charts."""
    enriched = enrich_inventory_snapshots(df)
    if enriched.empty or "snapshot_at" not in enriched.columns:
        return pd.DataFrame()
    agg = {
        "quantity_on_hand": "sum",
        "quantity_available": "sum",
    }
    if "product_id" in enriched.columns:
        agg["product_id"] = "count"
    summary = (
        enriched.groupby("snapshot_at", as_index=False)
        .agg(agg)
        .rename(columns={"product_id": "sku_count"})
        .sort_values("snapshot_at")
    )
    return summary
