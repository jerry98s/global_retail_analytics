"""Streamlit dashboard for the Global Retail Analytics platform.

Runs in three modes (see data.py):
  * redshift — Gold/serving tables on Redshift Serverless (cloud / App Runner)
  * duckdb   — the same Gold/serving tables in the local dbt DuckDB file
  * local    — Iceberg Parquet from the local Flink stack

Sales, inventory and session numbers come from MetricFlow-compiled SQL
(semantic_queries.py), not hand-written aggregates.

Run locally:
    $env:DASHBOARD_MODE = "duckdb"; streamlit run dashboard/app.py
Container entrypoint is the same module (see dashboard/Dockerfile).
"""

from __future__ import annotations

import pandas as pd
import streamlit as st

import data

st.set_page_config(page_title="Global Retail Analytics", page_icon="📊", layout="wide")

MODE = data.get_mode()


@st.cache_data(ttl=300, show_spinner=False)
def _cached_query(sql: str) -> pd.DataFrame:
    return data.run_query(sql)


@st.cache_data(ttl=300, show_spinner=False)
def _cached_semantic(name: str) -> pd.DataFrame:
    return data.semantic_query(name)


@st.cache_data(ttl=300, show_spinner=False)
def _cached_local(table: str) -> pd.DataFrame:
    return data.load_local_table(table)


def _safe_query(sql: str) -> tuple[pd.DataFrame, str | None]:
    try:
        return _cached_query(sql), None
    except Exception as exc:  # noqa: BLE001 - shown as an info banner
        return pd.DataFrame(), str(exc)


def _safe_semantic(name: str) -> tuple[pd.DataFrame, str | None]:
    try:
        return _cached_semantic(name), None
    except Exception as exc:  # noqa: BLE001 - shown as an info banner
        return pd.DataFrame(), str(exc)


def _missing(table: str, err: str) -> None:
    st.info(
        f"`{table}` is not queryable yet. Run dbt to build it.\n\n"
        f"Details: {err}"
    )


def render_header() -> None:
    st.title("📊 Global Retail Analytics")
    badge = {
        data.MODE_REDSHIFT: "🟢 Redshift",
        data.MODE_DUCKDB: "🟢 Local DuckDB",
    }.get(MODE, "🟡 Local Iceberg")
    st.caption(f"Data source: **{badge}**  ·  Kimball Gold over POS, inventory, clickstream")

    if MODE in data.GOLD_MODES:
        err = data.warehouse_healthcheck()
        if err:
            st.error(f"Cannot reach the Gold warehouse ({MODE}).\n\n{err}")
            st.stop()


def render_gold() -> None:
    tab_sales, tab_inventory, tab_customer = st.tabs(["Sales", "Inventory", "Customer 360"])

    with tab_sales:
        st.subheader("Sales")
        by_day, err = _safe_semantic("sales_by_day")
        if err:
            _missing("summary.sales_daily_store", err)
        elif by_day.empty:
            st.warning("No sales rows yet.")
        else:
            c1, c2, c3, c4 = st.columns(4)
            c1.metric("Net revenue before returns", f"${by_day['net_revenue'].sum():,.0f}")
            c2.metric("Net sales after returns", f"${by_day['net_sales_after_returns'].sum():,.0f}")
            c3.metric("Units sold", f"{int(by_day['units_sold'].sum()):,}")
            c4.metric("Transactions", f"{int(by_day['transaction_count'].sum()):,}")
            st.line_chart(by_day.set_index("metric_time__day")["net_sales_after_returns"])

        by_store, err = _safe_semantic("sales_by_store")
        if not err and not by_store.empty:
            st.subheader("Top stores by net sales after returns")
            st.bar_chart(by_store.set_index("store__store_name")["net_sales_after_returns"])

    with tab_inventory:
        st.subheader("Live stock")
        st.caption(
            "Published balance from the last warehouse run plus Flink hours after "
            "it. Provisional hours are replaced by Spark-canonical ones on the next "
            "daily rebuild."
        )
        live, err = _safe_query(data.INVENTORY_LIVE)
        if err:
            _missing("serving.inventory_current_position", err)
        elif live.empty or pd.isna(live["current_on_hand_qty"].iloc[0]):
            st.warning("No live inventory rows yet.")
        else:
            row = live.iloc[0]
            c1, c2, c3 = st.columns(3)
            c1.metric(
                "Current on hand",
                f"{int(row['current_on_hand_qty']):,}",
                delta=f"{int(row['provisional_qty_delta']):+,} provisional",
            )
            c2.metric("Published on hand", f"{int(row['published_on_hand_qty']):,}")
            c3.metric("Latest observation hour", data.format_hour_key(row["last_observation_hour_key"]))
            st.caption(
                f"Canonical cutoff (exclusive) {data.format_hour_key(row['canonical_cutoff_hour_exclusive'])} · "
                f"Coverage {row['canonical_coverage_status']} · "
                f"{int(row['provisional_pairs']):,} product/store positions are provisional."
            )
            if pd.notna(row["canonical_published_at"]):
                st.caption(f"Canonical publication {row['canonical_published_at']}")

        st.subheader("Inventory position")
        st.caption(
            "On-hand is the end-of-day balance of every product/store, carried "
            "forward on days without movement, summed across products and stores."
        )
        current, err = _safe_semantic("inventory_current")
        by_day, _ = _safe_semantic("inventory_by_day")
        if err:
            _missing("summary.inventory_position_daily", err)
        elif current.empty or by_day.empty:
            st.warning("No inventory rows yet.")
        else:
            c1, c2, c3 = st.columns(3)
            c1.metric("Quantity on hand", f"{int(current['ending_on_hand_qty'].iloc[0]):,}")
            c2.metric("Quantity available", f"{int(current['ending_available_qty'].iloc[0]):,}")
            c3.metric("As of", str(pd.Timestamp(by_day["metric_time__day"].iloc[-1]).date()))
            daily = by_day.set_index("metric_time__day")
            st.line_chart(daily["ending_on_hand_qty"])
            st.subheader("Stockout hours per day")
            st.bar_chart(daily["stockout_hour_count"])

        by_store, err = _safe_semantic("inventory_by_store")
        if not err and not by_store.empty:
            st.subheader("On hand by store")
            st.bar_chart(by_store.set_index("store__store_name")["ending_on_hand_qty"])

    with tab_customer:
        _render_customer_360()


def _render_customer_360() -> None:
    st.subheader("Session analytics")
    st.caption("Anonymous sessions stay in the denominator. Stage counts show observations, not a sequential funnel.")
    attribution, err = _safe_query(data.SESSION_ATTRIBUTION)
    if err:
        _missing("summary.consent_identity_daily", err)
    elif attribution.empty:
        st.warning("No session rows yet.")
    else:
        sessions = int(attribution["session_count"].sum())
        converted = int(attribution["converted_sessions"].sum())
        rate = converted / sessions if sessions else 0
        c1, c2, c3 = st.columns(3)
        c1.metric("Sessions", f"{sessions:,}")
        c2.metric("Conversion rate", f"{rate:.1%}")
        c3.metric("Unconverted sessions", f"{sessions - converted:,}")
        stages = pd.DataFrame(
            {
                "sessions": [
                    sessions,
                    int(attribution["product_view_sessions"].sum()),
                    int(attribution["cart_sessions"].sum()),
                    converted,
                ]
            },
            index=["All sessions", "Product view", "Add to cart", "Converted"],
        )
        st.bar_chart(stages)

    funnel, err = _safe_semantic("session_funnel")
    if err:
        _missing("summary.sessions_daily_platform", err)
    elif not funnel.empty:
        st.subheader("Platform performance")
        st.bar_chart(funnel.set_index("platform_day__platform")["conversion_rate"])

    st.subheader("Customer segments")
    st.caption("Resolved profiles. Repeat-purchase segments use relative RFM scoring.")
    segments, err = _safe_query(data.CUSTOMER_SEGMENTS)
    if err:
        _missing("summary.customer_segments", err)
    elif segments.empty:
        st.warning("No customer segments yet.")
    else:
        repeat = segments[segments["rfm_segment"].isin(["champions", "loyal", "at_risk"])]
        c1, c2, c3 = st.columns(3)
        c1.metric("Resolved profiles", f"{int(segments['customer_count'].sum()):,}")
        c2.metric("Repeat purchasers", f"{int(repeat['customer_count'].sum()):,}")
        c3.metric("Customer sales before refunds", f"${segments['lifetime_value'].sum():,.0f}")
        st.bar_chart(segments.set_index("rfm_segment")["customer_count"])

    st.subheader("Consent and identity")
    if not err and not segments.empty:
        eligible = int(segments["marketing_eligible_count"].sum())
        excluded = int(segments["excluded_count"].sum())
        c1, c2 = st.columns(2)
        c1.metric("Marketing grant at publication", f"{eligible:,}")
        c2.metric("Excluded", f"{excluded:,}")
    if not attribution.empty:
        ambiguous = attribution.loc[attribution["attribution_status"] == "ambiguous", "session_count"]
        st.metric("Ambiguous sessions", f"{int(ambiguous.sum()) if not ambiguous.empty else 0:,}")
    devices, device_err = _safe_query(data.SHARED_DEVICES)
    if device_err:
        _missing("intermediate.int_identity_shared_devices", device_err)
    elif not devices.empty:
        st.metric("Shared devices", f"{int(devices['shared_device_count'].iloc[0]):,}")

    st.subheader("Pipeline reliability")
    _render_reliability()


def _render_reliability() -> None:
    try:
        signals = data.load_pipeline_signals()
        freshness = data.load_freshness()
    except Exception as exc:  # noqa: BLE001 - the metadata store is optional for the page
        st.info(f"Pipeline signals are not recorded yet.\n\n{exc}")
        return
    if signals.empty and freshness.empty:
        st.info("No pipeline signals recorded yet. They are written at the end of a local run.")
        return
    if not signals.empty:
        values = dict(zip(signals["signal_name"], signals["signal_value"], strict=True))
        c1, c2, c3 = st.columns(3)
        c1.metric("Identity changes", f"{int(sum(v for k, v in values.items() if k.startswith('identity_changes_'))):,}")
        rate = values.get("quarantine_rate")
        c2.metric("Quarantine rate", "—" if rate is None else f"{rate:.2%}")
        replay = values.get("replay_match")
        c3.metric("Latest replay", "—" if replay is None else ("match" if replay == 1 else "mismatch"))
        st.dataframe(signals, use_container_width=True, hide_index=True)
    if not freshness.empty:
        st.dataframe(freshness, use_container_width=True, hide_index=True)


def render_local() -> None:
    st.info(
        "Local mode reads Parquet from the Flink Iceberg warehouse "
        f"(`{data._local_dir()}`). Only clickstream Bronze and inventory Silver "
        "exist here; set DASHBOARD_MODE=duckdb for the local Gold marts."
    )
    tab_click, tab_inventory = st.tabs(["Clickstream (Bronze)", "Inventory (Silver)"])

    with tab_click:
        df = _cached_local("clickstream")
        if df.empty:
            st.warning("No clickstream Parquet yet. Run the Flink job + producer.")
        else:
            st.metric("Clickstream events", f"{len(df):,}")
            if "event_type" in df:
                st.bar_chart(df.groupby("event_type").size().sort_values(ascending=False))
            if "platform" in df:
                st.subheader("By platform")
                st.bar_chart(df.groupby("platform").size())
            st.dataframe(df.head(50), use_container_width=True)

    with tab_inventory:
        try:
            df = _cached_local("inventory")
        except Exception as exc:  # noqa: BLE001 - shown as an info banner
            st.warning(f"Committed inventory snapshot unavailable. {exc}")
            return
        if df.empty:
            st.info("The inventory table has no committed movement observations.")
        else:
            st.caption(data.INVENTORY_SNAPSHOT_HELP)
            display = data.enrich_inventory_snapshots(df)
            c1, c2, c3 = st.columns(3)
            c1.metric("Net observed movement", f"{int(df['qty_delta_hour'].sum()):,}")
            c2.metric("Positive movement units", f"{int(df['qty_received_hour'].sum()):,}")
            c3.metric("Latest observation hour", display["snapshot_at"].max())
            st.subheader("Net observed movement by hour")
            st.bar_chart(display.groupby("snapshot_at")["qty_delta_hour"].sum())
            st.dataframe(display.head(50), use_container_width=True, hide_index=True)


def main() -> None:
    render_header()
    if MODE in data.GOLD_MODES:
        render_gold()
    else:
        render_local()


if __name__ == "__main__":
    main()
