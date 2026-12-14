"""Exercise the actual Customer 360 view SQL against scratch DuckDB relations."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import duckdb
import pytest
from jinja2 import Environment, StrictUndefined

_MODELS = Path(__file__).resolve().parents[2] / "transformation" / "dbt_project" / "models"


@pytest.mark.unit
def test_published_customer_360_lease_gates_both_views_at_read_time() -> None:
    # dbt live/pending relation resolution is tested separately by dbt compile.
    # The views below can only resolve their Gold inputs through wap_live_ref.
    env = Environment(undefined=StrictUndefined)

    def render(model: str) -> str:
        return env.from_string((_MODELS / f"marts/{model}.sql").read_text(encoding="utf-8")).render(
            config=lambda **_: "",
            target=SimpleNamespace(type="duckdb"),
            wap_live_ref=lambda name: f"marketing.{name}",
            ref=lambda name: {"customer_360_view": "marketing.customer_360_view"}[name],
        )

    with duckdb.connect() as con:
        con.execute("""
            set timezone = 'Asia/Kuala_Lumpur';
            begin transaction;
            create schema marketing;
            create schema serving;

            create table marketing.dim_customer as
            select customer_key, marketing_consent,
                   timezone('UTC', current_timestamp) + checked_offset as marketing_eligibility_checked_at,
                   timezone('UTC', current_timestamp) + expiry_offset as marketing_eligibility_expires_at,
                   'loyalty' as loyalty_id, 'standard' as loyalty_tier, 'loyal' as rfm_segment,
                   0.1 as churn_risk_score, 45 as total_lifetime_value,
                   50 as sales_before_refunds, 5 as recognized_refund_amount,
                   45 as refund_adjusted_spend, 1 as purchase_frequency,
                   date '2026-11-07' as last_purchase_date, 'release' as finance_release_id,
                   20261107 as finance_coverage_through_date_key,
                   timestamp '2026-11-08 01:00:00' as finance_published_at
            from (values
                (1, true,  interval '-1 minute', interval '1 hour'),
                (2, true,  interval  '0 second', interval '1 hour'),
                (3, true,  interval '-1 minute', interval '-1 second'),
                (4, true,  interval '-1 minute', interval '0 second'),
                (5, true,  interval '1 second', interval '1 hour'),
                (6, true,  null,                 interval '1 hour'),
                (7, true,  interval '-1 minute', null),
                (8, false, interval '-1 minute', interval '1 hour'),
                (9, null,  interval '-1 minute', interval '1 hour'),
                (10, true, interval  '0 second', interval '1 microsecond')
            ) cases(customer_key, marketing_consent, checked_offset, expiry_offset);

            create table marketing.fact_customer_session as
            select customer_key, session_id, converted, 20261107 as session_date_key,
                   30 as session_duration_seconds, 2 as page_view_count,
                   1 as product_view_count, 0 as add_to_cart_count,
                   cast(null as varchar) as order_id, 'web' as platform
            from (values (1, 's1', true), (1, 's2', false), (3, 'expired', true))
                 sessions(customer_key, session_id, converted);
        """)
        con.execute(f"create view marketing.customer_360_view as {render('marketing/customer_360_view')}")
        con.execute(f"create view serving.customer_360_serving as {render('serving/customer_360_serving')}")

        by_session = "select customer_key, session_id from marketing.customer_360_view order by 1, 2"
        by_customer = """
            select customer_key, session_count, converted_session_count
            from serving.customer_360_serving order by 1
        """
        assert con.execute(by_session).fetchall() == [(1, "s1"), (1, "s2"), (2, None), (10, None)]
        assert con.execute(by_customer).fetchall() == [(1, 2, 1), (2, 0, 0), (10, 0, 0)]
        for relation in ("marketing.customer_360_view", "serving.customer_360_serving"):
            columns = {col[0] for col in con.execute(f"describe {relation}").fetchall()}
            assert not any(name.startswith("marketing_eligibility_") for name in columns)

        # A new query advances the clock. No source rows or view definitions change.
        con.execute("commit")
        assert con.execute(by_session).fetchall() == [(1, "s1"), (1, "s2"), (2, None)]
        assert con.execute(by_customer).fetchall() == [(1, 2, 1), (2, 0, 0)]
