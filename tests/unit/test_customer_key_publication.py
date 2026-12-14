import duckdb
import pytest

from orchestration.airflow.plugins.wap_publish import publish_gold

pytestmark = pytest.mark.unit


def test_pos_foreign_keys_move_atomically_with_the_published_marketing_graph():
    with duckdb.connect() as con:
        con.execute("""
            CREATE SCHEMA finance;
            CREATE SCHEMA finance_pending;
            CREATE SCHEMA marketing;
            CREATE SCHEMA marketing_pending;
            CREATE TABLE finance.fact_sales(
                loyalty_id VARCHAR, customer_key BIGINT, net_revenue DECIMAL(12,2)
            );
            INSERT INTO finance.fact_sales VALUES ('L1001', 17, 46), ('L2002', 21, 22), ('L-rem', 33, 5);
            CREATE TABLE marketing.identity_graph(
                identifier_type VARCHAR, identifier_value VARCHAR, customer_key BIGINT
            );
            INSERT INTO marketing.identity_graph VALUES ('loyalty_id', 'L1001', 17), ('loyalty_id', 'L2002', 21);
            CREATE TABLE marketing_pending.identity_graph AS
            SELECT identifier_type, identifier_value, 17::bigint AS customer_key FROM marketing.identity_graph;
            INSERT INTO marketing_pending.identity_graph VALUES ('loyalty_id', 'L2002', 92);
        """)
        original_sales = con.sql("select * from finance.fact_sales order by loyalty_id").fetchall()
        original_graph = con.sql("select * from marketing.identity_graph order by identifier_value").fetchall()
        target = [("marketing", "identity_graph")]
        with pytest.raises(RuntimeError, match="invalid loyalty mapping"):
            publish_gold(con, target, dialect="duckdb", scope="marketing")
        assert con.sql("select * from finance.fact_sales order by loyalty_id").fetchall() == original_sales
        assert con.sql("select * from marketing.identity_graph order by identifier_value").fetchall() == original_graph

        con.execute("delete from marketing_pending.identity_graph where customer_key = 92")
        publish_gold(con, target, dialect="duckdb", scope="marketing")
        assert con.sql("select customer_key from finance.fact_sales order by loyalty_id").fetchall() == [
            (None,), (17,), (17,),
        ]
        assert con.sql("select sum(net_revenue) from finance.fact_sales").fetchone() == (73,)

        # A concurrent Finance candidate may still contain the old key. Its
        # publish must use the live Marketing key while preserving Finance data.
        con.execute("""
            CREATE TABLE finance_pending.fact_sales AS SELECT * FROM finance.fact_sales;
            UPDATE finance_pending.fact_sales SET customer_key = 21, net_revenue = 23 WHERE loyalty_id = 'L2002';
        """)
        publish_gold(con, [("finance", "fact_sales")], dialect="duckdb", scope="finance")
        assert con.sql("select customer_key, net_revenue from finance.fact_sales where loyalty_id='L2002'").fetchone() == (
            17, 23,
        )

        con.execute("""
            CREATE TABLE marketing_pending.identity_graph AS SELECT * FROM marketing.identity_graph;
            UPDATE marketing_pending.identity_graph SET customer_key = 21 WHERE identifier_value = 'L2002';
        """)
        publish_gold(con, target, dialect="duckdb", scope="marketing")
        assert con.sql("select customer_key, net_revenue from finance.fact_sales where loyalty_id='L2002'").fetchone() == (
            21, 23,
        )
