"""Exercise real Parquet, dbt models/gates, and DuckDB publication in scratch."""

import json
import shutil
import unittest
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import duckdb

from demo import pipeline
from demo.fixtures import CUTOFFS, fixture_rows, generate
from demo.inputs import DeliveryError, write_delivery


class PipelineTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        temp = TemporaryDirectory(prefix="retail-v2-baseline-")
        cls.addClassCleanup(temp.cleanup)
        cls.baseline = Path(temp.name)
        generate(cls.baseline)
        for domain in pipeline.OUTPUTS:
            pipeline.run_domain(cls.baseline, domain, 1)

    def setUp(self) -> None:
        temp = TemporaryDirectory(prefix="retail-v2-test-")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name) / "demo"
        shutil.copytree(self.baseline, self.root)

    def query(self, query: str) -> list[tuple]:
        with duckdb.connect(str(self.root / "retail.duckdb"), read_only=True) as db:
            return db.execute(query).fetchall()

    def replace_unreleased_delivery(self, domain: str, rows: dict[str, list[tuple]], cutoff: str) -> None:
        directory = self.root / "bronze" / domain / "v2"
        shutil.rmtree(directory)
        write_delivery(directory, domain, 2, cutoff, rows)

    def test_baseline_grains_history_and_anonymous_records(self) -> None:
        self.assertEqual(self.query("""
            select store_id, transaction_id, category, tier_at_purchase, is_void
            from published.fact_sales order by store_id, transaction_id
        """), [
            ("S01", "T100", "pantry", "silver", False),
            ("S01", "T101", "pantry", None, True),
            ("S01", "T102", "specialty", "gold", False),
            ("S02", "T100", "pantry", None, False),
        ])
        self.assertEqual(self.query("""
            select session_id, customer_id from published.fact_sessions order by session_id
        """), [("W001", "C001"), ("W002", None)])
        self.assertEqual(self.query("select customer_id from published.marketing_eligible"), [("C001",)])
        self.assertEqual(self.query("""
            select store_id, min(closing_qty), max(closing_qty), count(*)
            from published.inventory_daily group by store_id order by store_id
        """), [("S01", 114, 114, 10), ("S02", 45, 45, 10)])

    def test_cli_reports_all_domains_and_finance_audit(self) -> None:
        output = StringIO()
        with redirect_stdout(output):
            self.assertEqual(pipeline.main(["--root", str(self.root), "report"]), 0)
            self.assertEqual(pipeline.main(["--root", str(self.root), "reconcile"]), 0)
        for heading in ("Reconciled finance", "Closing stock", "Customer activity", "Finance reconciliation"):
            self.assertIn(heading, output.getvalue())

    def test_late_sale_return_movement_and_consent_are_repeatable(self) -> None:
        for domain in pipeline.OUTPUTS:
            self.assertEqual(pipeline.run_domain(self.root, domain, 2), "published")
        self.assertEqual(self.query("""
            select sale_lines, gross_minor, discount_minor, net_minor from published.finance_daily
            where business_date = '2026-12-01' and store_id = 'S01'
        """), [(1, 9500, 1000, 8500)])
        self.assertEqual(self.query("""
            select transaction_id, original_line_item_number from published.fact_returns
        """), [("T100", 1)])
        self.assertEqual(self.query("""
            select return_lines, refund_minor, net_minor from published.finance_daily
            where business_date = '2026-12-31'
        """), [(1, 2000, -2000)])
        self.assertEqual(self.query("""
            select store_id, min(closing_qty), max(closing_qty), count(*)
            from published.inventory_daily group by store_id order by store_id
        """), [("S01", 111, 111, 31), ("S02", 45, 45, 31)])
        self.assertEqual(self.query("select customer_id from published.marketing_eligible"), [])
        self.assertIn(("C001",), self.query("select customer_id from published.customer_360"))
        published = self.query("select * from audit.publication order by domain")
        for domain in pipeline.OUTPUTS:
            self.assertEqual(pipeline.run_domain(self.root, domain, 2), "unchanged")
        self.assertEqual(self.query("select * from audit.publication order by domain"), published)
        with self.assertRaisesRegex(DeliveryError, "newer publication"):
            pipeline.run_domain(self.root, "finance", 1)

    def test_finance_amount_variance_blocks_publish_and_is_audited(self) -> None:
        rows = fixture_rows("finance", 2)
        rows["finance_controls"][0] = ("2026-12-01", "S01", "MYR", 1, 0, 9999, 1000, 0)
        self.replace_unreleased_delivery("finance", rows, CUTOFFS[2])
        before = self.query("select * from published.finance_daily order by 1, 2, 3")
        self.assertEqual(pipeline.main(["--root", str(self.root), "run", "--version", "2"]), 1)
        self.assertEqual(self.query("select * from published.finance_daily order by 1, 2, 3"), before)
        self.assertEqual(self.query("""
            select p.status, r.metric, r.source_value, r.candidate_value
            from audit.reconciliation_result r join audit.pipeline_run p using (run_id)
            where r.source_value is distinct from r.candidate_value
        """), [("failed", "gross_minor", 9999, 9500)])
        self.assertEqual(self.query("select domain, version from audit.publication order by domain"), [
            ("finance", 1), ("inventory", 2), ("marketing", 1),
        ])

    def test_missing_marketing_delivery_does_not_block_finance(self) -> None:
        (self.root / "bronze/marketing/v2/sessions.parquet").unlink()
        self.assertEqual(pipeline.main(["--root", str(self.root), "run", "--version", "2"]), 1)
        self.assertEqual(self.query("select domain, version from audit.publication order by domain"), [
            ("finance", 2), ("inventory", 2), ("marketing", 1),
        ])

    def test_finance_business_rules_still_apply_when_controls_balance(self) -> None:
        rows = fixture_rows("finance", 2)
        corrected = rows["sales"][-1]
        rows["sales"][-1] = corrected[:10] + (10_000, False)
        rows["finance_controls"][0] = ("2026-12-01", "S01", "MYR", 1, 0, 9500, 10_000, 0)
        self.replace_unreleased_delivery("finance", rows, CUTOFFS[2])
        with self.assertRaisesRegex(DeliveryError, "sales_revisions"):
            pipeline.run_domain(self.root, "finance", 2)

        rows = fixture_rows("finance", 2)
        returned = rows["returns"][0]
        rows["returns"][0] = returned[:7] + ("TWD", 2000)
        rows["finance_controls"][-1] = ("2026-12-31", "S01", "TWD", 0, 1, 0, 0, 2000)
        self.replace_unreleased_delivery("finance", rows, CUTOFFS[2])
        with self.assertRaisesRegex(DeliveryError, "return_sale_coverage"):
            pipeline.run_domain(self.root, "finance", 2)
        self.assertEqual(self.query("select version from audit.publication where domain = 'finance'"), [(1,)])

    def test_incomplete_or_conflicting_inventory_is_rejected(self) -> None:
        manifest_path = self.root / "bronze/inventory/v2/manifest.json"
        manifest = json.loads(manifest_path.read_text())
        manifest["files"]["inventory_events.parquet"]["rows"] += 1
        manifest_path.write_text(json.dumps(manifest))
        with self.assertRaisesRegex(DeliveryError, "Row count mismatch"):
            pipeline.run_domain(self.root, "inventory", 2)
        rows = fixture_rows("inventory", 2)
        rows["inventory_events"].append(("E001", 1, "S01", "P001", "2026-12-01", "RECEIPT", 25))
        self.replace_unreleased_delivery("inventory", rows, CUTOFFS[2])
        with self.assertRaisesRegex(DeliveryError, "dbt build failed"):
            pipeline.run_domain(self.root, "inventory", 2)
        self.assertEqual(self.query("""
            select version from audit.publication where domain = 'inventory'
        """), [(1,)])

    def test_reused_version_and_tampered_file_are_rejected(self) -> None:
        current = self.root / "bronze/finance/v1/manifest.json"
        current.write_bytes(current.read_bytes() + b"\n")
        with self.assertRaisesRegex(DeliveryError, "input version is immutable"):
            pipeline.run_domain(self.root, "finance", 1)
        next_path = self.root / "bronze/finance/v2/sales.parquet"
        next_path.write_bytes(next_path.read_bytes() + b"changed")
        with self.assertRaisesRegex(DeliveryError, "Digest mismatch"):
            pipeline.run_domain(self.root, "finance", 2)

    def test_ambiguous_identity_or_consent_cannot_publish(self) -> None:
        rows = fixture_rows("marketing", 1)
        rows["account_links"].append(("A001", "C002", "2026-12-01", None))
        self.replace_unreleased_delivery("marketing", rows, CUTOFFS[1])
        with self.assertRaisesRegex(DeliveryError, "dbt build failed"):
            pipeline.run_domain(self.root, "marketing", 2)
        rows = fixture_rows("marketing", 1)
        rows["consent_events"].append(("C001", "2026-12-01 08:00:00", False))
        self.replace_unreleased_delivery("marketing", rows, CUTOFFS[1])
        with self.assertRaisesRegex(DeliveryError, "dbt build failed"):
            pipeline.run_domain(self.root, "marketing", 2)
        self.assertEqual(self.query("select customer_id from published.marketing_eligible"), [("C001",)])

    def test_failure_after_first_table_rolls_back_domain_release(self) -> None:
        before = {
            table: self.query(f"select * from published.{table} order by all")
            for table in pipeline.OUTPUTS["finance"]
        }
        replace_table = pipeline._replace_table

        def fail_on_second(connection: duckdb.DuckDBPyConnection, table: str) -> None:
            if table == "fact_returns":
                raise DeliveryError("simulated failure after replacing sales")
            replace_table(connection, table)

        with patch.object(pipeline, "_replace_table", side_effect=fail_on_second):
            with self.assertRaisesRegex(DeliveryError, "simulated failure"):
                pipeline.run_domain(self.root, "finance", 2)
        self.assertEqual(self.query("select version from audit.publication where domain = 'finance'"), [(1,)])
        for table, rows in before.items():
            self.assertEqual(self.query(f"select * from published.{table} order by all"), rows)
