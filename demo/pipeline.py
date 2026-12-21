"""Build, audit and atomically publish the small daily V2 demonstration."""

import argparse
import json
import os
import shutil
import subprocess
import sys
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Iterator
from uuid import uuid4

import duckdb

from demo.fixtures import generate
from demo.inputs import DeliveryError, Manifest, read_manifest, sql_string, stage_delivery

PROJECT = Path(__file__).resolve().with_name("warehouse")
OUTPUTS = {
    "finance": ("fact_sales", "fact_returns", "finance_daily"),
    "inventory": ("inventory_daily",),
    "marketing": ("fact_sessions", "customer_360", "marketing_eligible"),
}
AUDIT_DDL = """
create schema if not exists published;
create schema if not exists audit;
create table if not exists audit.pipeline_run (
    run_id varchar primary key, domain varchar not null, version bigint not null,
    status varchar not null, started_at timestamptz not null default current_timestamp,
    finished_at timestamptz, manifest_digest varchar, message varchar
);
create table if not exists audit.publication (
    domain varchar primary key, version bigint not null, cutoff date not null,
    run_id varchar not null, manifest_digest varchar not null, finance_run_id varchar,
    published_at timestamptz not null default current_timestamp
);
create table if not exists audit.reconciliation_result (
    run_id varchar not null, business_date date, store_id varchar, currency varchar, metric varchar,
    source_value hugeint, candidate_value hugeint
);
"""


@dataclass(frozen=True)
class Publication:
    version: int
    cutoff: date
    run_id: str
    manifest_digest: str
    finance_run_id: str | None


def _publication(
    connection: duckdb.DuckDBPyConnection, domain: str, *, attached: bool = False
) -> Publication | None:
    table = "live.audit.publication" if attached else "audit.publication"
    rows = connection.execute(
        f"SELECT version, cutoff, run_id, manifest_digest, finance_run_id FROM {table} WHERE domain = ?",
        [domain],
    ).fetchall()
    return Publication(*rows[0]) if rows else None


@contextmanager
def _transaction(connection: duckdb.DuckDBPyConnection) -> Iterator[None]:
    connection.execute("BEGIN")
    try:
        yield
        connection.execute("COMMIT")
    except BaseException:
        connection.execute("ROLLBACK")
        raise


def _stage_purchases(
    candidate: duckdb.DuckDBPyConnection, live: Path, cutoff: date
) -> str:
    candidate.execute(f"ATTACH {sql_string(live)} AS live (READ_ONLY)")
    with _transaction(candidate):
        finance = _publication(candidate, "finance", attached=True)
        if finance is None or finance.cutoff != cutoff:
            raise DeliveryError(f"Marketing needs a finance release at business cutoff {cutoff}")
        candidate.execute("""
            CREATE TABLE bronze.customer_purchases AS
            SELECT customer_id, store_id, transaction_id, business_date, currency, gross_minor, discount_minor
            FROM live.published.fact_sales
            WHERE NOT is_void AND customer_id IS NOT NULL
        """)
    candidate.execute("DETACH live")
    return finance.run_id


def _build(candidate: Path, domain: str, cutoff: date, audit_dir: Path) -> int:
    scratch = candidate.parent
    profile = {
        "retail_demo": {
            "target": "local",
            "outputs": {
                "local": {"type": "duckdb", "path": str(candidate), "schema": "main", "threads": 2},
            },
        },
    }
    (scratch / "profiles.yml").write_text(json.dumps(profile), encoding="utf-8")
    executable = Path(sys.executable).with_name("dbt.exe" if os.name == "nt" else "dbt")
    result = subprocess.run(
        [
            str(executable), "build", "--project-dir", str(PROJECT),
            "--profiles-dir", str(scratch), "--target", "local", "--target-path", str(scratch / "target"),
            "--log-path", str(scratch / "logs"), "--no-use-colors", "--quiet",
            "--warn-error-options", '{"error": ["NoNodesForSelectionCriteria"]}',
            "--select", f"tag:{domain}", "--vars", json.dumps({"cutoff": cutoff.isoformat()}),
        ],
        cwd=scratch,
        env={**os.environ, "DBT_SEND_ANONYMOUS_USAGE_STATS": "false"},
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        check=False,
    )
    (audit_dir / "dbt.log").write_text(result.stdout, encoding="utf-8")
    artifact = scratch / "target" / "run_results.json"
    if artifact.is_file():
        shutil.copyfile(artifact, audit_dir / artifact.name)
    return result.returncode


def _reconciliation(candidate: Path) -> list[tuple]:
    with duckdb.connect(str(candidate), read_only=True) as connection:
        exists = connection.execute("""
            SELECT 1 FROM information_schema.tables
            WHERE table_schema = 'main' AND table_name = 'finance_reconciliation'
        """).fetchone()
        if not exists:
            return []
        return connection.execute("""
            SELECT business_date, store_id, currency, metric, source_value, candidate_value
            FROM main.finance_reconciliation
        """).fetchall()


def _finish(
    connection: duckdb.DuckDBPyConnection,
    run_id: str,
    status: str,
    manifest: Manifest | None,
    message: str,
    reconciliation: list[tuple],
) -> None:
    if reconciliation:
        connection.executemany(
            "INSERT INTO audit.reconciliation_result VALUES (?, ?, ?, ?, ?, ?, ?)",
            [(run_id, *row) for row in reconciliation],
        )
    connection.execute("""
        UPDATE audit.pipeline_run
        SET status = ?, finished_at = current_timestamp, manifest_digest = ?, message = ?
        WHERE run_id = ?
    """, [status, manifest.digest if manifest else None, message, run_id])


def _replace_table(connection: duckdb.DuckDBPyConnection, table: str) -> None:
    connection.execute(f"CREATE OR REPLACE TABLE published.{table} AS SELECT * FROM candidate.main.{table}")


def _check_publication(
    connection: duckdb.DuckDBPyConnection,
    domain: str,
    previous: Publication | None,
    finance_run_id: str | None,
) -> None:
    if _publication(connection, domain) != previous:
        raise DeliveryError(f"{domain} publication changed while building; rerun")
    if finance_run_id:
        finance = _publication(connection, "finance")
        if finance is None or finance.run_id != finance_run_id:
            raise DeliveryError("Finance publication changed while building marketing; rerun")


def _publish(
    live: Path,
    candidate: Path,
    domain: str,
    version: int,
    manifest: Manifest,
    run_id: str,
    previous: Publication | None,
    finance_run_id: str | None,
    reconciliation: list[tuple],
) -> None:
    with duckdb.connect(str(live)) as connection:
        connection.execute(f"ATTACH {sql_string(candidate)} AS candidate (READ_ONLY)")
        with _transaction(connection):
            _check_publication(connection, domain, previous, finance_run_id)
            for table in OUTPUTS[domain]:
                _replace_table(connection, table)
            connection.execute("""
                INSERT OR REPLACE INTO audit.publication
                    (domain, version, cutoff, run_id, manifest_digest, finance_run_id)
                VALUES (?, ?, ?, ?, ?, ?)
            """, [domain, version, manifest.cutoff, run_id, manifest.digest, finance_run_id])
            _finish(connection, run_id, "published", manifest, "dbt build passed", reconciliation)


def run_domain(root: Path, domain: str, version: int) -> str:
    live = root / "retail.duckdb"
    root.mkdir(parents=True, exist_ok=True)
    run_id = uuid4().hex
    audit_dir = root / "runs" / run_id
    audit_dir.mkdir(parents=True)
    with duckdb.connect(str(live)) as connection:
        connection.execute(AUDIT_DDL)
        connection.execute("""
            INSERT INTO audit.pipeline_run (run_id, domain, version, status) VALUES (?, ?, ?, 'running')
        """, [run_id, domain, version])
        previous = _publication(connection, domain)
    manifest = None
    reconciliation = []
    try:
        delivery = root / "bronze" / domain / f"v{version}"
        manifest = read_manifest(delivery, domain, version)
        if previous:
            if version < previous.version or manifest.cutoff < previous.cutoff:
                raise DeliveryError("Refusing to overwrite a newer publication")
            if version == previous.version and manifest.digest != previous.manifest_digest:
                raise DeliveryError("The published input version is immutable; commit a new version")
        with TemporaryDirectory(prefix="candidate-", dir=root, ignore_cleanup_errors=True) as temp:
            scratch = Path(temp)
            candidate = scratch / "warehouse_candidate.duckdb"
            finance_run_id = None
            with duckdb.connect(str(candidate)) as connection:
                stage_delivery(connection, delivery, scratch, domain, manifest)
                if domain == "marketing":
                    finance_run_id = _stage_purchases(connection, live, manifest.cutoff)
            if previous and version == previous.version and previous.finance_run_id == finance_run_id:
                with duckdb.connect(str(live)) as connection, _transaction(connection):
                    _check_publication(connection, domain, previous, finance_run_id)
                    _finish(connection, run_id, "unchanged", manifest, "already published", [])
                return "unchanged"
            dbt_exit = _build(candidate, domain, manifest.cutoff, audit_dir)
            if domain == "finance":
                reconciliation = _reconciliation(candidate)
            if dbt_exit:
                log = audit_dir / "dbt.log"
                raise DeliveryError(f"dbt build failed (exit {dbt_exit}); see {log}\n{log.read_text().strip()}")
            _publish(live, candidate, domain, version, manifest, run_id, previous, finance_run_id, reconciliation)
        return "published"
    except (OSError, DeliveryError, duckdb.Error) as error:
        with duckdb.connect(str(live)) as connection, _transaction(connection):
            _finish(connection, run_id, "failed", manifest, str(error), reconciliation)
        raise


def _show(connection: duckdb.DuckDBPyConnection, title: str, query: str, params: list | None = None) -> None:
    print(f"\n{title}")
    connection.sql(query, params=params).show(max_width=140)


def report(root: Path, *, reconcile: bool = False) -> None:
    with duckdb.connect(str(root / "retail.duckdb"), read_only=True) as db:
        if reconcile:
            _show(db, "Finance reconciliation (latest audited attempt)", """
                SELECT r.business_date, r.store_id, r.currency, r.metric, r.source_value, r.candidate_value,
                       r.candidate_value - r.source_value AS variance, p.status
                FROM audit.reconciliation_result r JOIN audit.pipeline_run p USING (run_id)
                WHERE p.run_id = (
                    SELECT run_id FROM audit.pipeline_run
                    WHERE domain = 'finance' AND run_id IN (SELECT run_id FROM audit.reconciliation_result)
                    ORDER BY started_at DESC LIMIT 1
                )
                ORDER BY business_date, store_id, currency, metric
            """)
            return
        _show(db, "Published cutoffs", "SELECT domain, version, cutoff FROM audit.publication ORDER BY domain")
        finance = _publication(db, "finance")
        if finance:
            _show(db, "Reconciled finance (minor currency units)", """
                SELECT * FROM published.finance_daily ORDER BY business_date, store_id, currency
            """)
        inventory = _publication(db, "inventory")
        if inventory:
            _show(db, "Closing stock (changes and latest positions)", """
                SELECT * FROM published.inventory_daily WHERE movement_qty <> 0 OR business_date = ?
                ORDER BY business_date, store_id, product_id
            """, [inventory.cutoff])
        marketing = _publication(db, "marketing")
        if marketing:
            if finance and marketing.finance_run_id != finance.run_id:
                print("\nMarketing is still on its previous finance input.")
            _show(db, "Customer activity and consent at the marketing cutoff", """
                SELECT * FROM published.customer_360 ORDER BY customer_id
            """)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(".local/demo-v2"))
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("generate", "report", "reconcile"):
        commands.add_parser(name)
    run = commands.add_parser("run")
    run.add_argument("--version", type=int, default=1)
    run.add_argument("--domain", choices=["all", *OUTPUTS], default="all")
    args = parser.parse_args(argv)
    root = args.root.resolve()
    errors = 0
    try:
        if args.command == "generate":
            generate(root)
            print(f"Fixture deliveries v1 and v2: {root / 'bronze'}")
        elif args.command in {"report", "reconcile"}:
            report(root, reconcile=args.command == "reconcile")
        else:
            if args.version < 1:
                parser.error("--version must be positive")
            for domain in OUTPUTS if args.domain == "all" else (args.domain,):
                try:
                    print(f"{domain} v{args.version}: {run_domain(root, domain, args.version)}")
                except (OSError, DeliveryError, duckdb.Error) as error:
                    print(f"{domain} v{args.version}: {error}", file=sys.stderr)
                    errors += 1
    except (OSError, DeliveryError, duckdb.Error) as error:
        print(error, file=sys.stderr)
        return 1
    return int(bool(errors))


if __name__ == "__main__":
    sys.exit(main())
