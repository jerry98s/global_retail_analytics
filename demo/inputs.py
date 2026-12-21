"""Versioned Parquet deliveries and the V2 fixture source contracts."""

import hashlib
import json
import shutil
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb


class DeliveryError(ValueError):
    """A batch cannot be treated as a complete input."""


# Every column is required unless marked '?'. IDs/delivery keys are strings;
# money is minor units; DATE and TIMESTAMP are typed in the Parquet contract.
SCHEMAS = {
    "finance": {
        "sales": """
            store_id:VARCHAR transaction_id:VARCHAR line_item_number:BIGINT revision:BIGINT
            business_date:DATE product_id:VARCHAR customer_id:VARCHAR? tier_at_purchase:VARCHAR?
            currency:VARCHAR gross_minor:BIGINT discount_minor:BIGINT is_void:BOOLEAN
        """,
        "returns": """
            store_id:VARCHAR return_id:VARCHAR line_item_number:BIGINT revision:BIGINT business_date:DATE
            transaction_id:VARCHAR original_line_item_number:BIGINT currency:VARCHAR refund_minor:BIGINT
        """,
        "product_history": "product_id:VARCHAR valid_from:DATE valid_to:DATE? category:VARCHAR",
        "finance_controls": """
            business_date:DATE store_id:VARCHAR currency:VARCHAR sale_lines:BIGINT return_lines:BIGINT
            gross_minor:BIGINT discount_minor:BIGINT refund_minor:BIGINT
        """,
    },
    "inventory": {
        "opening_balances": "store_id:VARCHAR product_id:VARCHAR business_date:DATE opening_qty:BIGINT",
        "inventory_events": """
            event_id:VARCHAR revision:BIGINT store_id:VARCHAR product_id:VARCHAR
            business_date:DATE movement_type:VARCHAR quantity_delta:BIGINT
        """,
    },
    "marketing": {
        "customers": "customer_id:VARCHAR",
        "account_links": "account_id:VARCHAR customer_id:VARCHAR valid_from:DATE valid_to:DATE?",
        "sessions": "session_id:VARCHAR revision:BIGINT account_id:VARCHAR? started_at:TIMESTAMP",
        "consent_events": "customer_id:VARCHAR effective_at:TIMESTAMP allow_marketing:BOOLEAN",
    },
}
SCHEMA_VERSION = 1


def _columns(domain: str, table: str) -> list[tuple[str, str, bool]]:
    entries = [field.split(":") for field in SCHEMAS[domain][table].split()]
    return [(name, kind.rstrip("?"), kind.endswith("?")) for name, kind in entries]


def digest_file(path: Path) -> str:
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def sql_string(path: Path) -> str:
    """Escape a filesystem path for SQL grammar positions without binding."""
    return "'" + str(path).replace("'", "''") + "'"


@dataclass(frozen=True)
class Manifest:
    cutoff: date
    digest: str
    files: dict


def read_manifest(directory: Path, domain: str, version: int) -> Manifest:
    raw = (directory / "manifest.json").read_bytes()
    try:
        value = json.loads(raw)
        if (
            type(value["schema_version"]) is not int
            or value["schema_version"] != SCHEMA_VERSION
            or type(value["version"]) is not int
            or value["version"] != version
            or value["domain"] != domain
        ):
            raise DeliveryError(f"Unexpected manifest identity for {domain} v{version}")
        cutoff = date.fromisoformat(value["cutoff"])
        if cutoff.isoformat() != value["cutoff"]:
            raise DeliveryError("Manifest cutoff must use YYYY-MM-DD")
        files = value["files"]
        if set(files) != {f"{table}.parquet" for table in SCHEMAS[domain]}:
            raise DeliveryError(f"Unexpected manifest file set for {domain} v{version}")
        for name, control in files.items():
            sha = control["sha256"]
            if (
                type(control["rows"]) is not int
                or control["rows"] < 0
                or not isinstance(sha, str)
                or len(sha) != 64
                or sha != sha.lower()
                or not all(char in "0123456789abcdef" for char in sha)
            ):
                raise DeliveryError(f"Invalid manifest control for {name}")
    except DeliveryError:
        raise
    except (ValueError, KeyError, TypeError, AttributeError) as error:
        raise DeliveryError(f"Invalid manifest: {error}") from error
    return Manifest(cutoff, hashlib.sha256(raw).hexdigest(), files)


def stage_delivery(
    connection: duckdb.DuckDBPyConnection,
    directory: Path,
    scratch: Path,
    domain: str,
    manifest: Manifest,
) -> None:
    connection.execute("CREATE SCHEMA bronze")
    for table in SCHEMAS[domain]:
        name = f"{table}.parquet"
        path = scratch / name
        shutil.copyfile(directory / name, path)
        control = manifest.files[name]
        if digest_file(path) != control["sha256"]:
            raise DeliveryError(f"Digest mismatch: {name}")
        schema = _columns(domain, table)
        observed = connection.execute(
            "DESCRIBE SELECT * FROM read_parquet(?)", [str(path)]
        ).fetchall()
        if [(name, kind) for name, kind, *_ in observed] != [
            (name, kind) for name, kind, _ in schema
        ]:
            raise DeliveryError(f"Parquet schema mismatch: {name}")
        connection.execute(
            f'CREATE TABLE bronze."{table}" AS SELECT * FROM read_parquet(?)', [str(path)]
        )
        count = connection.execute(f'SELECT count(*) FROM bronze."{table}"').fetchone()[0]
        if count != control["rows"]:
            raise DeliveryError(f"Row count mismatch: {name}")
        nulls = " OR ".join(f"{name} IS NULL" for name, _, nullable in schema if not nullable)
        if connection.execute(f'SELECT 1 FROM bronze."{table}" WHERE {nulls} LIMIT 1').fetchone():
            raise DeliveryError(f"Required column is null: {name}")


def write_delivery(
    directory: Path, domain: str, version: int, cutoff: str, rows: dict[str, list[tuple]]
) -> None:
    """Write all fixture files, then expose the committed directory in one rename."""
    if directory.exists():
        raise FileExistsError(directory)
    if set(rows) != set(SCHEMAS[domain]):
        raise DeliveryError(f"Unexpected fixture table set for {domain}")
    directory.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=directory.parent) as temp, duckdb.connect() as connection:
        pending = Path(temp) / "delivery"
        pending.mkdir()
        files = {}
        for table, records in rows.items():
            columns = ", ".join(f"{name} {kind}" for name, kind, _ in _columns(domain, table))
            connection.execute(f'CREATE TABLE "{table}" ({columns})')
            if records:
                placeholders = ", ".join("?" for _ in records[0])
                connection.executemany(f'INSERT INTO "{table}" VALUES ({placeholders})', records)
            path = pending / f"{table}.parquet"
            connection.execute(f'COPY "{table}" TO {sql_string(path)} (FORMAT PARQUET)')
            files[path.name] = {"rows": len(records), "sha256": digest_file(path)}
        manifest = {
            "schema_version": SCHEMA_VERSION,
            "domain": domain,
            "version": version,
            "cutoff": cutoff,
            "files": files,
        }
        (pending / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
        pending.rename(directory)
