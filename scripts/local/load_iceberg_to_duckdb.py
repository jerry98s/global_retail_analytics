"""Load local Flink Iceberg Parquet (and optional POS batch) into DuckDB for dbt.

After Flink + simulate + POS + Spark, canonical stream and identity exports
land under ``.local/iceberg/consumer_current/<name>/``. Each Spark run writes
a new ``run=<id>/`` directory and then replaces the
``manifest`` beside it (``spark/identity_resolution/consumer_exports.py``).
This script reads exactly the files that manifest lists, the same contract as
the Spectrum tables on ``main``, and materializes them into
``local_retail.duckdb`` schemas that match dbt ``source()`` names:

  silver.clickstream_events
  silver.inventory_events
  silver.inventory_hourly     (Flink's committed Iceberg snapshot, not an export)
  silver.inventory_offset_gaps (missing Kafka offsets in inventory Bronze)
  silver.inventory_partition_coverage (Kafka frontier versus Bronze, one
                               row per expected partition)
  silver.inventory_cutoff     (one row: the daily closed hour)
  silver.identity_resolution  (Spark, ADR-010/011 — required in
                               fidelity mode)
  silver.identity_edges       (same Spark run; verified loyalty links that merged)
  silver.loyalty_link_claims  (same Spark run; every login naming a loyalty card)
  silver.device_session_associations (same Spark run; signed-in intervals per
                               device, attribution only)
  bronze.pos_transactions     (from generate_pos_parquet --output-dir)
  bronze.pos_returns          (from generate_pos_returns_parquet; required with POS.
                               Every POS day and every restated day needs its
                               own returns file: a day without returns is a
                               zero-row file, so a missing file is an error)

Reference dims (``finance.dim_date``, ``finance.dim_store``) stay as dbt seeds.

Usage::

    python scripts/local/load_iceberg_to_duckdb.py
    python scripts/local/load_iceberg_to_duckdb.py --iceberg-dir .local/iceberg \\
        --duckdb transformation/dbt_project/local_retail.duckdb
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date, timedelta
from pathlib import Path
from typing import Iterable
from urllib.parse import unquote, urlparse
from urllib.request import url2pathname

import structlog

log = structlog.get_logger()

_REPO = Path(__file__).resolve().parents[2]

_CONSUMER_ROOT = "consumer_current"
_MANIFEST = "manifest"

# Spark consumer exports (logical name -> schema), read through their manifest.
# Never glob an Iceberg table's data/ dir or an export's run dirs: both can hold
# files from superseded runs or snapshots.
_EXPORTS: dict[str, str] = {
    "clickstream_events": "silver",
    "inventory_events": "silver",
    "inventory_offset_gaps": "silver",
    "inventory_partition_coverage": "silver",
    "inventory_cutoff": "silver",
    "identity_resolution": "silver",
    "identity_edges": "silver",
    "loyalty_link_claims": "silver",
    "device_session_associations": "silver",
}

# POS Bronze is plain Hive-partitioned Parquet (one file per dt=), not Iceberg.
_POS_GLOB = "bronze/pos_transactions/data/**/*.parquet"
_POS_RETURNS_GLOB = "bronze/pos_returns/data/**/*.parquet"


def _require_duckdb():
    try:
        import duckdb  # noqa: F401
    except ImportError as exc:  # pragma: no cover
        raise SystemExit(
            "duckdb is required. Install with: pip install 'duckdb>=1.0,<2.0'"
        ) from exc
    return __import__("duckdb")


def _glob_parquet(iceberg_dir: Path, pattern: str) -> list[Path]:
    return sorted(p for p in iceberg_dir.glob(pattern) if p.is_file())


def _partition_dates(iceberg_dir: Path, pattern: str) -> set[date]:
    """dt= dates holding at least one Parquet file under the glob."""
    dates: set[date] = set()
    for path in _glob_parquet(iceberg_dir, pattern):
        name = path.parent.name
        if name.startswith("dt="):
            dates.add(date.fromisoformat(name.removeprefix("dt=")))
    return dates


def missing_returns_dates(iceberg_dir: Path, restated: Iterable[date] = ()) -> list[date]:
    """POS and restated dates without a delivered returns file, sorted."""
    required = _partition_dates(iceberg_dir, _POS_GLOB) | set(restated)
    return sorted(required - _partition_dates(iceberg_dir, _POS_RETURNS_GLOB))


def _date_range(start: date, end: date) -> list[date]:
    if start > end:
        raise ValueError(f"--restate-from {start} is after --restate-to {end}")
    return [start + timedelta(days=n) for n in range((end - start).days + 1)]


def _manifest_files(iceberg_dir: Path, name: str) -> list[Path]:
    """Host paths of the files the export's manifest lists; [] when unpublished.

    Manifest URLs carry the Spark container's path (``file:/tmp/iceberg/...``),
    so each is re-rooted under ``iceberg_dir`` by its path below the export.
    """
    export_dir = iceberg_dir / _CONSUMER_ROOT / name
    manifest = export_dir / _MANIFEST
    if not manifest.is_file():
        return []
    return _manifest_entries(iceberg_dir, name, json.loads(manifest.read_text(encoding="utf-8"))["entries"])


def _manifest_entries(iceberg_dir: Path, name: str, entries: list[dict],
                      execution_id: str | None = None) -> list[Path]:
    export_dir = iceberg_dir / _CONSUMER_ROOT / name
    marker = f"/{_CONSUMER_ROOT}/{name}/"
    files: list[Path] = []
    for entry in entries:
        url = unquote(entry["url"]).replace("\\", "/")
        if marker not in url:
            raise ValueError(f"Export {name}: entry outside {marker}: {url}")
        relative = url.split(marker, 1)[1].split("/")
        if any(part in {"", ".", ".."} or ":" in part for part in relative):
            raise ValueError(f"Export {name}: unsafe manifest entry: {url}")
        if execution_id and (len(relative) != 2 or relative[0] != f"run={execution_id}"):
            raise ValueError(f"Export {name}: entry does not belong to {execution_id}: {url}")
        files.append(export_dir.joinpath(*relative))
    missing = [str(f) for f in files if not f.is_file()]
    if missing:
        raise FileNotFoundError(f"Export {name} lists missing files: {missing}")
    return files


def _pin_consumer_exports(
    iceberg_dir: Path, release_ids: dict[str, str] | None = None,
) -> dict[str, list[Path]]:
    """Resolve each independently owned Silver release exactly once."""
    pinned = {}
    for stream in ("inventory", "clickstream"):
        pointer = iceberg_dir / _CONSUMER_ROOT / "releases" / f"{stream}.json"
        names = {name for name in _EXPORTS if name.startswith("inventory_") == (stream == "inventory")}
        if pointer.is_file():
            release = json.loads(pointer.read_text(encoding="utf-8"))
            execution_id, exports = release["execution_id"], release["exports"]
            if not isinstance(execution_id, str) or not execution_id or names - exports.keys():
                raise ValueError(f"Incomplete Silver release: {pointer}")
            if stream == "clickstream":
                names.update({"identity_link_events"} & exports.keys())
            pinned.update({name: _manifest_entries(iceberg_dir, name, exports[name], execution_id) for name in names})
            if release_ids is not None:
                release_ids[stream] = execution_id
        else:
            for name in names:
                files = _manifest_files(iceberg_dir, name)
                # Legacy lake upgrade: a pre-registry export can be read, but a
                # new attempt must finish the whole release before it can load.
                if any((iceberg_dir / "execution_registry" / path.parent.name / "inputs.json").is_file()
                       for path in files):
                    raise ValueError(f"No complete {stream} Silver release for registered export {name}")
                pinned[name] = files
    return pinned


def _latest_metadata(table_dir: Path) -> Path | None:
    """Pin a HadoopCatalog metadata version before reading any manifests."""
    meta = table_dir / "metadata"
    if not meta.is_dir():
        return None
    hint = meta / "version-hint.text"
    if not hint.is_file():
        if any(meta.glob("v*.metadata.json")):
            raise FileNotFoundError(f"Iceberg version hint is missing: {hint}")
        return None
    version = int(hint.read_text(encoding="utf-8").strip())
    current = meta / f"v{version}.metadata.json"
    if not current.is_file():
        raise FileNotFoundError(f"Iceberg version hint lists missing metadata: {current}")
    # HadoopCatalog first commits the final vN filename, then updates the hint.
    while (next_version := meta / f"v{version + 1}.metadata.json").is_file():
        current = next_version
        version += 1
    return current


def _host_path(uri: str, iceberg_dir: Path) -> Path:
    """Resolve the container's local Iceberg URI under the mounted warehouse."""
    parsed = urlparse(uri)
    prefix = "/tmp/iceberg/"
    if parsed.scheme != "file" or parsed.netloc or not parsed.path.startswith(prefix):
        raise ValueError(f"Iceberg location is outside the mounted warehouse: {uri}")
    root = iceberg_dir.resolve()
    path = (root / url2pathname(parsed.path[len(prefix):])).resolve()
    if not path.is_relative_to(root):
        raise ValueError(f"Iceberg location is outside the mounted warehouse: {uri}")
    return path


def _snapshot_files(metadata: Path, iceberg_dir: Path) -> tuple[dict | None, list[Path]]:
    """Read actual Iceberg manifest status and content from the pinned snapshot."""
    from fastavro import reader

    doc = json.loads(metadata.read_text(encoding="utf-8"))
    if doc["format-version"] not in (1, 2):
        raise ValueError("Local inventory_hourly supports Iceberg format v1 and v2")
    snapshots = doc["snapshots"]
    current = doc.get("current-snapshot-id")
    if current in (None, -1):
        if snapshots:
            raise ValueError(f"Iceberg metadata has snapshots but no current snapshot: {metadata}")
        return None, []
    snapshot = next((snap for snap in snapshots if snap["snapshot-id"] == current), None)
    if snapshot is None:
        raise ValueError(f"Iceberg current snapshot {current} is missing from {metadata}")

    if snapshot.get("manifest-list"):
        with _host_path(snapshot["manifest-list"], iceberg_dir).open("rb") as stream:
            manifests = [record["manifest_path"] for record in reader(stream)]
    else:
        manifests = snapshot["manifests"]
    files: set[Path] = set()
    for uri in manifests:
        with _host_path(uri, iceberg_dir).open("rb") as stream:
            for entry in reader(stream):
                if entry["status"] == 2:  # DELETED data or delete-file entry
                    continue
                if entry["status"] not in (0, 1):  # EXISTING, ADDED
                    raise ValueError(f"Unsupported Iceberg manifest status {entry['status']}")
                data_file = entry["data_file"]
                if data_file.get("content", 0) != 0:
                    raise ValueError("Local inventory_hourly cannot apply Iceberg position or equality delete files")
                if data_file["file_format"].upper() != "PARQUET":
                    raise ValueError(f"Unsupported hourly data format {data_file['file_format']}")
                files.add(_host_path(data_file["file_path"], iceberg_dir))
    return snapshot, sorted(files)


def _load_hourly(con, iceberg_dir: Path, *, required: bool) -> int:
    metadata = _latest_metadata(iceberg_dir / "silver" / "inventory_hourly")
    con.execute("CREATE SCHEMA IF NOT EXISTS silver")
    if metadata is None:
        if required:
            raise FileNotFoundError(
                "No silver.inventory_hourly Iceberg table. Run the Flink "
                "inventory snapshot job before loading."
            )
        con.execute("DROP TABLE IF EXISTS silver.inventory_hourly")
        log.warning("table_empty_skipped", schema="silver", table="inventory_hourly")
        return 0
    snapshot, files = _snapshot_files(metadata, iceberg_dir)
    missing = [str(path) for path in files if not path.is_file()]
    if missing:
        raise FileNotFoundError(
            "silver.inventory_hourly snapshot lists missing files: " + ", ".join(missing)
        )
    snapshot_evidence = {
        "snapshot_id": snapshot.get("snapshot-id") if snapshot else None,
        "snapshot_timestamp_ms": snapshot.get("timestamp-ms") if snapshot else None,
    }
    if not files:
        con.execute(
            """
            CREATE OR REPLACE TABLE silver.inventory_hourly (
                snapshot_date_key INTEGER,
                snapshot_hour INTEGER,
                product_id VARCHAR,
                store_id VARCHAR,
                qty_delta_hour BIGINT,
                qty_received_hour BIGINT,
                is_estimated BOOLEAN
            )
            """
        )
        log.info("table_loaded", schema="silver", table="inventory_hourly", rows=0, files=0, **snapshot_evidence)
        return 0
    con.execute(
        """
        CREATE OR REPLACE TABLE silver.inventory_hourly AS
        SELECT * FROM read_parquet(?, union_by_name=true)
        """,
        [[str(path) for path in files]],
    )
    n = con.execute("SELECT COUNT(*) FROM silver.inventory_hourly").fetchone()[0]
    log.info("table_loaded", schema="silver", table="inventory_hourly", rows=n, files=len(files), **snapshot_evidence)
    return int(n)


def _load_table(
    con,
    schema: str,
    table: str,
    files: list[Path],
    *,
    required: bool,
) -> int:
    con.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    if not files:
        if required:
            raise FileNotFoundError(
                f"No Parquet for {schema}.{table}. Run Flink + simulate + POS + Spark "
                f"first; fidelity mode does not substitute seed fixtures."
            )
        # Drop stale leftovers (e.g. seed-mode rows) so empty Iceberg stays empty.
        con.execute(f"DROP TABLE IF EXISTS {schema}.{table}")
        log.warning("table_empty_skipped", schema=schema, table=table)
        return 0

    # DuckDB list_value of paths — works on Windows with forward slashes.
    paths_sql = ", ".join("'" + str(p).replace("\\", "/") + "'" for p in files)
    con.execute(
        f"""
        CREATE OR REPLACE TABLE {schema}.{table} AS
        SELECT * FROM read_parquet([{paths_sql}], union_by_name=true)
        """
    )
    n = con.execute(f"SELECT COUNT(*) FROM {schema}.{table}").fetchone()[0]
    log.info("table_loaded", schema=schema, table=table, rows=n, files=len(files))
    return int(n)


def load_all(
    iceberg_dir: Path,
    duckdb_path: Path,
    *,
    require_streams: bool = True,
    require_pos: bool = True,
    require_silver: bool = False,
    restated_dates: Iterable[date] = (),
    require_pos_publication: bool = False,
) -> dict[str, int]:
    if require_pos:
        missing = missing_returns_dates(iceberg_dir, restated_dates)
        if missing:
            raise FileNotFoundError(
                "No bronze.pos_returns file for "
                + ", ".join(d.isoformat() for d in missing)
                + ". A day without returns is a zero-row file; generate it with "
                "python -m ingestion.batch.generate_pos_returns_parquet --date <day> "
                "--pos-dir <iceberg>/bronze/pos_transactions --output-dir <iceberg>/bronze/pos_returns"
            )
    manifest_path = iceberg_dir / "bronze" / "pos_loyalty_ids" / _MANIFEST
    sales_root = iceberg_dir / "bronze" / "pos_transactions"
    returns_root = iceberg_dir / "bronze" / "pos_returns"
    run_id = None
    if require_pos_publication:
        from spark.identity_resolution.pos_loyalty import (
            delivery_sources,
            parse_manifest,
            source_dates,
            validate_delivery,
        )

        manifest = parse_manifest(json.loads(manifest_path.read_text(encoding="utf-8")))
        sources = delivery_sources(str(sales_root), str(returns_root))
        run_id = validate_delivery(manifest, sources)
        sales = [sales_root / path for path in sorted(sources["sales"])]
        returns = [returns_root / path for path in sorted(sources["returns"])]
    else:
        sales = _glob_parquet(iceberg_dir, _POS_GLOB)
        returns = _glob_parquet(iceberg_dir, _POS_RETURNS_GLOB)
    release_ids: dict[str, str] = {}
    pinned_exports = _pin_consumer_exports(iceberg_dir, release_ids)
    duckdb = _require_duckdb()
    duckdb_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(duckdb_path))
    counts: dict[str, int] = {}
    try:
        con.begin()
        counts["silver.inventory_hourly"] = _load_hourly(
            con, iceberg_dir, required=require_silver
        )
        for name, schema in _EXPORTS.items():
            counts[f"{schema}.{name}"] = _load_table(
                con, schema, name, pinned_exports[name], required=require_streams
            )
        if "identity_link_events" in pinned_exports:
            counts["silver.identity_link_events"] = _load_table(
                con, "silver", "identity_link_events", pinned_exports["identity_link_events"], required=True,
            )
        if clickstream_release := release_ids.get("clickstream"):
            con.execute(
                "create or replace table silver.customer_identity_release as "
                "select cast(? as varchar) as execution_id",
                [clickstream_release],
            )
        else:
            con.execute("drop table if exists silver.customer_identity_release")
        counts["bronze.pos_transactions"] = _load_table(
            con,
            "bronze",
            "pos_transactions",
            sales,
            required=require_pos,
        )
        counts["bronze.pos_returns"] = _load_table(
            con,
            "bronze",
            "pos_returns",
            returns,
            required=require_pos,
        )
        if run_id is not None:
            current = parse_manifest(json.loads(manifest_path.read_text(encoding="utf-8")))
            if validate_delivery(current, delivery_sources(str(sales_root), str(returns_root))) != run_id:
                raise ValueError("POS delivery changed during DuckDB load")
            last_sale_date = max(source_dates(sources["sales"]), default=None)
            coverage_key = int(last_sale_date.replace("-", "")) if last_sale_date else None
            con.execute(
                "create or replace table bronze.pos_finance_delivery as "
                "select cast(? as varchar) as source_delivery_id, "
                "cast(? as integer) as coverage_through_date_key",
                [run_id, coverage_key],
            )
        else:
            con.execute("drop table if exists bronze.pos_finance_delivery")
        con.commit()
    finally:
        con.close()
    return counts


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument(
        "--iceberg-dir",
        type=Path,
        default=_REPO / ".local" / "iceberg",
        help="Host path to Iceberg warehouse (bind-mounted into Flink).",
    )
    p.add_argument(
        "--duckdb",
        type=Path,
        default=_REPO / "transformation" / "dbt_project" / "local_retail.duckdb",
        help="DuckDB file used by dbt --target local.",
    )
    p.add_argument(
        "--allow-empty-streams",
        action="store_true",
        help="Do not fail when canonical event / identity Parquet is missing.",
    )
    p.add_argument(
        "--allow-empty-pos",
        action="store_true",
        help="Do not fail when POS Parquet is missing.",
    )
    p.add_argument(
        "--require-pos-publication", action="store_true",
        help="Validate the committed sales and returns delivery before and after loading.",
    )
    p.add_argument(
        "--require-silver",
        action="store_true",
        help="Fail when Flink has not created silver.inventory_hourly yet.",
    )
    p.add_argument(
        "--restate-from",
        type=date.fromisoformat,
        help="First POS restatement day (YYYY-MM-DD); every restated day needs a returns file.",
    )
    p.add_argument(
        "--restate-to",
        type=date.fromisoformat,
        help="Last POS restatement day (YYYY-MM-DD), set together with --restate-from.",
    )
    args = p.parse_args()
    if (args.restate_from is None) != (args.restate_to is None):
        p.error("--restate-from and --restate-to must be set together")
    return args


def main() -> int:
    args = parse_args()
    iceberg_dir = args.iceberg_dir.resolve()
    if not iceberg_dir.is_dir():
        print(
            f"ERROR: Iceberg dir not found: {iceberg_dir}\n"
            "Start the stack with bind-mounted .local/iceberg, then flink+simulate.",
            file=sys.stderr,
        )
        return 1
    try:
        restated = (
            _date_range(args.restate_from, args.restate_to) if args.restate_from else []
        )
        counts = load_all(
            iceberg_dir,
            args.duckdb.resolve(),
            require_streams=not args.allow_empty_streams,
            require_pos=not args.allow_empty_pos,
            require_silver=args.require_silver,
            restated_dates=restated,
            require_pos_publication=args.require_pos_publication,
        )
    except (FileNotFoundError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    print("Loaded into DuckDB:")
    for k, v in counts.items():
        print(f"  {k}: {v} rows")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
