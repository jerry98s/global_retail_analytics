"""Inspect Iceberg snapshots and refs; optionally maintain offline local tables.

Dry run is the default and is the only mode the Airflow DAG runs. HadoopCatalog
requires atomic rename; this job does not mutate remote warehouses. A manual
apply needs explicit local file URIs, operation flags, an exclusive maintenance
window (including untagged readers), and a verified recovery copy of table
data and metadata. No orphan-file deletion is implemented.

Compaction only targets Flink streaming sinks and does not expire snapshots.
Expiration uses UTC cutoffs and retains recent main-branch history. It skips
any table with a non-main ref: even registered tags can expire under Iceberg's
ref-age policy. This job never removes refs or tries to infer whether a pin is
stale. A missing table is skipped; an inspection or maintenance error fails
the step. The configured Hadoop catalog does not discover Glue-only tables.
"""
from __future__ import annotations

import argparse
import re
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, NamedTuple
from urllib.parse import unquote, urlsplit

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

BRONZE_CATALOG = "iceberg_bronze"
SILVER_CATALOG = "iceberg_silver"
HADOOP_FILE_IO = "org.apache.iceberg.hadoop.HadoopFileIO"


class Target(NamedTuple):
    catalog: str
    table: str
    layer: str
    compact: bool


TARGETS = (
    Target(BRONZE_CATALOG, "bronze.inventory_records", "bronze", True),
    Target(BRONZE_CATALOG, "bronze.clickstream_records", "bronze", True),
    Target(SILVER_CATALOG, "silver.inventory_hourly", "silver", True),
    Target(SILVER_CATALOG, "silver.identity_resolution", "silver", False),
    Target(SILVER_CATALOG, "silver.identity_edges", "silver", False),
    Target(SILVER_CATALOG, "silver.loyalty_link_claims", "silver", False),
    Target(SILVER_CATALOG, "silver.device_session_associations", "silver", False),
    Target(SILVER_CATALOG, "silver.inventory_offset_gaps", "silver", False),
    Target(SILVER_CATALOG, "silver.inventory_partition_coverage", "silver", False),
    Target(SILVER_CATALOG, "silver.inventory_cutoff", "silver", False),
    *(
        Target(SILVER_CATALOG, f"silver.{stream}_{suffix}", "silver", False)
        for stream in ("clickstream", "inventory")
        for suffix in ("events", "quarantine", "duplicates")
    ),
)


def rewrite_sql(target: Target, min_input_files: int, target_file_size_bytes: int) -> str:
    return (
        f"CALL {target.catalog}.system.rewrite_data_files("
        f"table => '{target.table}', "
        f"options => map('min-input-files', '{min_input_files}', "
        f"'target-file-size-bytes', '{target_file_size_bytes}'))"
    )


def expire_sql(target: Target, older_than: datetime, retain_last: int) -> str:
    cutoff = older_than.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    return (
        f"CALL {target.catalog}.system.expire_snapshots("
        f"table => '{target.table}', "
        f"older_than => TIMESTAMP '{cutoff}', "
        f"retain_last => {retain_last})"
    )


def is_local_file_uri(location: str) -> bool:
    """Require an explicit, absolute file URI with no host or UNC path."""
    try:
        uri = urlsplit(location)
    except ValueError:
        return False
    path = unquote(uri.path)
    return (
        uri.scheme == "file"
        and not (uri.netloc or uri.query or uri.fragment)
        and path.startswith("/")
        and not path.startswith("//")
        and "\\" not in path
    )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0], allow_abbrev=False)
    parser.add_argument("--bronze-warehouse", required=True)
    parser.add_argument("--silver-warehouse", required=True)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true", help="Inspect and preview only (default).")
    mode.add_argument("--apply", action="store_true", help="Execute only the explicitly selected operations.")
    parser.add_argument("--compact", action="store_true", help="Select compaction for streaming sinks.")
    parser.add_argument("--expire-snapshots", action="store_true", help="Select snapshot expiration.")
    parser.add_argument(
        "--exclusive-window-confirmed", action="store_true",
        help="Attest all readers and writers are stopped and all table files are on the local filesystem.",
    )
    parser.add_argument(
        "--recovery-verified", action="store_true",
        help="Attest a restorable copy of Iceberg table metadata and data has been verified.",
    )
    parser.add_argument("--bronze-retention-days", type=int, default=7)
    parser.add_argument("--silver-retention-days", type=int, default=30)
    parser.add_argument("--retain-last", type=int, default=5)
    parser.add_argument("--min-input-files", type=int, default=5)
    parser.add_argument("--target-file-size-bytes", type=int, default=268435456)
    args = parser.parse_args(argv)
    for name in (
        "bronze_retention_days", "silver_retention_days", "retain_last",
        "min_input_files", "target_file_size_bytes",
    ):
        if getattr(args, name) < 1:
            parser.error(f"--{name.replace('_', '-')} must be >= 1")
    if args.apply:
        if not (args.compact or args.expire_snapshots):
            parser.error("--apply requires --compact and/or --expire-snapshots")
        if not all(is_local_file_uri(uri) for uri in (args.bronze_warehouse, args.silver_warehouse)):
            parser.error("--apply is limited to explicit local file:/// warehouses; remote Hadoop is inspect-only")
        if not (args.exclusive_window_confirmed and args.recovery_verified):
            parser.error("--apply requires --exclusive-window-confirmed and --recovery-verified")
    return args


def log(message: str) -> None:
    print(f"[iceberg-maintenance] {message}", flush=True)


def non_main_refs(spark: SparkSession, name: str) -> list[dict]:
    # Iceberg 1.4.3 can remove even a registered ref by its max-ref-age policy.
    # Leave all non-main refs alone instead of guessing how long a reader runs.
    return [
        row.asDict() for row in spark.sql(
            f"SELECT name, type, snapshot_id FROM {name}.refs WHERE name <> 'main' ORDER BY name"
        ).collect()
    ]


def run_maintenance(spark: SparkSession, args: argparse.Namespace, now: datetime) -> None:
    if args.apply and not re.fullmatch(r"local(?:\[(?:\d+|\*)(?:,\d+)?\])?", spark.sparkContext.master):
        raise ValueError("--apply requires a local Spark master (for example local[*])")
    retention = {"bronze": args.bronze_retention_days, "silver": args.silver_retention_days}
    preview_all = not (args.compact or args.expire_snapshots)
    log("apply (exclusive offline window)" if args.apply else "dry run (no Iceberg writes)")

    def operation(sql: str) -> None:
        log(f"{'apply' if args.apply else 'preview only'}: {sql}")
        if args.apply:
            for row in spark.sql(sql).collect():
                log(f"result {row.asDict()}")

    for target in TARGETS:
        name = f"{target.catalog}.{target.table}"
        if not spark.catalog.tableExists(name):
            log(f"skip {name}: table not found in configured Hadoop catalog")
            continue
        snapshot_count = spark.sql(f"SELECT count(*) AS snapshot_count FROM {name}.snapshots").collect()[0][0]
        refs = non_main_refs(spark, name)
        log(f"inspect {name}: snapshots={snapshot_count} non_main_refs={refs}")

        compact = target.compact and (args.compact or preview_all)
        if compact:
            operation(rewrite_sql(target, args.min_input_files, args.target_file_size_bytes))
        if args.expire_snapshots or preview_all:
            if compact and args.apply and not refs:
                # Check for new pins after the rewrite; a pin already seen still blocks expiry.
                refs = non_main_refs(spark, name)
            if refs:
                log(f"skip expiration for {name}: registered non-main refs {refs}")
                continue
            cutoff = now - timedelta(days=retention[target.layer])
            operation(expire_sql(target, cutoff, args.retain_last))


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName("iceberg-maintenance")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    )
    for catalog, warehouse in ((BRONZE_CATALOG, args.bronze_warehouse), (SILVER_CATALOG, args.silver_warehouse)):
        prefix = f"spark.sql.catalog.{catalog}"
        builder = (
            builder.config(prefix, "org.apache.iceberg.spark.SparkCatalog")
            .config(f"{prefix}.type", "hadoop")
            .config(f"{prefix}.warehouse", warehouse)
            .config(f"{prefix}.cache-enabled", "false")
        )
        if args.apply:
            builder.config(f"{prefix}.io-impl", HADOOP_FILE_IO)
            builder.config(f"{prefix}.hadoop.fs.defaultFS", "file:///")
    spark = builder.getOrCreate()
    try:
        run_maintenance(spark, args, datetime.now(timezone.utc))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
