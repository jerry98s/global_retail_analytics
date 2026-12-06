"""Shared operational metadata collector (local DuckDB + cloud Redshift).

Writes to a separate metadata database/file — never into Gold schemas.
All write helpers are fail-open: exceptions are logged and swallowed so a
metadata outage cannot flip a successful business pipeline to failed.

Usage (CLI)::

    python scripts/common/metadata_observer.py init-local
    python scripts/common/metadata_observer.py start-run --backend local ...
    python scripts/common/metadata_observer.py finish-run --backend local ...
    python scripts/common/metadata_observer.py parse-dbt --backend local ...
    python scripts/common/metadata_observer.py collect-freshness --backend local ...
    python scripts/common/metadata_observer.py record-signals --backend local ...
    python scripts/common/metadata_observer.py seed-catalog --backend local
    python scripts/common/metadata_observer.py import-run-inputs --manifest <inputs.json>

Redshift credentials come from the environment: ``RS_HOST``, ``RS_USER``, and
either ``RS_PASSWORD`` or ``RS_SECRET_ARN`` (a Secrets Manager secret resolved
at runtime). Passwords are never accepted on argv, where `ps` and task logs
would expose them.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import sys
import time
import uuid
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Iterable, NamedTuple, Sequence

import yaml

log = logging.getLogger("metadata_observer")

COLLECTOR_VERSION = "1.0.0"
_REPO = Path(__file__).resolve().parents[2]
_REPO_CATALOG_DIR = _REPO / "metadata" / "catalog"
# On MWAA the observer runs from plugins/ without the repo; the deploy bundles
# the catalogs and the semantic-layer YAML beside it.
_BUNDLED_CATALOG_DIR = Path(__file__).resolve().parent / "metadata_catalog"
_DEFAULT_CATALOG_DIR = (
    _REPO_CATALOG_DIR if _REPO_CATALOG_DIR.is_dir() else _BUNDLED_CATALOG_DIR
)
_DEFAULT_SEMANTIC_DIR = (
    _REPO / "transformation" / "dbt_project" / "models" / "semantic"
    if _REPO_CATALOG_DIR.is_dir()
    else _BUNDLED_CATALOG_DIR / "semantic"
)
_DEFAULT_ANALYTICS_DUCKDB = (
    _REPO / "transformation" / "dbt_project" / "local_retail.duckdb"
)
_DEFAULT_METADATA_DUCKDB = (
    _REPO / "transformation" / "dbt_project" / "local_metadata.duckdb"
)

_DUCKDB_DDL = """
CREATE SCHEMA IF NOT EXISTS meta;

CREATE TABLE IF NOT EXISTS meta.layer_catalog (
    object_fqn VARCHAR NOT NULL PRIMARY KEY,
    object_type VARCHAR NOT NULL,
    platform_layer VARCHAR NOT NULL,
    domain VARCHAR,
    owner VARCHAR,
    grain VARCHAR,
    timestamp_column VARCHAR,
    freshness_sla_minutes INTEGER,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    collector_version VARCHAR
);

CREATE TABLE IF NOT EXISTS meta.metric_catalog (
    metric_name VARCHAR NOT NULL PRIMARY KEY,
    description VARCHAR,
    source_relation VARCHAR NOT NULL,
    expression VARCHAR NOT NULL,
    grain VARCHAR,
    unit VARCHAR,
    owner VARCHAR,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    collector_version VARCHAR
);

CREATE TABLE IF NOT EXISTS meta.pipeline_run (
    execution_id VARCHAR NOT NULL PRIMARY KEY,
    orchestrator_run_id VARCHAR,
    pipeline_name VARCHAR NOT NULL,
    environment VARCHAR NOT NULL,
    trigger_type VARCHAR,
    logical_date TIMESTAMP,
    started_at TIMESTAMP NOT NULL,
    ended_at TIMESTAMP,
    status VARCHAR NOT NULL,
    duration_seconds INTEGER,
    error_text VARCHAR,
    collector_version VARCHAR,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS meta.pipeline_run_input (
    execution_id VARCHAR NOT NULL,
    input_role VARCHAR NOT NULL,
    logical_run_id VARCHAR NOT NULL,
    logical_date TIMESTAMP NOT NULL,
    run_mode VARCHAR NOT NULL,
    replay_of_execution_id VARCHAR,
    dataset_fqn VARCHAR NOT NULL,
    dataset_identity VARCHAR NOT NULL,
    version_type VARCHAR NOT NULL,
    version_id VARCHAR,
    snapshot_committed_at TIMESTAMP,
    pinned_at TIMESTAMP NOT NULL,
    retention_until TIMESTAMP,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (execution_id, input_role)
);

CREATE TABLE IF NOT EXISTS meta.table_freshness (
    execution_id VARCHAR NOT NULL,
    schema_name VARCHAR NOT NULL,
    table_name VARCHAR NOT NULL,
    row_count BIGINT,
    max_event_ts TIMESTAMP,
    lag_minutes INTEGER,
    sla_status VARCHAR,
    measured_at TIMESTAMP NOT NULL,
    collector_version VARCHAR,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    freshness_basis VARCHAR,
    last_published_at TIMESTAMP,
    coverage_cutoff_at TIMESTAMP,
    PRIMARY KEY (execution_id, schema_name, table_name)
);
ALTER TABLE meta.table_freshness ADD COLUMN IF NOT EXISTS freshness_basis VARCHAR;
ALTER TABLE meta.table_freshness ADD COLUMN IF NOT EXISTS last_published_at TIMESTAMP;
ALTER TABLE meta.table_freshness ADD COLUMN IF NOT EXISTS coverage_cutoff_at TIMESTAMP;

CREATE TABLE IF NOT EXISTS meta.dq_check_result (
    execution_id VARCHAR NOT NULL,
    check_system VARCHAR NOT NULL,
    check_name VARCHAR NOT NULL,
    target_object VARCHAR,
    status VARCHAR NOT NULL,
    failed_count INTEGER,
    duration_seconds DOUBLE,
    detail_json VARCHAR,
    measured_at TIMESTAMP NOT NULL,
    collector_version VARCHAR,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (execution_id, check_system, check_name)
);

CREATE TABLE IF NOT EXISTS meta.pipeline_signal (
    execution_id VARCHAR NOT NULL,
    signal_name VARCHAR NOT NULL,
    signal_value DOUBLE,
    detail VARCHAR,
    measured_at TIMESTAMP NOT NULL,
    collector_version VARCHAR,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (execution_id, signal_name)
);
"""


def utc_now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def new_execution_id() -> str:
    return str(uuid.uuid4())


def fail_open(fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
    """Run ``fn``; log and return None on any exception."""
    try:
        return fn(*args, **kwargs)
    except Exception as exc:  # noqa: BLE001
        log.warning("metadata write failed (fail-open): %s", exc, exc_info=True)
        return None


def _clip(text: str | None, limit: int) -> str | None:
    if text is None:
        return None
    if len(text) <= limit:
        return text
    return text[: max(0, limit - 3)] + "..."


def _iso(ts: datetime | None) -> str | None:
    if ts is None:
        return None
    if ts.tzinfo is not None:
        ts = ts.astimezone(timezone.utc).replace(tzinfo=None)
    return ts.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


@dataclass(frozen=True)
class DqCheckResult:
    check_system: str
    check_name: str
    target_object: str | None
    status: str
    failed_count: int | None = None
    duration_seconds: float | None = None
    detail: dict[str, Any] | None = None


class MetadataWriter:
    """Minimal write API shared by DuckDB and Redshift adapters."""

    def ensure_schema(self) -> None:
        raise NotImplementedError

    def execute(self, sql: str, params: Sequence[Any] | None = None) -> None:
        raise NotImplementedError

    def fetchone(self, sql: str, params: Sequence[Any] | None = None) -> Any:
        raise NotImplementedError

    def fetchall(self, sql: str, params: Sequence[Any] | None = None) -> list[Any]:
        raise NotImplementedError

    def close(self) -> None:
        raise NotImplementedError


class DuckDBMetadataWriter(MetadataWriter):
    def __init__(self, path: Path) -> None:
        import duckdb

        path.parent.mkdir(parents=True, exist_ok=True)
        self.path = path
        self._con = duckdb.connect(str(path))

    def ensure_schema(self) -> None:
        self._con.execute(_DUCKDB_DDL)

    def execute(self, sql: str, params: Sequence[Any] | None = None) -> None:
        if params is None:
            self._con.execute(sql)
        else:
            self._con.execute(sql, list(params))

    def fetchone(self, sql: str, params: Sequence[Any] | None = None) -> Any:
        if params is None:
            return self._con.execute(sql).fetchone()
        return self._con.execute(sql, list(params)).fetchone()

    def fetchall(self, sql: str, params: Sequence[Any] | None = None) -> list[Any]:
        if params is None:
            return self._con.execute(sql).fetchall()
        return self._con.execute(sql, list(params)).fetchall()

    def close(self) -> None:
        self._con.close()


def _qmark_to_pyformat(sql: str) -> str:
    """Convert ``?`` placeholders to ``%s`` for redshift_connector / psycopg."""
    return sql.replace("%", "%%").replace("?", "%s")


class RedshiftMetadataWriter(MetadataWriter):
    def __init__(
        self,
        *,
        host: str,
        database: str,
        user: str,
        password: str,
        port: int = 5439,
    ) -> None:
        import redshift_connector

        self._conn = redshift_connector.connect(
            host=host,
            port=port,
            database=database,
            user=user,
            password=password,
        )
        self._conn.autocommit = True

    def ensure_schema(self) -> None:
        # Cloud schema is created by transformation/redshift/metadata DDL.
        # Only ensure meta schema exists for resilience, and add freshness
        # columns a table created before them lacks. Redshift has no
        # ADD COLUMN IF NOT EXISTS.
        with self._conn.cursor() as cur:
            cur.execute("CREATE SCHEMA IF NOT EXISTS meta")
        existing = {
            str(row[0])
            for row in self.fetchall(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = 'meta' AND table_name = 'table_freshness'"
            )
        }
        if not existing:
            return
        for name, redshift_type in FRESHNESS_COLUMNS:
            if name not in existing:
                self.execute(
                    f"ALTER TABLE meta.table_freshness ADD COLUMN {name} {redshift_type}"
                )

    def execute(self, sql: str, params: Sequence[Any] | None = None) -> None:
        with self._conn.cursor() as cur:
            if params is None:
                cur.execute(sql)
            else:
                cur.execute(_qmark_to_pyformat(sql), tuple(params))

    def fetchone(self, sql: str, params: Sequence[Any] | None = None) -> Any:
        with self._conn.cursor() as cur:
            if params is None:
                cur.execute(sql)
            else:
                cur.execute(_qmark_to_pyformat(sql), tuple(params))
            return cur.fetchone()

    def fetchall(self, sql: str, params: Sequence[Any] | None = None) -> list[Any]:
        with self._conn.cursor() as cur:
            if params is None:
                cur.execute(sql)
            else:
                cur.execute(_qmark_to_pyformat(sql), tuple(params))
            return list(cur.fetchall())

    def close(self) -> None:
        self._conn.close()


def fetch_secret_password(secret_id: str) -> str:
    """Read a Redshift password out of AWS Secrets Manager.

    Accepts either a bare password string or a JSON blob carrying a
    ``password`` key, so the same secret also serves RDS-style consumers.
    """
    import boto3

    raw = boto3.client("secretsmanager").get_secret_value(SecretId=secret_id)
    secret = raw.get("SecretString") or ""
    try:
        parsed = json.loads(secret)
    except (json.JSONDecodeError, TypeError):
        return secret
    if isinstance(parsed, dict):
        return str(parsed.get("password") or parsed.get("RS_PASSWORD") or secret)
    return secret


def resolve_rs_password() -> str:
    """Password from ``RS_PASSWORD``, else fetched via ``RS_SECRET_ARN``.

    Airflow tasks are handed the secret ARN rather than the password itself,
    so the plaintext never reaches a rendered template, a task log, or argv.
    """
    password = os.environ.get("RS_PASSWORD")
    if password:
        return password
    secret_id = os.environ.get("RS_SECRET_ARN")
    if not secret_id:
        raise RuntimeError(
            "No Redshift password available. Set RS_PASSWORD, or point "
            "RS_SECRET_ARN at a Secrets Manager secret this caller can read."
        )
    return fetch_secret_password(secret_id)


def open_writer(backend: str, args: argparse.Namespace) -> MetadataWriter:
    if backend == "local":
        path = Path(args.metadata_duckdb)
        writer = DuckDBMetadataWriter(path)
        writer.ensure_schema()
        return writer
    if backend == "redshift":
        writer = RedshiftMetadataWriter(
            host=args.rs_host or os.environ["RS_HOST"],
            database=args.rs_metadata_database
            or os.environ.get("RS_METADATA_DATABASE", "metadata"),
            user=args.rs_user or os.environ["RS_USER"],
            password=resolve_rs_password(),
            port=int(args.rs_port or os.environ.get("RS_PORT", "5439")),
        )
        writer.ensure_schema()
        return writer
    raise ValueError(f"Unknown backend: {backend}")


def open_analytics_reader(backend: str, args: argparse.Namespace) -> Any:
    """Return a connection with .execute/.fetchone-style usage for profiling."""
    if backend == "local":
        import duckdb

        path = Path(args.analytics_duckdb)
        if not path.is_file():
            raise FileNotFoundError(f"Analytics DuckDB not found: {path}")
        return duckdb.connect(str(path), read_only=True)

    import redshift_connector

    return redshift_connector.connect(
        host=args.rs_host or os.environ["RS_HOST"],
        port=int(args.rs_port or os.environ.get("RS_PORT", "5439")),
        database=args.rs_database or os.environ.get("RS_DATABASE", "dev"),
        user=args.rs_user or os.environ["RS_USER"],
        password=resolve_rs_password(),
    )


def _input_manifest_text(
    obj: dict[str, Any], key: str, *, nullable: bool = False
) -> str | None:
    if key not in obj:
        raise ValueError(f"Input manifest is missing {key}")
    value = obj[key]
    if value is None and nullable:
        return None
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"Input manifest {key} must be a nonempty string")
    return value


def _input_manifest_timestamp(
    obj: dict[str, Any], key: str, *, nullable: bool = False, allow_date: bool = False
) -> datetime | None:
    value = _input_manifest_text(obj, key, nullable=nullable)
    if value is None:
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(f"Input manifest {key} must be an ISO timestamp") from exc
    if allow_date and value == parsed.date().isoformat():
        return parsed
    if parsed.utcoffset() != timedelta(0):
        raise ValueError(f"Input manifest {key} must be a UTC timestamp")
    return parsed.replace(tzinfo=None)


def import_pipeline_run_inputs(writer: MetadataWriter, *, manifest_path: Path) -> int:
    """Project a local v1 attempt manifest into DuckDB, keeping first writes."""
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if not isinstance(manifest, dict) or type(manifest.get("schema_version")) is not int:
        raise ValueError("Input manifest requires integer schema_version 1")
    if manifest["schema_version"] != 1:
        raise ValueError(f"Unsupported input manifest schema_version {manifest['schema_version']}")
    inputs = manifest.get("inputs")
    if not isinstance(inputs, list):
        raise ValueError("Input manifest requires an inputs list")

    execution_id = _input_manifest_text(manifest, "execution_id")
    attempt = (
        _input_manifest_text(manifest, "logical_run_id"),
        _input_manifest_timestamp(manifest, "logical_date", allow_date=True),
        _input_manifest_text(manifest, "run_mode"),
        _input_manifest_text(manifest, "replay_of_execution_id", nullable=True),
    )
    by_role: dict[str | None, tuple[Any, ...]] = {}
    for row in inputs:
        if not isinstance(row, dict):
            raise ValueError("Input manifest rows must be objects")
        role = _input_manifest_text(row, "input_role")
        if role in by_role:
            raise ValueError(f"Duplicate input_role in input manifest: {role}")
        version_type = _input_manifest_text(row, "version_type")
        version_id = _input_manifest_text(row, "version_id", nullable=version_type == "ICEBERG_SNAPSHOT")
        by_role[role] = (
            *attempt,
            _input_manifest_text(row, "dataset_fqn"),
            _input_manifest_text(row, "dataset_identity"),
            version_type,
            version_id,
            _input_manifest_timestamp(row, "snapshot_committed_at", nullable=True),
            _input_manifest_timestamp(row, "pinned_at"),
            _input_manifest_timestamp(row, "retention_until", nullable=True),
        )

    # Validate all rows before writing. There is intentionally no dependency
    # on meta.pipeline_run: each metadata projection can be missing independently.
    columns = (
        "logical_run_id, logical_date, run_mode, replay_of_execution_id, dataset_fqn, "
        "dataset_identity, version_type, version_id, snapshot_committed_at, pinned_at, retention_until"
    )
    written = 0
    for role, values in by_role.items():
        inserted = writer.fetchone(
            f"""
            INSERT INTO meta.pipeline_run_input (execution_id, input_role, {columns})
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (execution_id, input_role) DO NOTHING
            RETURNING input_role
            """,
            (execution_id, role, *values),
        )
        if inserted is not None:
            written += 1
            continue
        existing = writer.fetchone(
            f"SELECT {columns} FROM meta.pipeline_run_input "
            "WHERE execution_id = ? AND input_role = ?",
            (execution_id, role),
        )
        if existing != values:
            log.warning(
                "Input projection conflicts for execution_id=%s input_role=%s; keeping existing row",
                execution_id,
                role,
            )
    return written


def _load_yaml(path: Path) -> dict[str, Any]:
    if not path.is_file():
        log.warning("catalog file missing: %s", path)
        return {}
    return yaml.safe_load(path.read_text(encoding="utf-8")) or {}


def load_layer_catalog(catalog_dir: Path = _DEFAULT_CATALOG_DIR) -> list[dict[str, Any]]:
    return list(_load_yaml(catalog_dir / "layer_catalog.yml").get("objects") or [])


# Columns meta.table_freshness gained after its first release, with their
# Redshift types. The DuckDB DDL above adds the same columns.
FRESHNESS_COLUMNS: tuple[tuple[str, str], ...] = (
    ("freshness_basis", "VARCHAR(16)"),
    ("last_published_at", "TIMESTAMP"),
    ("coverage_cutoff_at", "TIMESTAMP"),
)

FRESHNESS_BASES = ("event", "published", "cutoff")


class FreshnessTarget(NamedTuple):
    """One table to measure. The SLA is judged on the ``basis`` timestamp.

    event: latest business event (``timestamp_column``).
    published: latest committed release (``published_column``).
    cutoff: latest source time proven complete (``cutoff_column``).
    """

    schema: str
    table: str
    timestamp_column: str | None
    sla_minutes: int | None
    published_column: str | None = None
    cutoff_column: str | None = None
    basis: str = "event"


def freshness_targets(
    catalog_dir: Path = _DEFAULT_CATALOG_DIR,
) -> list[FreshnessTarget]:
    """Freshness targets for active catalog objects with an SLA."""
    targets = []
    for obj in load_layer_catalog(catalog_dir):
        sla = obj.get("freshness_sla_minutes")
        if sla is None or not obj.get("is_active", True):
            continue
        schema, table = obj["object_fqn"].split(".", 1)
        target = FreshnessTarget(
            schema,
            table,
            obj.get("timestamp_column"),
            int(sla),
            obj.get("published_column"),
            obj.get("cutoff_column"),
            obj.get("freshness_basis") or "event",
        )
        if target.basis not in FRESHNESS_BASES:
            raise ValueError(f"{obj['object_fqn']}: unknown freshness_basis {target.basis!r}")
        if _basis_column(target) is None:
            raise ValueError(
                f"{obj['object_fqn']}: freshness_basis {target.basis} has no column"
            )
        targets.append(target)
    return targets


def _basis_column(target: FreshnessTarget) -> str | None:
    return {
        "event": target.timestamp_column,
        "published": target.published_column,
        "cutoff": target.cutoff_column,
    }[target.basis]


_MODEL_REF = re.compile(r"ref\('([^']+)'\)")


def semantic_metric_rows(
    semantic_dir: Path,
    layer_objects: Sequence[dict[str, Any]],
) -> list[dict[str, Any]]:
    """meta.metric_catalog rows for the dbt semantic-layer metrics (ADR-013).

    The metric definitions live in models/semantic/*.yml; relation and grain
    come from layer_catalog.yml, so neither is restated here.
    """
    fqn_by_table = {o["object_fqn"].split(".", 1)[1]: o["object_fqn"] for o in layer_objects}
    grain_by_fqn = {o["object_fqn"]: o.get("grain") for o in layer_objects}

    measures: dict[str, tuple[str, str]] = {}
    semantic_models = _load_yaml(semantic_dir / "semantic_models.yml").get("semantic_models")
    for sm in semantic_models or []:
        if not sm.get("measures"):
            continue
        table = _MODEL_REF.fullmatch(sm["model"]).group(1)
        if table not in fqn_by_table:
            raise ValueError(
                f"semantic model {sm['name']} reads {table}, which layer_catalog.yml does not list"
            )
        for measure in sm["measures"]:
            sql = f"{measure['agg'].upper()}({measure.get('expr') or measure['name']})"
            measures[measure["name"]] = (fqn_by_table[table], sql)

    metrics = _load_yaml(semantic_dir / "metrics.yml").get("metrics") or []
    simple = {
        m["name"]: measures[m["type_params"]["measure"]]
        for m in metrics
        if m["type"] == "simple"
    }
    rows = []
    for met in metrics:
        params = met["type_params"]
        if met["type"] == "simple":
            relation, expression = simple[met["name"]]
        elif met["type"] == "ratio":
            relation, numerator = simple[params["numerator"]]
            den_relation, denominator = simple[params["denominator"]]
            if den_relation != relation:
                raise ValueError(f"ratio metric {met['name']} spans two relations")
            expression = (
                f"CAST({numerator} AS DOUBLE PRECISION) / NULLIF({denominator}, 0)"
            )
        else:
            raise ValueError(f"metric {met['name']}: unsupported type {met['type']}")
        rows.append(
            {
                "metric_name": met["name"],
                "description": met.get("description") or met.get("label"),
                "source_relation": relation,
                "expression": expression,
                "grain": grain_by_fqn.get(relation),
                "unit": None,
                "owner": "analytics-engineering",
                "is_active": True,
            }
        )
    return rows


def _delete_absent(writer: MetadataWriter, table: str, key: str, keep: Sequence[str]) -> None:
    placeholders = ", ".join("?" for _ in keep)
    writer.execute(f"DELETE FROM {table} WHERE {key} NOT IN ({placeholders})", tuple(keep))


def seed_catalogs(
    writer: MetadataWriter,
    catalog_dir: Path = _DEFAULT_CATALOG_DIR,
    semantic_dir: Path = _DEFAULT_SEMANTIC_DIR,
) -> None:
    """Replace meta.layer_catalog / meta.metric_catalog with the YAML definitions.

    Operational metrics come from metric_catalog.yml; analytics metrics come
    from the semantic layer. Rows no longer defined are removed, so every
    source file must be present before anything is written.
    """
    sources = [
        catalog_dir / "layer_catalog.yml",
        catalog_dir / "metric_catalog.yml",
        semantic_dir / "semantic_models.yml",
        semantic_dir / "metrics.yml",
    ]
    missing = [str(p) for p in sources if not p.is_file()]
    if missing:
        raise FileNotFoundError(f"catalog seed skipped; missing {missing}")
    now = _iso(utc_now())
    layer_objects = load_layer_catalog(catalog_dir)
    operational = _load_yaml(catalog_dir / "metric_catalog.yml").get("metrics") or []
    metrics = list(operational) + semantic_metric_rows(semantic_dir, layer_objects)
    names = [m["metric_name"] for m in metrics]
    if len(names) != len(set(names)):
        raise ValueError(f"duplicate metric names across catalogs: {sorted(names)}")

    for obj in layer_objects:
        fqn = obj["object_fqn"]
        writer.execute(
            "DELETE FROM meta.layer_catalog WHERE object_fqn = ?", (fqn,)
        )
        writer.execute(
            """
            INSERT INTO meta.layer_catalog (
                object_fqn, object_type, platform_layer, domain, owner, grain,
                timestamp_column, freshness_sla_minutes, is_active,
                created_at, updated_at, collector_version
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                fqn,
                obj["object_type"],
                obj["platform_layer"],
                obj.get("domain"),
                obj.get("owner"),
                obj.get("grain"),
                obj.get("timestamp_column"),
                obj.get("freshness_sla_minutes"),
                bool(obj.get("is_active", True)),
                now,
                now,
                COLLECTOR_VERSION,
            ),
        )
    if layer_objects:
        _delete_absent(
            writer, "meta.layer_catalog", "object_fqn", [o["object_fqn"] for o in layer_objects]
        )

    if metrics:
        for met in metrics:
            name = met["metric_name"]
            writer.execute(
                "DELETE FROM meta.metric_catalog WHERE metric_name = ?", (name,)
            )
            writer.execute(
                """
                INSERT INTO meta.metric_catalog (
                    metric_name, description, source_relation, expression, grain,
                    unit, owner, is_active, created_at, updated_at, collector_version
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    name,
                    met.get("description"),
                    met["source_relation"],
                    met["expression"],
                    met.get("grain"),
                    met.get("unit"),
                    met.get("owner"),
                    bool(met.get("is_active", True)),
                    now,
                    now,
                    COLLECTOR_VERSION,
                ),
            )
        _delete_absent(writer, "meta.metric_catalog", "metric_name", names)


def start_pipeline_run(
    writer: MetadataWriter,
    *,
    execution_id: str,
    pipeline_name: str,
    environment: str,
    trigger_type: str | None = None,
    orchestrator_run_id: str | None = None,
    logical_date: datetime | None = None,
) -> None:
    now = utc_now()
    writer.execute(
        "DELETE FROM meta.pipeline_run WHERE execution_id = ?", (execution_id,)
    )
    writer.execute(
        """
        INSERT INTO meta.pipeline_run (
            execution_id, orchestrator_run_id, pipeline_name, environment,
            trigger_type, logical_date, started_at, ended_at, status,
            duration_seconds, error_text, collector_version, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, NULL, 'RUNNING', NULL, NULL, ?, ?, ?)
        """,
        (
            execution_id,
            orchestrator_run_id,
            pipeline_name,
            environment,
            trigger_type,
            _iso(logical_date),
            _iso(now),
            COLLECTOR_VERSION,
            _iso(now),
            _iso(now),
        ),
    )


def finish_pipeline_run(
    writer: MetadataWriter,
    *,
    execution_id: str,
    status: str,
    error_text: str | None = None,
) -> None:
    now = utc_now()
    row = writer.fetchone(
        "SELECT started_at FROM meta.pipeline_run WHERE execution_id = ?",
        (execution_id,),
    )
    duration = None
    if row and row[0] is not None:
        started = row[0]
        if isinstance(started, str):
            started = datetime.fromisoformat(started.replace("Z", ""))
        if isinstance(started, datetime):
            duration = int((now - started.replace(tzinfo=None)).total_seconds())

    writer.execute(
        """
        UPDATE meta.pipeline_run
        SET ended_at = ?,
            status = ?,
            duration_seconds = ?,
            error_text = ?,
            updated_at = ?,
            collector_version = ?
        WHERE execution_id = ?
        """,
        (
            _iso(now),
            status,
            duration,
            _clip(error_text, 4000),
            _iso(now),
            COLLECTOR_VERSION,
            execution_id,
        ),
    )


def parse_dbt_run_results(path: Path) -> list[DqCheckResult]:
    """Parse dbt ``target/run_results.json`` into DQ rows (success and failure)."""
    if not path.is_file():
        raise FileNotFoundError(f"dbt run_results not found: {path}")
    payload = json.loads(path.read_text(encoding="utf-8"))
    results: list[DqCheckResult] = []
    for item in payload.get("results") or []:
        unique_id = str(item.get("unique_id") or item.get("name") or "unknown")
        status_raw = str(item.get("status") or "error").lower()
        if status_raw in {"pass", "success"}:
            status = "pass"
        elif status_raw in {"warn", "warning"}:
            status = "warn"
        elif status_raw in {"skipped", "skip"}:
            status = "skipped"
        else:
            status = "fail" if status_raw in {"fail", "error"} else status_raw

        timing = item.get("execution_time")
        failures = item.get("failures")
        if failures is None:
            failures = item.get("failed_rows")
        relation = None
        node = item.get("relation_name") or item.get("name")
        if node:
            relation = str(node)

        detail = {
            "unique_id": unique_id,
            "message": _clip(str(item.get("message") or ""), 500),
            "adapter_response": item.get("adapter_response"),
        }
        results.append(
            DqCheckResult(
                check_system="dbt",
                check_name=_clip(unique_id, 512) or unique_id,
                target_object=relation,
                status=status,
                failed_count=int(failures) if failures is not None else None,
                duration_seconds=float(timing) if timing is not None else None,
                detail=detail,
            )
        )
    return results


def record_dq_results(
    writer: MetadataWriter,
    *,
    execution_id: str,
    results: Iterable[DqCheckResult],
    measured_at: datetime | None = None,
) -> int:
    measured = _iso(measured_at or utc_now())
    count = 0
    for r in results:
        check_name = _clip(r.check_name, 512) or r.check_name
        writer.execute(
            """
            DELETE FROM meta.dq_check_result
            WHERE execution_id = ? AND check_system = ? AND check_name = ?
            """,
            (execution_id, r.check_system, check_name),
        )
        writer.execute(
            """
            INSERT INTO meta.dq_check_result (
                execution_id, check_system, check_name, target_object, status,
                failed_count, duration_seconds, detail_json, measured_at,
                collector_version, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                execution_id,
                r.check_system,
                check_name,
                _clip(r.target_object, 256),
                r.status,
                r.failed_count,
                r.duration_seconds,
                _clip(json.dumps(r.detail or {}, default=str), 8000),
                measured,
                COLLECTOR_VERSION,
                measured,
            ),
        )
        count += 1
    return count


def record_ge_suite_result(
    writer: MetadataWriter,
    *,
    execution_id: str,
    suite_name: str,
    success: bool,
    target_object: str | None = None,
    failed_count: int | None = None,
    duration_seconds: float | None = None,
    detail: dict[str, Any] | None = None,
) -> None:
    record_dq_results(
        writer,
        execution_id=execution_id,
        results=[
            DqCheckResult(
                check_system="ge",
                check_name=suite_name,
                target_object=target_object or suite_name,
                status="pass" if success else "fail",
                failed_count=failed_count,
                duration_seconds=duration_seconds,
                detail=detail,
            )
        ],
    )


def _reader_execute(conn: Any, sql: str) -> Any:
    """DuckDB connection vs redshift_connector cursor compatibility."""
    if hasattr(conn, "execute") and not hasattr(conn, "cursor"):
        return conn.execute(sql).fetchone()
    with conn.cursor() as cur:
        cur.execute(sql)
        return cur.fetchone()


def _as_loaded_through(value: Any, hour_value: int | None = None) -> datetime | None:
    """Latest point a table is loaded through.

    For hourly tables with both date_key and hour columns, the hour value
    determines the actual end of the loaded window.
    
    For daily tables or when hour is not provided, a date or YYYYMMDD key
    means the whole day is loaded (counts as end of that day).
    """
    if isinstance(value, datetime):
        return value.replace(tzinfo=None)
    if isinstance(value, date):
        base = datetime.combine(value, datetime.min.time())
        if hour_value is not None:
            return base + timedelta(hours=hour_value + 1)
        return base + timedelta(days=1)
    text = str(value).strip()
    if re.fullmatch(r"\d{8}", text):
        base = datetime.strptime(text, "%Y%m%d")
        if hour_value is not None:
            return base + timedelta(hours=hour_value + 1)
        return base + timedelta(days=1)
    if re.fullmatch(r"\d{10}", text):
        # YYYYMMDDHH exclusive hour key (closed_hour_exclusive): complete up to
        # the start of that hour.
        return datetime.strptime(text, "%Y%m%d%H")
    try:
        return datetime.fromisoformat(text.replace("Z", "")).replace(tzinfo=None)
    except ValueError:
        return None


def _infer_hour_column(ts_col: str) -> str | None:
    """Infer hour column name from timestamp column for hourly tables.
    
    Returns None for daily-grain tables.
    """
    if not ts_col or "date_key" not in ts_col:
        return None
    # snapshot_date_key -> snapshot_hour
    prefix = ts_col.replace("_date_key", "")
    return f"{prefix}_hour" if prefix else "snapshot_hour"


def _fetch_identity_counts(con: Any, dialect: str) -> dict[str, int]:
    """Counts of added, rekeyed and removed rows in int_identity_changes."""
    sql = "select change_type, count(*) from intermediate.int_identity_changes group by 1"
    if dialect == "duckdb":
        rows = con.execute(sql).fetchall()
    else:
        cur = con.cursor()
        try:
            cur.execute(sql)
            rows = cur.fetchall()
        finally:
            cur.close()
    return {str(change): int(count) for change, count in rows}


def _export_row_count(iceberg_dir: Path, name: str) -> int | None:
    """Rows in one local Spark consumer export, or None when it is absent.

    Cloud exports live on S3. This reader only counts a local manifest, so a
    cloud run records no quarantine rate until an S3 reader is added.
    """
    manifest = iceberg_dir / "consumer_current" / name / "manifest"
    if not manifest.is_file():
        return None
    marker = f"/consumer_current/{name}/"
    files: list[Path] = []
    for entry in json.loads(manifest.read_text(encoding="utf-8"))["entries"]:
        url = str(entry["url"]).replace("\\", "/")
        if marker not in url:
            return None
        files.append(manifest.parent / url.split(marker, 1)[1])
    if not files or any(not path.is_file() for path in files):
        return None
    import duckdb

    listed = ", ".join("'" + str(path).replace("'", "''") + "'" for path in files)
    con = duckdb.connect()
    try:
        return int(con.execute(f"select count(*) from read_parquet([{listed}])").fetchone()[0])
    finally:
        con.close()


def _replay_differences(first: dict[str, dict], second: dict[str, dict]) -> list[str]:
    """Fingerprint differences. Same comparison the local replay script uses."""
    differences = []
    for name in sorted(first.keys() | second.keys()):
        left, right = first.get(name), second.get(name)
        if left is None or right is None:
            differences.append(f"{name}: only in {'first' if right is None else 'second'} snapshot")
        elif left["columns"] != right["columns"]:
            differences.append(f"{name}: columns changed")
        elif left["rows"] != right["rows"]:
            differences.append(f"{name}: rows {left['rows']} -> {right['rows']}")
        elif left["hash"] != right["hash"]:
            differences.append(f"{name}: same {left['rows']} rows, different content")
    return differences


def _replay_result(replay_dir: Path) -> tuple[float, str] | None:
    first_path, second_path = replay_dir / "first.json", replay_dir / "second.json"
    if not first_path.is_file() or not second_path.is_file():
        return None
    first = json.loads(first_path.read_text(encoding="utf-8"))
    second = json.loads(second_path.read_text(encoding="utf-8"))
    differences = _replay_differences(first, second)
    if differences:
        return 0.0, f"{len(differences)} tables differ"
    return 1.0, f"{len(first)} tables matched"


def record_pipeline_signal(
    writer: MetadataWriter,
    *,
    execution_id: str,
    name: str,
    value: float,
    detail: str | None,
    measured_at: datetime | None = None,
) -> None:
    writer.execute(
        "DELETE FROM meta.pipeline_signal WHERE execution_id = ? AND signal_name = ?",
        (execution_id, name),
    )
    writer.execute(
        """
        INSERT INTO meta.pipeline_signal (
            execution_id, signal_name, signal_value, detail, measured_at, collector_version
        ) VALUES (?, ?, ?, ?, ?, ?)
        """,
        (execution_id, name, value, detail, _iso(measured_at or utc_now()), COLLECTOR_VERSION),
    )


def record_pipeline_signals(
    writer: MetadataWriter,
    *,
    execution_id: str,
    analytics_duckdb: Path,
    iceberg_dir: Path,
    replay_dir: Path,
    measured_at: datetime | None = None,
    identity_counts: dict[str, int] | None = None,
) -> int:
    """Record identity-change counts, the quarantine rate and the latest replay.

    Missing inputs are skipped. Pass ``identity_counts`` when the analytics
    warehouse is Redshift; otherwise a local DuckDB file is read when it
    exists. A metadata failure is the caller's concern. The CLI wraps this
    fail-open.
    """
    measured = measured_at or utc_now()
    signals: list[tuple[str, float, str | None]] = []
    counts = identity_counts
    if counts is None and analytics_duckdb.is_file():
        import duckdb

        con = duckdb.connect(str(analytics_duckdb), read_only=True)
        try:
            counts = _fetch_identity_counts(con, "duckdb")
        finally:
            con.close()
    if counts is not None:
        for change in ("added", "rekeyed", "removed"):
            signals.append((f"identity_changes_{change}", float(counts.get(change, 0)), None))

    events = _export_row_count(iceberg_dir, "clickstream_events")
    quarantined = _export_row_count(iceberg_dir, "clickstream_quarantine")
    if events is not None and quarantined is not None and events + quarantined > 0:
        signals.append((
            "quarantine_rate",
            quarantined / (events + quarantined),
            f"{quarantined} quarantined of {events + quarantined}",
        ))

    replay = _replay_result(replay_dir)
    if replay is not None:
        signals.append(("replay_match", replay[0], replay[1]))

    for name, value, detail in signals:
        record_pipeline_signal(
            writer, execution_id=execution_id, name=name, value=value, detail=detail, measured_at=measured,
        )
    return len(signals)


def _max_event_at(analytics_conn: Any, schema: str, table: str, ts_col: str) -> datetime | None:
    """Latest event time, using a companion ``*_hour`` column for date keys."""
    hour_col = _infer_hour_column(ts_col)
    if hour_col:
        try:
            row = _reader_execute(
                analytics_conn,
                f"SELECT MAX({ts_col}), MAX({hour_col}) FROM {schema}.{table} "
                f"WHERE {ts_col} = (SELECT MAX({ts_col}) FROM {schema}.{table})",
            )
            if row and row[0] is not None:
                hour = int(row[1]) if row[1] is not None else None
                return _as_loaded_through(row[0], hour)
        except Exception:  # noqa: BLE001
            # No hour column: fall back to the date alone.
            pass
    return _max_loaded_through(analytics_conn, schema, table, ts_col)


def _max_loaded_through(analytics_conn: Any, schema: str, table: str, col: str) -> datetime | None:
    row = _reader_execute(analytics_conn, f"SELECT MAX({col}) FROM {schema}.{table}")
    if row and row[0] is not None:
        return _as_loaded_through(row[0])
    return None


def collect_table_freshness(
    writer: MetadataWriter,
    analytics_conn: Any,
    *,
    execution_id: str,
    targets: Sequence[tuple[Any, ...]] | None = None,
    measured_at: datetime | None = None,
) -> int:
    """Write one meta.table_freshness row per target.

    Event, publication and coverage-cutoff times are recorded separately; the
    SLA is judged on the target's basis. A table can be valid and current with
    an old event time, for example inventory with no movements.
    """
    measured = measured_at or utc_now()
    measured_s = _iso(measured)
    written = 0
    if targets is None:
        targets = freshness_targets()
    for raw in targets:
        target = FreshnessTarget(*raw)
        schema, table, sla = target.schema, target.table, target.sla_minutes
        row_count: int | None = None
        max_ts: datetime | None = None
        published_at: datetime | None = None
        cutoff_at: datetime | None = None
        lag: int | None = None
        sla_status = "unknown"
        try:
            row = _reader_execute(
                analytics_conn, f"SELECT COUNT(*) FROM {schema}.{table}"
            )
            row_count = int(row[0]) if row and row[0] is not None else 0
            if target.timestamp_column:
                max_ts = _max_event_at(analytics_conn, schema, table, target.timestamp_column)
            if target.published_column:
                published_at = _max_loaded_through(
                    analytics_conn, schema, table, target.published_column
                )
            if target.cutoff_column:
                cutoff_at = _max_loaded_through(
                    analytics_conn, schema, table, target.cutoff_column
                )
            basis_at = {"event": max_ts, "published": published_at, "cutoff": cutoff_at}[
                target.basis
            ]
            if basis_at is not None:
                lag = int((measured - basis_at).total_seconds() / 60)
            if sla is None:
                sla_status = "ok" if row_count is not None else "unknown"
            elif lag is None:
                sla_status = "unknown"
            elif lag <= sla:
                sla_status = "ok"
            elif lag <= sla * 2:
                sla_status = "warn"
            else:
                sla_status = "breach"
        except Exception as exc:  # noqa: BLE001
            log.warning("freshness probe failed for %s.%s: %s", schema, table, exc)
            sla_status = "unknown"

        writer.execute(
            """
            DELETE FROM meta.table_freshness
            WHERE execution_id = ? AND schema_name = ? AND table_name = ?
            """,
            (execution_id, schema, table),
        )
        writer.execute(
            """
            INSERT INTO meta.table_freshness (
                execution_id, schema_name, table_name, row_count, max_event_ts,
                lag_minutes, sla_status, measured_at, collector_version, created_at,
                freshness_basis, last_published_at, coverage_cutoff_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                execution_id,
                schema,
                table,
                row_count,
                _iso(max_ts),
                lag,
                sla_status,
                measured_s,
                COLLECTOR_VERSION,
                measured_s,
                target.basis,
                _iso(published_at),
                _iso(cutoff_at),
            ),
        )
        written += 1
    return written


def freshness_breaches(writer: MetadataWriter, *, execution_id: str) -> list[str]:
    """``schema.table (lag N min)`` for every SLA breach measured in one run."""
    rows = writer.fetchall(
        """
        SELECT schema_name, table_name, lag_minutes
        FROM meta.table_freshness
        WHERE execution_id = ? AND sla_status = 'breach'
        ORDER BY schema_name, table_name
        """,
        (execution_id,),
    )
    return [f"{schema}.{table} (lag {lag} min)" for schema, table, lag in rows]


def record_reconciliation_results(
    writer: MetadataWriter,
    *,
    execution_id: str,
    deltas: dict[str, dict[str, Any]],
    warned: bool,
    blocked: Sequence[str] = (),
) -> int:
    """Per-mart rows: ``fail`` blocked publish, ``warn`` alerted or acknowledged shrink."""
    def status_of(key: str, item: dict[str, Any]) -> str:
        if key in blocked:
            return "fail"
        return "warn" if item.get("status") in ("WARN", "acknowledged") else "pass"

    results = [
        DqCheckResult(
            check_system="reconciliation",
            check_name=f"row_count:{key}",
            target_object=key,
            status=status_of(key, item),
            failed_count=0 if status_of(key, item) == "pass" else 1,
            detail=item,
        )
        for key, item in deltas.items()
    ]
    summary_status = "fail" if blocked else ("warn" if warned else "pass")
    results.append(
        DqCheckResult(
            check_system="reconciliation",
            check_name="row_count_reconciliation_summary",
            target_object="gold",
            status=summary_status,
            failed_count=0 if summary_status == "pass" else 1,
            detail={"warned": warned, "blocked": list(blocked), "mart_count": len(deltas)},
        )
    )
    return record_dq_results(writer, execution_id=execution_id, results=results)


def record_wap_publish(
    writer: MetadataWriter,
    *,
    execution_id: str,
    published: Sequence[str],
) -> int:
    """One ``wap_publish`` row per Gold table promoted to live."""
    return record_dq_results(
        writer,
        execution_id=execution_id,
        results=[
            DqCheckResult(
                check_system="wap_publish",
                check_name=f"publish:{fqn}",
                target_object=fqn,
                status="pass",
                failed_count=0,
            )
            for fqn in published
        ],
    )


def _with_retries(fn: Callable[[], Any], attempts: int = 3, delay: float = 0.5) -> Any:
    last: Exception | None = None
    for i in range(attempts):
        try:
            return fn()
        except Exception as exc:  # noqa: BLE001
            last = exc
            if i + 1 < attempts:
                time.sleep(delay * (i + 1))
    assert last is not None
    raise last


def _add_backend_args(p: argparse.ArgumentParser) -> None:
    p.add_argument(
        "--backend",
        choices=("local", "redshift"),
        default="local",
    )
    p.add_argument("--metadata-duckdb", type=Path, default=_DEFAULT_METADATA_DUCKDB)
    p.add_argument("--analytics-duckdb", type=Path, default=_DEFAULT_ANALYTICS_DUCKDB)
    p.add_argument("--catalog-dir", type=Path, default=_DEFAULT_CATALOG_DIR)
    p.add_argument("--rs-host", default=None)
    p.add_argument("--rs-port", default=None)
    p.add_argument("--rs-user", default=None)
    # Deliberately no --rs-password: a password on argv is readable via `ps`
    # and echoed into task logs. Use RS_PASSWORD or RS_SECRET_ARN instead.
    p.add_argument("--rs-database", default=None)
    p.add_argument("--rs-metadata-database", default=None)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    p_init = sub.add_parser("init-local", help="Create local metadata DuckDB schema")
    _add_backend_args(p_init)

    p_seed = sub.add_parser("seed-catalog", help="Upsert YAML catalogs")
    _add_backend_args(p_seed)

    p_inputs = sub.add_parser("import-run-inputs", help="Project a local v1 attempt inputs.json")
    p_inputs.add_argument("--backend", choices=("local",), default="local")
    p_inputs.add_argument("--metadata-duckdb", type=Path, default=_DEFAULT_METADATA_DUCKDB)
    p_inputs.add_argument("--manifest", type=Path, required=True)

    p_start = sub.add_parser("start-run", help="Insert RUNNING pipeline_run row")
    _add_backend_args(p_start)
    p_start.add_argument("--execution-id", required=True)
    p_start.add_argument("--pipeline", required=True)
    p_start.add_argument("--environment", default="local")
    p_start.add_argument("--trigger", default="manual")
    p_start.add_argument("--orchestrator-run-id", default=None)

    p_finish = sub.add_parser("finish-run", help="Finalize pipeline_run status")
    _add_backend_args(p_finish)
    p_finish.add_argument("--execution-id", required=True)
    p_finish.add_argument(
        "--status",
        required=True,
        choices=("SUCCESS", "FAILED", "SKIPPED"),
    )
    p_finish.add_argument("--error", default=None)

    p_dbt = sub.add_parser("parse-dbt", help="Parse dbt run_results.json into DQ rows")
    _add_backend_args(p_dbt)
    p_dbt.add_argument("--execution-id", required=True)
    p_dbt.add_argument(
        "--run-results",
        type=Path,
        default=_REPO / "transformation" / "dbt_project" / "target" / "run_results.json",
    )

    p_sig = sub.add_parser("record-signals", help="Record identity, quarantine and replay signals")
    _add_backend_args(p_sig)
    p_sig.add_argument("--execution-id", required=True)
    p_sig.add_argument("--iceberg-dir", type=Path, default=_REPO / ".local" / "iceberg")
    p_sig.add_argument("--replay-dir", type=Path, default=_REPO / ".local" / "replay")

    p_fresh = sub.add_parser("collect-freshness", help="Profile analytics tables")
    _add_backend_args(p_fresh)
    p_fresh.add_argument("--execution-id", required=True)

    p_ge = sub.add_parser("record-ge", help="Record one GE suite result")
    _add_backend_args(p_ge)
    p_ge.add_argument("--execution-id", required=True)
    p_ge.add_argument("--suite", required=True)
    p_ge.add_argument("--success", action="store_true")
    p_ge.add_argument("--failed-count", type=int, default=None)
    p_ge.add_argument("--target-object", default=None)

    p_new = sub.add_parser("new-id", help="Print a new execution UUID")
    _add_backend_args(p_new)

    return parser


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    args = build_parser().parse_args(argv)
    if args.command == "new-id":
        print(new_execution_id())
        return 0

    def _run() -> int:
        writer = open_writer(args.backend, args)
        try:
            if args.command == "init-local":
                writer.ensure_schema()
                seed_catalogs(writer, args.catalog_dir)
                print(f"Initialized metadata store: {args.metadata_duckdb}")
                return 0
            if args.command == "seed-catalog":
                seed_catalogs(writer, args.catalog_dir)
                print("Catalog seed complete")
                return 0
            if args.command == "import-run-inputs":
                n = import_pipeline_run_inputs(writer, manifest_path=args.manifest)
                print(f"Recorded {n} pipeline run input rows from {args.manifest}")
                return 0
            if args.command == "start-run":
                start_pipeline_run(
                    writer,
                    execution_id=args.execution_id,
                    pipeline_name=args.pipeline,
                    environment=args.environment,
                    trigger_type=args.trigger,
                    orchestrator_run_id=args.orchestrator_run_id,
                )
                print(f"Started pipeline_run {args.execution_id}")
                return 0
            if args.command == "finish-run":
                finish_pipeline_run(
                    writer,
                    execution_id=args.execution_id,
                    status=args.status,
                    error_text=args.error,
                )
                print(f"Finished pipeline_run {args.execution_id} status={args.status}")
                return 0
            if args.command == "parse-dbt":
                results = parse_dbt_run_results(args.run_results)
                n = record_dq_results(
                    writer, execution_id=args.execution_id, results=results
                )
                print(f"Recorded {n} dbt DQ rows from {args.run_results}")
                return 0
            if args.command == "record-signals":
                counts = None
                if args.backend != "local":
                    analytics = open_analytics_reader(args.backend, args)
                    try:
                        counts = _fetch_identity_counts(analytics, args.backend)
                    finally:
                        analytics.close()
                n = record_pipeline_signals(
                    writer,
                    execution_id=args.execution_id,
                    analytics_duckdb=args.analytics_duckdb,
                    iceberg_dir=args.iceberg_dir,
                    replay_dir=args.replay_dir,
                    identity_counts=counts,
                )
                print(f"Recorded {n} pipeline signals")
                return 0
            if args.command == "collect-freshness":
                analytics = open_analytics_reader(args.backend, args)
                try:
                    n = collect_table_freshness(
                        writer,
                        analytics,
                        execution_id=args.execution_id,
                        targets=freshness_targets(args.catalog_dir),
                    )
                finally:
                    analytics.close()
                print(f"Recorded {n} freshness rows")
                return 0
            if args.command == "record-ge":
                record_ge_suite_result(
                    writer,
                    execution_id=args.execution_id,
                    suite_name=args.suite,
                    success=bool(args.success),
                    failed_count=args.failed_count,
                    target_object=args.target_object,
                )
                print(f"Recorded GE suite {args.suite}")
                return 0
            raise SystemExit(f"Unhandled command {args.command}")
        finally:
            writer.close()

    # CLI always fail-open for write commands except new-id (already returned).
    try:
        return _with_retries(_run)
    except Exception as exc:  # noqa: BLE001
        log.warning("metadata CLI failed (fail-open exit 0): %s", exc, exc_info=True)
        print(f"WARNING: metadata observer failed (ignored): {exc}", file=sys.stderr)
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
