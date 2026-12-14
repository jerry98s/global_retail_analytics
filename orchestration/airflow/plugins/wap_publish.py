"""Write-Audit-Publish helper for Gold marts (ADR-009).

Three phases, one per Airflow task:

1. **Clone** — ``clone_live_to_pending`` copies each live Gold table into its
   ``*_pending`` twin.
2. **Write + audit** — dbt runs with ``wap_phase='pending'`` so models build into
   the pending clones; dbt tests and Great Expectations validate them there.
3. **Publish** — ``publish_gold`` replaces each live table's rows with the
   audited pending rows. A failing audit never touches live, so consumers keep
   reading the last good publish.

Why the clone phase exists
--------------------------
Gold marts are ``incremental``. dbt's ``is_incremental()`` is false whenever the
target relation does not exist, so a pending schema that starts empty would make
every model take its full-refresh branch. For facts that is merely wasteful
(Bronze can be replayed), but ``marketing.dim_product`` is an SCD2 accumulator
whose history exists *only in the table itself* — a full-refresh branch rebuilds
it as current-only rows and **the version history is destroyed on publish**.

Cloning live into pending first means the pending relation exists and already
holds prior state, so ``is_incremental()`` is true and ``{{ this }}`` is correct
for every model. Live remains the source of truth for accumulated state; pending
is ephemeral and is re-cloned every run, so a failed audit is discarded rather
than carried forward into the next build.

Cost: on Redshift the clone is a real copy (there is no zero-copy clone), so each
run rewrites the Gold tables once. Acceptable at this project's volumes; a
Snowflake/Iceberg deployment would use zero-copy clones or branches instead.

Clone strategy per table (Redshift)::

    DROP TABLE IF EXISTS live_pending.table;
    CREATE TABLE live_pending.table (LIKE live.table);  -- copies DISTKEY/SORTKEY
    INSERT INTO live_pending.table SELECT * FROM live.table;

``CREATE TABLE ... LIKE`` is what preserves the distribution and sort keys
defined in ``transformation/redshift/ddl/``; a plain CTAS would silently drop
them.

Publish strategy, one transaction for the whole DAG-owned set::

    -- preflight: every pending table exists and holds every live column
    ALTER TABLE live.table ADD COLUMN c type;            -- pending-only columns
    DELETE FROM live.table;                              -- live exists
    CREATE TABLE live.table (LIKE live_pending.table);   -- first publish only
    INSERT INTO live.table (cols) SELECT cols FROM live_pending.table;
    -- ...repeat for every owned table, then COMMIT once...

Redshift has no ``ALTER TABLE ... SET SCHEMA``, and ``ALTER TABLE APPEND``
cannot run inside a transaction block, so a cross-schema pointer swap cannot
publish the set atomically. Delete + insert keeps the live table's OID, grants,
owner and DIST/SORT keys; readers see the previous publish until COMMIT. The
cost is one copy of each owned table per publish. Pending copies are dropped
in a follow-up transaction so a drop failure cannot undo the publish.
The live transaction also appends its receipt to
``control.dataset_publication_history``. A retry resolves its receipt before
looking for pending tables and never touches pending state.

Columns follow the models' ``on_schema_change='append_new_columns'``: a column
only pending has is added to live (``ALTER TABLE ... ADD COLUMN``, nullable)
inside the same publish transaction, so an additive model change publishes in
one step. A live column missing from pending (dropped or renamed) aborts the
publish before any write: that live DDL must be migrated deliberately.

Each owning DAG also sets ``max_active_runs=1`` so a second run cannot drop
and reclone ``*_pending`` while the first run is still building or publishing.

Dependent views stay late-binding (``+bind: false`` in ``dbt_project.yml`` and
``WITH NO SCHEMA BINDING`` on the serving views) so a deliberate live DDL
migration can drop and recreate a table without dropping its views.

Table ownership
---------------
Each Gold table has exactly one owning DAG. ``marketing.dim_product`` belongs to
``catalog_daily_product_scd2_refresh`` alone — the warehouse DAG reads it from
the live schema via the ``wap_live_ref`` dbt macro instead of rebuilding it, so
the two DAGs can never write the same pending table concurrently.

Finance exclusively owns sales rows and amounts. The shared publish
transaction aligns the live sales customer-key enrichment with the committed
Marketing graph when loyalty mappings or Finance sales change. That
alignment does not replace the Finance release or modify its measures.

Reference dims ``finance.dim_date`` / ``finance.dim_store`` are excluded
entirely: they are stable seed data, not dbt-built marts. ``customer_360_view``
and ``serving.*`` are views over live Gold, refreshed after publish.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import uuid
from typing import Any

log = logging.getLogger(__name__)

CUSTOMER_360_CONTROL = ("control", "customer_360_publication")

# (live schema, table) — every entry is cloned from and published to "<schema>_pending".
WAP_TABLES: list[tuple[str, str]] = [
    ("finance", "fact_sales"),
    ("finance", "fact_returns"),
    ("finance", "loyalty_purchase_daily"),
    ("finance", "loyalty_refunds_daily"),
    ("control", "pos_financial_publication"),
    ("finance", "fact_inventory_snapshot"),
    ("control", "inventory_publication"),
    ("marketing", "dim_customer"),
    ("marketing", "dim_product"),
    ("marketing", "fact_customer_session"),
    ("marketing", "identity_graph"),
    CUSTOMER_360_CONTROL,
    ("summary", "sales_daily_store"),
    ("summary", "inventory_daily_product_store"),
    ("summary", "inventory_position_daily"),
    ("summary", "sessions_daily_platform"),
    ("summary", "consent_identity_daily"),
    ("summary", "customer_segments"),
]

# Per-DAG subsets. These are disjoint by design — see "Table ownership" above.
# Each DAG clones, builds, audits, and publishes exactly its own tables.
FINANCE_INVENTORY_TABLES: list[tuple[str, str]] = [
    ("finance", "fact_inventory_snapshot"),
    ("control", "inventory_publication"),
    ("summary", "inventory_daily_product_store"),
    ("summary", "inventory_position_daily"),
]

FINANCE_SUMMARY_TABLES: list[tuple[str, str]] = [
    ("finance", "fact_sales"),
    ("finance", "fact_returns"),
    ("finance", "loyalty_purchase_daily"),
    ("finance", "loyalty_refunds_daily"),
    ("control", "pos_financial_publication"),
    ("summary", "sales_daily_store"),
    *FINANCE_INVENTORY_TABLES,
]

MARKETING_TABLES: list[tuple[str, str]] = [
    ("marketing", "dim_customer"),
    ("marketing", "fact_customer_session"),
    ("marketing", "identity_graph"),
    CUSTOMER_360_CONTROL,
    ("summary", "sessions_daily_platform"),
    ("summary", "consent_identity_daily"),
    ("summary", "customer_segments"),
]

DIM_PRODUCT_TABLES: list[tuple[str, str]] = [
    ("marketing", "dim_product"),
]

WAP_SCOPES: dict[str, list[tuple[str, str]]] = {
    "finance": FINANCE_SUMMARY_TABLES,
    "marketing": MARKETING_TABLES,
    "catalog": DIM_PRODUCT_TABLES,
}

_HISTORY_TABLE = "dataset_publication_history"
_HISTORY = f"control.{_HISTORY_TABLE}"
# Only controls in the actual publish set contribute provenance. In particular,
# a POS-only publication must not misattribute the last live inventory release.
_CONTROL_PROVENANCE = {
    ("control", "pos_financial_publication"): (
        "finance_release_id", "source_delivery_id", "coverage_through_date_key",
    ),
    ("control", "inventory_publication"): (
        "inventory_run_id", "bronze_snapshot_id", "closed_hour_exclusive",
        "coverage_status", "incomplete_partitions",
    ),
    CUSTOMER_360_CONTROL: ("spark_execution_id", "consumed_finance_release_id"),
}
_PROVENANCE_COLUMNS = tuple(column for columns in _CONTROL_PROVENANCE.values() for column in columns)
_ADDITIVE_HISTORY_COLUMNS = {
    "spark_execution_id": "VARCHAR(256)",
    "consumed_finance_release_id": "VARCHAR(64)",
}
_RECEIPT_COLUMNS = (
    "scope", "execution_id", "idempotency_key", "publication_id",
    "prior_publication_id", "publication_sequence", "published_at", "published_tables",
    *_PROVENANCE_COLUMNS,
)
_HISTORY_DDL = f"""
    CREATE TABLE IF NOT EXISTS {_HISTORY} (
        scope VARCHAR(64) NOT NULL,
        execution_id VARCHAR(512) NOT NULL,
        idempotency_key VARCHAR(512) NOT NULL,
        publication_id VARCHAR(36) NOT NULL PRIMARY KEY,
        prior_publication_id VARCHAR(36),
        publication_sequence BIGINT NOT NULL,
        published_at TIMESTAMP NOT NULL,
        published_tables VARCHAR(65535) NOT NULL,
        finance_release_id VARCHAR(64),
        source_delivery_id VARCHAR(128),
        coverage_through_date_key INTEGER,
        inventory_run_id VARCHAR(256),
        bronze_snapshot_id BIGINT,
        closed_hour_exclusive INTEGER,
        coverage_status VARCHAR(32),
        incomplete_partitions INTEGER,
        spark_execution_id VARCHAR(256),
        consumed_finance_release_id VARCHAR(64),
        UNIQUE (scope, idempotency_key),
        UNIQUE (scope, publication_sequence)
    )
"""


def _pending_schema(schema: str) -> str:
    return f"{schema}_pending"


def build_redshift_clone_statements(tables: list[tuple[str, str]]) -> list[str]:
    """SQL statements cloning live tables into their pending twins (Redshift).

    ``CREATE TABLE ... LIKE`` copies column definitions plus DISTKEY/SORTKEY, so
    the publish swap preserves the tuning declared in the hand-written DDL.
    """
    statements: list[str] = []
    for schema, table in tables:
        pending_fqn = f"{_pending_schema(schema)}.{table}"
        live_fqn = f"{schema}.{table}"
        statements.extend(
            [
                f"DROP TABLE IF EXISTS {pending_fqn}",
                f"CREATE TABLE {pending_fqn} (LIKE {live_fqn})",
                f"INSERT INTO {pending_fqn} SELECT * FROM {live_fqn}",
            ]
        )
    return statements


def build_publish_statements(
    schema: str,
    table: str,
    columns: list[str],
    *,
    live_exists: bool,
    dialect: str = "redshift",
    add_columns: list[tuple[str, str]] | None = None,
) -> list[str]:
    """Statements replacing one live table's rows with its pending rows.

    ``add_columns`` are (name, type) pairs only pending has; they are added to
    live first. The caller runs every owned table's statements inside one
    transaction.
    """
    live_fqn = f"{schema}.{table}"
    pending_fqn = f"{_pending_schema(schema)}.{table}"
    cols = ", ".join(columns)
    if live_exists:
        create = [
            *(f"ALTER TABLE {live_fqn} ADD COLUMN {name} {sql_type}" for name, sql_type in add_columns or []),
            f"DELETE FROM {live_fqn}",
        ]
    elif dialect == "duckdb":
        create = [f"CREATE TABLE {live_fqn} AS SELECT * FROM {pending_fqn} WHERE 1 = 0"]
    else:
        create = [f"CREATE TABLE {live_fqn} (LIKE {pending_fqn})"]
    return [*create, f"INSERT INTO {live_fqn} ({cols}) SELECT {cols} FROM {pending_fqn}"]


def _query(conn: Any, sql: str, params: tuple[Any, ...], dialect: str) -> list[tuple[Any, ...]]:
    if dialect == "duckdb":
        return conn.execute(sql.replace("%s", "?"), list(params)).fetchall()
    cur = conn.cursor()
    try:
        cur.execute(sql, params)
        return list(cur.fetchall())
    finally:
        cur.close()


def _table_exists(conn: Any, schema: str, table: str, dialect: str) -> bool:
    rows = _query(
        conn,
        "SELECT COUNT(*) FROM information_schema.tables "
        "WHERE table_schema = %s AND table_name = %s",
        (schema, table),
        dialect,
    )
    return bool(rows and int(rows[0][0]) > 0)


def _columns(conn: Any, schema: str, table: str, dialect: str) -> list[str]:
    rows = _query(
        conn,
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position",
        (schema, table),
        dialect,
    )
    return [str(r[0]) for r in rows]


def _column_types(conn: Any, schema: str, table: str, dialect: str) -> dict[str, str]:
    """Column name -> SQL type usable in ``ALTER TABLE ... ADD COLUMN``."""
    rows = _query(
        conn,
        "SELECT column_name, data_type, character_maximum_length, numeric_precision, "
        "numeric_scale FROM information_schema.columns "
        "WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position",
        (schema, table),
        dialect,
    )
    types: dict[str, str] = {}
    for name, data_type, char_len, precision, scale in rows:
        sql_type = str(data_type)
        if dialect != "duckdb":
            if sql_type in ("character varying", "character") and char_len:
                sql_type = f"{'varchar' if sql_type == 'character varying' else 'char'}({char_len})"
            elif sql_type == "numeric" and precision is not None:
                sql_type = f"numeric({precision},{scale or 0})"
        types[str(name)] = sql_type
    return types


def _exec(conn: Any, sql: str, dialect: str, params: tuple[Any, ...] = ()) -> None:
    if dialect == "duckdb":
        conn.execute(sql.replace("%s", "?"), list(params))
    else:
        cur = conn.cursor()
        try:
            if params:
                cur.execute(sql, params)
            else:
                cur.execute(sql)
        finally:
            cur.close()


def _begin(conn: Any, dialect: str) -> None:
    # redshift_connector is DB-API with autocommit off: a transaction is already
    # open, and an explicit BEGIN would nest. Commit/rollback go through the
    # connection so nothing is left uncommitted when the connection closes.
    if dialect == "duckdb":
        _exec(conn, "BEGIN TRANSACTION", dialect)


def _commit(conn: Any, dialect: str) -> None:
    if dialect == "duckdb":
        _exec(conn, "COMMIT", dialect)
    else:
        conn.commit()


def _rollback(conn: Any, dialect: str) -> None:
    if dialect == "duckdb":
        _exec(conn, "ROLLBACK", dialect)
    else:
        conn.rollback()


def _rollback_after_error(conn: Any, dialect: str) -> None:
    # A connection loss during COMMIT may mean the server already committed.
    # Preserve the original error so the caller can retry with the same key.
    try:
        _rollback(conn, dialect)
    except Exception:  # noqa: BLE001
        log.warning("WAP could not roll back failed transaction", exc_info=True)


def clone_live_to_pending(
    conn: Any,
    tables: list[tuple[str, str]],
    *,
    dialect: str = "redshift",
) -> dict[str, Any]:
    """Copy live Gold tables into their pending twins before a dbt pending build.

    Gives dbt an existing pending relation holding prior state, so incremental
    models take their incremental branch and SCD2 history survives (see module
    docstring). Any stale pending table from an aborted run is dropped first, so
    a failed audit is never carried into the next build.

    A live table that does not exist yet (first-ever run on a fresh environment)
    is skipped: pending stays absent and dbt performs its initial load.
    """
    cloned: list[str] = []
    skipped: list[str] = []
    for schema, table in tables:
        pending = _pending_schema(schema)
        pending_fqn = f"{pending}.{table}"
        live_fqn = f"{schema}.{table}"

        _exec(conn, f"CREATE SCHEMA IF NOT EXISTS {pending}", dialect)

        live_exists = _table_exists(conn, schema, table, dialect)

        _begin(conn, dialect)
        try:
            _exec(conn, f"DROP TABLE IF EXISTS {pending_fqn}", dialect)
            if live_exists:
                if dialect == "duckdb":
                    _exec(
                        conn,
                        f"CREATE TABLE {pending_fqn} AS SELECT * FROM {live_fqn}",
                        dialect,
                    )
                else:
                    # LIKE (not CTAS) so DISTKEY/SORTKEY survive the later swap.
                    _exec(conn, f"CREATE TABLE {pending_fqn} (LIKE {live_fqn})", dialect)
                    _exec(
                        conn,
                        f"INSERT INTO {pending_fqn} SELECT * FROM {live_fqn}",
                        dialect,
                    )
                cloned.append(live_fqn)
            else:
                skipped.append(live_fqn)
            _commit(conn, dialect)
        except Exception:
            _rollback(conn, dialect)
            raise

        log.info("WAP clone %s -> %s (live existed: %s)", live_fqn, pending_fqn, live_exists)

    return {"cloned": cloned, "skipped": skipped, "count": len(cloned)}


def _publication_scope(tables: set[tuple[str, str]]) -> str:
    for scope, owned in WAP_SCOPES.items():
        if tables == set(owned):
            return scope
    if tables == set(FINANCE_SUMMARY_TABLES) - set(FINANCE_INVENTORY_TABLES):
        return "finance"
    if tables == set(WAP_TABLES):
        return "all"
    # Preserve direct callers publishing ad-hoc sets without linking unrelated
    # releases under a single generic scope.
    digest = hashlib.sha256(json.dumps(sorted(tables)).encode()).hexdigest()[:32]
    return f"custom:{digest}"


def _validate_id(name: str, value: str, limit: int) -> None:
    if not isinstance(value, str) or not value.strip() or "\0" in value or len(value.encode()) > limit:
        raise ValueError(f"{name} must be a nonblank string of at most {limit} UTF-8 bytes")


def _ensure_history(conn: Any, dialect: str) -> None:
    if not _table_exists(conn, "control", _HISTORY_TABLE, dialect):
        if not _query(
            conn, "SELECT 1 FROM information_schema.schemata WHERE schema_name = %s",
            ("control",), dialect,
        ):
            _exec(conn, "CREATE SCHEMA IF NOT EXISTS control", dialect)
        _exec(conn, _HISTORY_DDL, dialect)


def _upgrade_history(conn: Any, dialect: str) -> None:
    columns = _columns(conn, "control", _HISTORY_TABLE, dialect)
    for column, sql_type in _ADDITIVE_HISTORY_COLUMNS.items():
        if column not in columns:
            _exec(conn, f"ALTER TABLE {_HISTORY} ADD COLUMN {column} {sql_type}", dialect)


def _read_receipt(
    conn: Any, scope: str, key: str, dialect: str, *, legacy_columns: set[str] | None = None,
) -> dict[str, Any] | None:
    selected = [
        f"CAST(NULL AS {_ADDITIVE_HISTORY_COLUMNS[column]}) AS {column}"
        if legacy_columns and column in legacy_columns else column
        for column in _RECEIPT_COLUMNS
    ]
    rows = _query(
        conn,
        f"SELECT {', '.join(selected)} FROM {_HISTORY} "
        "WHERE scope = %s AND idempotency_key = %s LIMIT 2",
        (scope, key),
        dialect,
    )
    if not rows:
        return None
    if len(rows) != 1:
        raise RuntimeError(f"WAP publication history has duplicate receipts for scope {scope!r}")
    receipt = dict(zip(_RECEIPT_COLUMNS, rows[0], strict=True))
    receipt["published_at"] = receipt["published_at"].isoformat()
    published = json.loads(receipt.pop("published_tables"))
    return {**receipt, "published": published, "count": len(published)}


def get_committed_publication(
    conn: Any, scope: str, idempotency_key: str, *, dialect: str = "redshift",
) -> dict[str, Any] | None:
    """Look up a durable receipt without touching pending tables or creating history.

    A Redshift caller owns the read transaction; use a fresh connection for
    each lookup or end the transaction before polling again.
    """
    _validate_id("scope", scope, 64)
    _validate_id("idempotency_key", idempotency_key, 512)
    if not _table_exists(conn, "control", _HISTORY_TABLE, dialect):
        return None
    legacy_columns = _ADDITIVE_HISTORY_COLUMNS.keys() - set(_columns(conn, "control", _HISTORY_TABLE, dialect))
    return _read_receipt(conn, scope, idempotency_key, dialect, legacy_columns=legacy_columns)


def _verify_audited_counts(
    conn: Any,
    tables: list[tuple[str, str]],
    scope: str,
    audit_result: dict[str, Any],
    dialect: str,
) -> None:
    deltas = audit_result.get("deltas")
    if (
        audit_result.get("scope") != scope
        or audit_result.get("blocked") != []
        or not isinstance(deltas, dict)
        or deltas.keys() != {f"{schema}.{table}" for schema, table in tables}
    ):
        raise RuntimeError("WAP publish aborted: row-count audit did not pass for the exact publication set")
    for schema, table in tables:
        live_fqn = f"{schema}.{table}"
        delta = deltas[live_fqn]
        expected = delta.get("current") if isinstance(delta, dict) else None
        if type(expected) is not int or expected < 0:
            raise RuntimeError(f"WAP publish aborted: invalid audited row count for {live_fqn}")
        count = _query(conn, f"SELECT COUNT(*) FROM {_pending_schema(schema)}.{table}", (), dialect)[0][0]
        if count != expected:
            raise RuntimeError(
                f"WAP publish aborted: {live_fqn} has {count} pending rows; audit counted {expected}"
            )


def _live_provenance(
    conn: Any, published_columns: dict[tuple[str, str], list[str]], dialect: str,
) -> dict[str, Any]:
    provenance: dict[str, Any] = dict.fromkeys(_PROVENANCE_COLUMNS)
    for (schema, table), fields in _CONTROL_PROVENANCE.items():
        if (schema, table) not in published_columns:
            continue
        available = [field for field in fields if field in published_columns[(schema, table)]]
        # Older control tables may not yet have every provenance column.
        rows = _query(conn, f"SELECT {', '.join(available) or '1'} FROM {schema}.{table} LIMIT 2", (), dialect)
        if len(rows) != 1:
            raise RuntimeError(f"WAP publish aborted: {schema}.{table} must have exactly one row")
        if available:
            provenance.update(zip(available, rows[0], strict=True))
    return provenance


def _verify_customer_360_candidate(
    conn: Any,
    columns: dict[tuple[str, str], list[str]],
    expected_spark_execution_id: str | None,
    allow_untracked_spark: bool,
    dialect: str,
) -> None:
    if CUSTOMER_360_CONTROL not in columns:
        if expected_spark_execution_id is not None:
            raise RuntimeError("WAP publish aborted: missing Customer 360 candidate control")
        return
    fields = _CONTROL_PROVENANCE[CUSTOMER_360_CONTROL]
    required = {*fields, "published_at"}
    if not required.issubset(columns[CUSTOMER_360_CONTROL]):
        raise RuntimeError("WAP publish aborted: Customer 360 candidate control is missing lineage columns")
    rows = _query(
        conn,
        f"SELECT {', '.join(fields)}, published_at FROM control_pending.customer_360_publication LIMIT 2",
        (),
        dialect,
    )
    if len(rows) != 1 or rows[0][2] is not None:
        raise RuntimeError("WAP publish aborted: Customer 360 candidate control must be one fresh, unstamped row")
    spark_execution_id, finance_release_id, _ = rows[0]
    if spark_execution_id is not None or not allow_untracked_spark:
        _validate_id("Customer 360 Spark execution ID", spark_execution_id, 256)
    if expected_spark_execution_id is not None and spark_execution_id != expected_spark_execution_id:
        raise RuntimeError("WAP publish aborted: Customer 360 candidate does not match the pinned Spark attempt")
    if finance_release_id is not None:
        _validate_id("Customer 360 consumed Finance release ID", finance_release_id, 64)
    if "finance_release_id" not in columns.get(("marketing", "dim_customer"), []):
        raise RuntimeError("WAP publish aborted: Customer 360 candidate is missing dim_customer Finance lineage")
    predicate = "finance_release_id IS NOT NULL"
    params = ()
    if finance_release_id is not None:
        predicate = "finance_release_id <> %s OR finance_release_id IS NULL"
        params = (finance_release_id,)
    if _query(conn, f"SELECT 1 FROM marketing_pending.dim_customer WHERE {predicate} LIMIT 1", params, dialect):
        raise RuntimeError("WAP publish aborted: Customer 360 dim_customer has mixed or mismatched Finance lineage")


def _loyalty_mapping_changed(conn: Any, dialect: str) -> bool:
    # Install/upgrade reconciles all existing POS keys once. Afterwards, an
    # hourly graph with no loyalty changes does not scan historical sales.
    if not _table_exists(conn, "control", "customer_360_publication", dialect):
        return True
    return bool(_query(conn, """
        WITH old_mapping AS (
            SELECT identifier_value, customer_key FROM marketing.identity_graph WHERE identifier_type = 'loyalty_id'
        ), new_mapping AS (
            SELECT identifier_value, customer_key FROM marketing_pending.identity_graph
            WHERE identifier_type = 'loyalty_id'
        )
        SELECT 1 FROM old_mapping o FULL JOIN new_mapping n ON o.identifier_value = n.identifier_value
        WHERE o.customer_key IS NULL OR n.customer_key IS NULL OR o.customer_key <> n.customer_key
        LIMIT 1
    """, (), dialect))


def _align_sales_identity(conn: Any, dialect: str) -> None:
    """Keep the live POS foreign key on the same committed graph as Marketing.

    Called under the WAP writer transaction. Only the derived foreign key is
    written: no POS input is read and no recognized money or release is changed.
    """
    graph_columns = {"identifier_type", "identifier_value", "customer_key"}
    if not graph_columns.issubset(_columns(conn, "marketing", "identity_graph", dialect)):
        return
    if not {"loyalty_id", "customer_key"}.issubset(_columns(conn, "finance", "fact_sales", dialect)):
        return
    graph = "marketing.identity_graph"
    if _query(conn, f"""
        SELECT 1 FROM {graph}
        WHERE identifier_type = 'loyalty_id'
        GROUP BY identifier_value
        HAVING COUNT(*) > 1 OR COUNT(customer_key) <> 1
        LIMIT 1
    """, (), dialect):
        raise RuntimeError("WAP publish aborted: invalid loyalty mapping for POS customer keys")
    _exec(conn, f"""
        UPDATE finance.fact_sales
        SET customer_key = mapping.customer_key
        FROM {graph} AS mapping
        WHERE mapping.identifier_type = 'loyalty_id' AND mapping.identifier_value = fact_sales.loyalty_id
          AND (fact_sales.customer_key IS NULL OR fact_sales.customer_key <> mapping.customer_key)
    """, dialect)
    _exec(conn, f"""
        UPDATE finance.fact_sales SET customer_key = NULL
        WHERE fact_sales.customer_key IS NOT NULL AND NOT EXISTS (
            SELECT 1 FROM {graph} AS mapping
            WHERE mapping.identifier_type = 'loyalty_id' AND mapping.identifier_value = fact_sales.loyalty_id
        )
    """, dialect)


def _append_receipt(
    conn: Any,
    *,
    scope: str,
    execution_id: str,
    key: str,
    published: list[str],
    clock: str,
    provenance: dict[str, Any],
    dialect: str,
) -> dict[str, Any]:
    prior = _query(
        conn,
        f"SELECT publication_id, publication_sequence FROM {_HISTORY} "
        "WHERE scope = %s ORDER BY publication_sequence DESC LIMIT 1",
        (scope,),
        dialect,
    )
    prior_id, prior_sequence = prior[0] if prior else (None, 0)
    values = (
        scope, execution_id, key, str(uuid.uuid4()), prior_id, prior_sequence + 1,
        json.dumps(published), *(provenance[column] for column in _PROVENANCE_COLUMNS),
    )
    placeholders = ", ".join(["%s"] * 6 + [clock] + ["%s"] * (len(values) - 6))
    _exec(
        conn,
        f"INSERT INTO {_HISTORY} ({', '.join(_RECEIPT_COLUMNS)}) VALUES ({placeholders})",
        dialect,
        values,
    )
    receipt = _read_receipt(conn, scope, key, dialect)
    if receipt is None:
        raise RuntimeError("WAP publish aborted: inserted receipt was not found")
    return receipt


def _plan_publication(
    conn: Any, tables: list[tuple[str, str]], dialect: str,
) -> list[tuple[str, str, bool, list[str], list[tuple[str, str]]]]:
    missing = [
        f"{_pending_schema(schema)}.{table}"
        for schema, table in tables
        if not _table_exists(conn, _pending_schema(schema), table, dialect)
    ]
    if missing:
        raise RuntimeError(
            "WAP publish aborted: pending table(s) do not exist: "
            + ", ".join(missing)
            + ". Run the clone task and dbt with wap_phase='pending' before publishing."
        )

    plan: list[tuple[str, str, bool, list[str], list[tuple[str, str]]]] = []
    drift: list[str] = []
    for schema, table in tables:
        pending_types = _column_types(conn, _pending_schema(schema), table, dialect)
        pending_cols = list(pending_types)
        live_exists = _table_exists(conn, schema, table, dialect)
        if live_exists:
            live_cols = _columns(conn, schema, table, dialect)
            dropped = [c for c in live_cols if c not in pending_types]
            if dropped:
                drift.append(f"{schema}.{table} pending lacks live columns {dropped}")
            added = [(c, pending_types[c]) for c in pending_cols if c not in live_cols]
            plan.append((schema, table, True, pending_cols, added))
        else:
            plan.append((schema, table, False, pending_cols, []))
    if drift:
        raise RuntimeError(
            "WAP publish aborted: pending columns differ from live; migrate the live "
            "DDL first: " + "; ".join(drift)
        )
    return plan


def publish_gold(
    conn: Any,
    tables: list[tuple[str, str]],
    *,
    dialect: str = "redshift",
    scope: str | None = None,
    execution_id: str | None = None,
    idempotency_key: str | None = None,
    audit_result: dict[str, Any] | None = None,
    expected_source_delivery_id: str | None = None,
    expected_spark_execution_id: str | None = None,
    allow_untracked_spark: bool = False,
) -> dict[str, Any]:
    """Replace live Gold rows and record the receipt in one transaction.

    Use a dedicated warehouse connection with the pending build already
    committed. Redshift connections must have autocommit disabled.

    The pending tables must hold all live columns. If supplied, ``audit_result``
    binds the publication set and pending row counts (not row contents) to the
    row-count reconciliation gate. Only published controls supply provenance.
    A Customer 360 control records the inputs captured at build time; publish
    never rereads the live Finance control. Allow untracked Spark only for
    fixture builds with no Spark execution.

    Reuse ``idempotency_key`` within ``scope`` to recover the same receipt
    after an ambiguous commit. An execution ID, when supplied, doubles as the
    key by default. Calls with neither ID deliberately create new releases.
    """
    if dialect not in {"duckdb", "redshift"}:
        raise ValueError(f"Unsupported WAP dialect: {dialect!r}")
    if dialect == "redshift" and getattr(conn, "autocommit", False):
        raise ValueError("WAP requires a Redshift connection with autocommit disabled")
    table_set = set(tables)
    if not tables or len(tables) != len(table_set) or ("control", _HISTORY_TABLE) in table_set:
        raise ValueError("WAP requires a nonempty, duplicate-free table set without the history table")
    scope = _publication_scope(table_set) if scope is None else scope
    _validate_id("scope", scope, 64)
    key = idempotency_key
    if key is None:
        key = execution_id if execution_id is not None else str(uuid.uuid4())
    _validate_id("idempotency_key", key, 512)
    if execution_id is not None:
        _validate_id("execution_id", execution_id, 512)
    if expected_spark_execution_id is not None:
        _validate_id("expected_spark_execution_id", expected_spark_execution_id, 256)
    published = [f"{schema}.{table}" for schema, table in tables]
    # Both functions are transaction-stable: a new control row and its
    # history receipt carry the same publication timestamp.
    clock = "CAST(current_timestamp AS TIMESTAMP)" if dialect == "duckdb" else "SYSDATE"
    _begin(conn, dialect)
    try:
        if dialect == "duckdb":
            _ensure_history(conn, dialect)
        else:
            # Bootstrap separately, so a first-ever table creation is visible
            # to LOCK and no catalog or history reads precede it in this tx.
            _ensure_history(conn, dialect)
            _commit(conn, dialect)
            # Redshift unique constraints are informational. Serialize WAP
            # writers before receipt lookup and prior-sequence calculation.
            _exec(conn, f"LOCK TABLE {_HISTORY}", dialect)
        _upgrade_history(conn, dialect)
        receipt = _read_receipt(conn, scope, key, dialect)
        if receipt is not None:
            committed_tables = set(receipt["published"])
            legacy_marketing = (
                scope == "marketing"
                and table_set == set(MARKETING_TABLES)
                and receipt["spark_execution_id"] is None
                and committed_tables == set(published) - {"control.customer_360_publication"}
            )
            if (committed_tables != set(published) and not legacy_marketing) or (
                execution_id is not None and receipt["execution_id"] != execution_id
            ):
                raise ValueError("WAP idempotency key already committed for a different execution or table set")
            if expected_source_delivery_id is not None and receipt["source_delivery_id"] != expected_source_delivery_id:
                raise ValueError("WAP idempotency key already committed for a different POS delivery")
            if expected_spark_execution_id is not None and receipt["spark_execution_id"] != expected_spark_execution_id:
                raise ValueError("WAP idempotency key already committed without the expected Spark attempt")
            _commit(conn, dialect)
            return {**receipt, "replayed": True}

        plan = _plan_publication(conn, tables, dialect)
        if audit_result is not None:
            _verify_audited_counts(conn, tables, scope, audit_result, dialect)
        columns_by_table = {(schema, table): cols for schema, table, _, cols, _ in plan}
        _verify_customer_360_candidate(
            conn, columns_by_table, expected_spark_execution_id, allow_untracked_spark, dialect,
        )
        align_sales_keys = ("finance", "fact_sales") in table_set
        if {"identifier_type", "identifier_value", "customer_key"}.issubset(
            columns_by_table.get(("marketing", "identity_graph"), ()),
        ):
            align_sales_keys |= _loyalty_mapping_changed(conn, dialect)
        for schema, table, live_exists, columns, added in plan:
            if (schema, table) in _CONTROL_PROVENANCE:
                _exec(
                    conn,
                    f"UPDATE control_pending.{table} SET published_at = {clock}",
                    dialect,
                )
            if added:
                log.info("WAP adding columns to %s.%s: %s", schema, table, added)
            for sql in build_publish_statements(
                schema, table, columns, live_exists=live_exists, dialect=dialect,
                add_columns=added,
            ):
                _exec(conn, sql, dialect)
        if align_sales_keys:
            _align_sales_identity(conn, dialect)
        provenance = _live_provenance(conn, columns_by_table, dialect)
        if expected_source_delivery_id is not None and provenance["source_delivery_id"] != expected_source_delivery_id:
            raise RuntimeError("WAP publish aborted: POS candidate does not match the pinned delivery")
        receipt = _append_receipt(
            conn, scope=scope, execution_id=key if execution_id is None else execution_id,
            key=key, published=published, clock=clock, provenance=provenance, dialect=dialect,
        )
        _commit(conn, dialect)
    except Exception:
        _rollback_after_error(conn, dialect)
        raise

    # Separate transaction: the publish is already durable, so failing to drop
    # the pending copies must not roll it back. The next clone drops them anyway.
    try:
        _begin(conn, dialect)
        for schema, table, *_ in plan:
            _exec(conn, f"DROP TABLE IF EXISTS {_pending_schema(schema)}.{table}", dialect)
        _commit(conn, dialect)
    except Exception as exc:  # noqa: BLE001
        _rollback_after_error(conn, dialect)
        log.warning("WAP published %s but could not drop pending copies: %s", published, exc)

    for schema, table, live_exists, *_ in plan:
        log.info("WAP published %s.%s (live existed: %s)", schema, table, live_exists)

    return {**receipt, "replayed": False}


def _connect_redshift() -> Any:
    import redshift_connector
    from airflow.models import Variable

    from metadata_airflow import redshift_password

    return redshift_connector.connect(
        host=Variable.get("redshift_host"),
        port=int(Variable.get("redshift_port", default_var="5439")),
        database=Variable.get("redshift_database", default_var="prod"),
        user=Variable.get("redshift_user"),
        password=redshift_password(),
    )


def _connect_redshift_env() -> Any:
    """Connect for the documented no-MWAA laptop workflow."""
    import redshift_connector

    required = ("RS_HOST", "RS_USER", "RS_PASSWORD")
    missing = [name for name in required if not os.environ.get(name)]
    if missing:
        raise RuntimeError(f"Missing Redshift environment variables: {', '.join(missing)}")
    return redshift_connector.connect(
        host=os.environ["RS_HOST"],
        port=int(os.environ.get("RS_PORT", "5439")),
        database=os.environ.get("RS_DATABASE", "dev"),
        user=os.environ["RS_USER"],
        password=os.environ["RS_PASSWORD"],
    )


def run_cli(
    phase: str, scope: str, *, execution_id: str | None = None, idempotency_key: str | None = None,
) -> dict[str, Any]:
    """Run one WAP phase from a laptop using the canonical ownership sets."""
    if phase not in {"clone", "publish"}:
        raise ValueError(f"Unsupported WAP phase: {phase}")
    if scope not in WAP_SCOPES:
        raise ValueError(f"Unsupported WAP scope: {scope}")

    conn = _connect_redshift_env()
    try:
        if phase == "clone":
            return clone_live_to_pending(conn, WAP_SCOPES[scope], dialect="redshift")
        return publish_gold(
            conn, WAP_SCOPES[scope], scope=scope, execution_id=execution_id,
            idempotency_key=idempotency_key,
        )
    finally:
        conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Clone or publish a Redshift Gold WAP ownership set"
    )
    parser.add_argument("phase", choices=("clone", "publish"))
    parser.add_argument("scope", choices=tuple(WAP_SCOPES))
    parser.add_argument("--execution-id", help="Execution identifier for publish (also the default retry key)")
    parser.add_argument("--idempotency-key", help="Reuse a publish key to recover its durable receipt")
    args = parser.parse_args()
    if args.phase == "clone" and (args.execution_id is not None or args.idempotency_key is not None):
        parser.error("--execution-id and --idempotency-key apply only to publish")
    print(json.dumps(run_cli(
        args.phase, args.scope, execution_id=args.execution_id, idempotency_key=args.idempotency_key,
    ), sort_keys=True))


def _airflow_entrypoint(
    tables: list[tuple[str, str]],
    phase: str,
    *,
    scope: str | None = None,
    **context: Any,
) -> dict[str, Any]:
    """Airflow PythonOperator entrypoint for the clone and publish phases.

    ``tables`` is passed via the operator's ``op_kwargs`` so each DAG touches
    only the tables it owns. Redshift creds resolve the same way as
    ``row_count_reconciliation._airflow_entrypoint``.
    """
    conn = _connect_redshift()
    try:
        if phase == "clone":
            result = clone_live_to_pending(conn, tables, dialect="redshift")
        else:
            if __package__:
                from .metadata_airflow import execution_id_for_context
                from .spark_steps import SPARK_EXECUTION_XCOM
            else:
                from metadata_airflow import execution_id_for_context
                from spark_steps import SPARK_EXECUTION_XCOM

            ti = context["ti"]
            execution_id = execution_id_for_context(context)
            audit_result = ti.xcom_pull(task_ids="row_count_reconciliation") or {}
            delivery = ti.xcom_pull(task_ids="pin_pos_delivery") if scope == "finance" else None
            expected_source_delivery_id = json.loads(delivery)["run_id"] if delivery is not None else None
            expected_spark_execution_id = (
                ti.xcom_pull(task_ids="spark_identity_resolution", key=SPARK_EXECUTION_XCOM)
                if scope == "marketing" else None
            )
            result = publish_gold(
                conn, tables, scope=scope, execution_id=execution_id, audit_result=audit_result,
                expected_source_delivery_id=expected_source_delivery_id,
                expected_spark_execution_id=expected_spark_execution_id,
            )
    finally:
        conn.close()

    if phase == "publish":
        _emit_metadata(result, context)
    return result


def _emit_metadata(result: dict[str, Any], context: dict[str, Any] | None) -> None:
    """Best-effort audit rows into the metadata database (fail-open)."""
    try:
        from metadata_airflow import _observer, _writer, execution_id_for_context

        observer = _observer()
        if observer is None:
            return
        writer = _writer(observer)
        if writer is None:
            return
        try:
            execution_id = (
                execution_id_for_context(context or {}) if context else "wap_publish"
            )
            observer.record_wap_publish(
                writer,
                execution_id=execution_id,
                published=result.get("published") or [],
            )
        finally:
            writer.close()
    except Exception as exc:  # noqa: BLE001
        log.warning("metadata emit from WAP publish failed (fail-open): %s", exc)


# Airflow PythonOperator callables — referenced by the warehouse, marketing, and
# catalog DAGs. Tests should call clone_live_to_pending / publish_gold directly
# with a stub connection rather than importing these.
def finance_publication_tables(inventory_outcome: str | None) -> list[tuple[str, str]]:
    if inventory_outcome == "held":
        return [table for table in FINANCE_SUMMARY_TABLES if table not in FINANCE_INVENTORY_TABLES]
    return FINANCE_SUMMARY_TABLES


def clone_finance_summary_task(inventory_outcome: str | None = None, **context: Any) -> dict[str, Any]:
    return _airflow_entrypoint(finance_publication_tables(inventory_outcome), "clone", **context)


def clone_marketing_task(**context: Any) -> dict[str, Any]:
    return _airflow_entrypoint(MARKETING_TABLES, "clone", **context)


def clone_dim_product_task(**context: Any) -> dict[str, Any]:
    return _airflow_entrypoint(DIM_PRODUCT_TABLES, "clone", **context)


def publish_finance_summary_task(inventory_outcome: str | None = None, **context: Any) -> dict[str, Any]:
    return _airflow_entrypoint(finance_publication_tables(inventory_outcome), "publish", scope="finance", **context)


def publish_marketing_task(**context: Any) -> dict[str, Any]:
    return _airflow_entrypoint(MARKETING_TABLES, "publish", scope="marketing", **context)


def publish_dim_product_task(**context: Any) -> dict[str, Any]:
    return _airflow_entrypoint(DIM_PRODUCT_TABLES, "publish", scope="catalog", **context)


def require_publish_succeeded(publish_task_id: str, **context: Any) -> str:
    """Final ALL_DONE task: the run succeeds exactly when Gold was published.

    Post-publish maintenance tasks still alert on their own failure, but they
    no longer turn a run whose Gold is already live into a failed run.
    """
    ti = context["dag_run"].get_task_instance(publish_task_id)
    state = getattr(ti, "state", None)
    if state != "success":
        raise RuntimeError(
            f"Gold was not published: {publish_task_id} ended in state {state!r}; "
            "live keeps the previous publish. See the first failed task."
        )
    return f"{publish_task_id} succeeded"


if __name__ == "__main__":
    main()
