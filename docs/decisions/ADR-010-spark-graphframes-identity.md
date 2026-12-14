# ADR-010: Spark identity resolution

**Status:** Accepted
**Date:** 2026-08-29
**Author:** Data platform team
**Supersedes:** the identity-resolution portion of ADR-003's dbt implementation
note and partially revisits ADR-006 (Spark deferral)

---

## Context

Identity resolution (ADR-003) was implemented as dbt SQL on Redshift:
`int_identity_edges` → `int_identity_components` → `int_identity_resolution`.
The connected-components step was a **bounded N-hop SQL closure**
(`identity_component_hops`, default 6, hard cap 12) — an approximation of
Union-Find that materializes the full reachability set per hop.

Limits of the SQL approach:

- **Hop bound is a correctness ceiling.** Chains deeper than N hops silently
  fail to merge (two components where there should be one). Raising N costs a
  quadratic-ish join per extra hop.
- **Cost shape.** Each hop joins the accumulated pairs against all edges; on
  Redshift the pairs relation grows combinatorially for large components
  (shared devices, loyalty programs with many linked accounts).
- **Not a graph engine.** We hand-rolled representative selection, singleton
  handling, and symmetrization in SQL — readable, but re-implementing what
  graph libraries already provide.

ADR-003 already named the escape hatch ("migrate to a Python Union-Find job");
ADR-006 deferred Spark until a Spark-shaped workload appeared. Identity
resolution at scale **is** that workload: connected components is a graph
algorithm, not a relational one.

## Decision

**Identity edge construction and connected components move to a Spark
batch job. Everything downstream stays in dbt.**

- New job: `spark/identity_resolution/identity_resolution_job.py`
  (PySpark with union-find), running on the existing EMR
  cluster (Spark 3.4 on emr-6.15.0 — no new infra, per ADR-006's "cheap to
  add later" rationale).
- Inputs: bronze `clickstream_events` (Iceberg, Hadoop catalog) + POS loyalty
  IDs. The loyalty IDs are the per-date extract the daily POS step writes
  (amendment, 2026-11-25); the job does not read POS line items.
- Outputs (Iceberg, silver warehouse):
  - `silver.identity_resolution` — one row per identifier with
    `customer_key`, `confidence_score`, `resolution_method`, component rep
    audit columns. **Full overwrite each run** (recompute is cheap at
    identifier grain).
  - `silver.identity_edges` — the verified loyalty links that merged.
  - `silver.loyalty_link_claims` and `silver.device_session_associations`
    (added 2026-11 with the ADR-003 revision) — claim audit and signed-in
    device intervals; neither feeds the graph.
- Non-Iceberg consumers read dedicated `consumer_current/*` Parquet exports
  through a manifest the same Spark run replaces atomically
  (`consumer_exports.py`). They never scan the Iceberg `data/`
  directory because superseded snapshot/compaction files may remain there.
- dbt handoff: `int_identity_resolution` becomes a **thin view** over
  `source('silver', 'identity_resolution')` that only adds the surrogate
  `identity_key`. `int_identity_edges` and `int_identity_components` are
  retired. All consumers (sessions, RFM, consent, dim_customer, fact_sales,
  identity_graph mart) are unchanged; WAP (ADR-009) is untouched because the
  published Gold marts remain dbt-built.
- Orchestration: `marketing_hourly_customer_360_pipeline` submits the Spark
  EMR step and waits for COMPLETED before the WAP clone. One-off submission
  (no-MWAA dev runs on `main`): the cloud deploy script's spark action.
- `spark/identity_resolution/graph_logic.py` holds the reference graph
  rules; Spark and Python share the registry allocator. The dbt seed fixture
  is generated from the reference (`generate_fixture.py`), and CI fails on
  drift (`--check`).
- Since the 2026-11 ADR-003 revision devices are not graph nodes; dbt's
  `int_identity_shared_devices` audits devices used by several accounts from
  `silver.device_session_associations`.

## Component solver

Spark streams active account-to-loyalty links into a union-find with
path compression and union by size. Memory grows with distinct linked
identifiers. The driver accepts up to 500,000 linked identifiers and
64 MiB of their UTF-8 content. Spark joins the resulting anchors to the
distributed vertices and assigns standalone identifiers to themselves.
The existing key allocator and publication checks then consume that mapping.

Each attempt rebuilds from its pinned active links, so a revoked bridge
can split a component. Exceeding the solver limits fails before publishing
an identity release. The local registry has its own retained-anchor limit.
Use the original runtime for exact replays whose manifests pin the prior
graph-logic digest. Historical manifests stay intact.

The prior distributed solver delivered exact components. The local volume
evidence showed 65,800 active edges in the 10x fixture. At that size, the
bounded linked set fits the driver and leaves bulk event processing in Spark.

Local verification used a synthetic graph matching that fixture's row counts.
Spark `local[2]` resolved 263,290 identifiers across 65,800 links and
returned 197,490 components in 7.94 seconds, including the join and final
count. Separately, the Python solver resolved a single chain of 500,000
identifiers in 7.22 seconds with a 66.9 MiB traced Python allocation peak.
These checks measure the resolver and join on one local machine. The
production stage also includes Spark startup, event processing and publication.

## Consequences

- **Spark is now a second engine in the platform** (the ADR-006 trade-off we
  accepted). Scope is deliberately narrow: one batch job, no Spark Streaming,
  no Spark SQL marts. Flink still owns all streaming; dbt still owns all Gold.
- **EMR bootstrap** uses the Iceberg runtime and Kafka connectors for Spark input.
- **dbt compile no longer covers edge/component logic** — that correctness
  signal moved to `tests/unit/test_spark_identity_resolution.py` (fixture
  scenarios) plus the CI fixture-drift check. The DuckDB identity chain in CI
  now verifies the *handoff* (seed → view → mart), not the graph algorithm.
- **Redshift Spectrum** registers `silver.identity_resolution` /
  `silver.identity_edges` over the dedicated current-run Parquet exports
  (`the Silver Spectrum DDL on main`); unpartitioned,
  so hourly overwrites need no partition maintenance.
- **Local DuckDB sim** reads the generated seed fixture in fixture mode; on
  `local-testing-version` the same job runs under local PySpark against
  `.local/iceberg`.
- **Revisit triggers from ADR-006** for *other* Spark uses (Iceberg
  maintenance, ML features) are unchanged — this ADR does not open the door
  to Spark-everything.

## Alternatives considered

- **Keep dbt, raise hops**: preserves the single-engine story but keeps the
  correctness ceiling and the quadratic cost. Rejected.
- **Distributed component solving** can accommodate linked sets beyond the driver
  budget. Revisit it when representative active-graph measurements approach the guard.
- **Full C360 in Spark**: rejected — sessions/RFM/dim_customer are Kimball
  SQL, dbt's sweet spot (ADR-006 rationale still holds for them), and moving
  them would forfeit dbt tests + WAP for marketing Gold.

## Amendment

2026-11-25: the hourly job reads the committed per-date loyalty extract. A
POS date missing from that manifest blocks identity publication. See
[ADR-010 amendment](./ADR-010-amendment-pos-loyalty-extract.md).

The [customer identity lifecycle amendment](ADR-010-amendment-customer-identity-lifecycle.md)
supersedes the original MD5 assignment and simulator-only link rule with a
versioned key registry and reversible authority evidence.
