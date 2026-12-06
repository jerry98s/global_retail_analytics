# ADR-012: Inventory Flow — Spark Owns Covered Hours (Lambda)

**Status:** Accepted
**Date:** 2026-10-21
**Author:** Data platform team
**Supersedes:** the Gold-input decision in [ADR-007](ADR-007-inventory-kappa.md)

---

## Context

Inventory needs a provisional operational position within the day and a
reconciled historical balance after daily coverage. Flink can drop late
deliveries and deduplicates by event ID within one window. Kafka retention
limits a replay from the topic. Bronze retains raw deliveries so Spark can
reconstruct the historical movements independently.

## Decision

Flink and Spark use the same inventory envelope parser. The speed job
validates before assigning UTC watermarks and aggregates one accepted UUID
per window. Equal-time conflicts have no guaranteed winner in Flink.
Spark pins Bronze, validates and globally deduplicates the full history.
Bad envelopes, transport replays and conflicting duplicate events remain
visible as evidence. Flink commits hourly observations to Iceberg
([ADR-017](ADR-017-hourly-iceberg-read.md)). Hourly Spark runs clickstream
and identity. Daily inventory Spark owns canonical inventory and coverage.

The warehouse DAG runs daily at 01:15 UTC. Its target is the latest whole
hour after subtracting the watermark and maximum lateness allowances
(defaults 60 and 3,600 seconds). The exclusive cutoff is the first hour
that remains open. The EMR Spark pool and idle check keep warehouse and
marketing Spark jobs from overlapping. Local all mode must run alone.

- Before Spark, the runner reconciles the frontier to the live
  control.inventory_publication row. A candidate is bound by run ID and
  cutoff, and the last published pointer is recoverable after a WAP commit.
  A cold start checks from zero. Missing artifacts for an existing live
  release require recovery before inventory Spark proceeds.
- Spark discovers the actual Kafka partitions and checks them against the
  configured IDs. It samples read-committed end offsets before pinning
  Bronze. The default 45-second checkpoint catch-up interval permits
  Bronze to commit sampled offsets. The proof is the distinct offsets in
  pinned Bronze for each half-open range [published end, sampled end).
  Kafka timestamp ordering alone cannot explain gaps.
- A partition advances its frontier when the required interval is proven.
  An unexpected or incomplete partition holds the prior exclusive hour.
  A quiet interval can be complete. Explicit acknowledgment waives only
  missing offsets that are also expired from Kafka. The cumulative ledger
  stays in the published frontier and subsequent proven releases report
  LOSS_ACCEPTED. New unresolved gaps report INCOMPLETE.
- Bounded arrival time determines the target, and offset coverage proves
  capture at the barrier. A later delivery with an earlier event time
  is a historical correction in the next daily run.
- The warehouse aggregates accepted events strictly before the cutoff and
  builds the candidate fact, sparse summary, dense position, and control
  row. Natural product/store positions carry across SCD2 changes.
  A missing catalog mapping uses product_key -1 while preserving product_id.
  The movement-to-fact audit blocks quantity or movement loss.
- Finance WAP commits the fact, summaries and cutoff together and stamps
  the control publication time. Retained historical observations with
  removed movements have zero delta and event count. On an inventory
  Spark hold, warehouse staging, candidates, audits and WAP omit inventory
  while POS can still publish. A failure in the shared post-Spark gate
  prevents that combined release. Held inventory remains at its previous
  publication time. WAP failure preserves the prior fact and cutoff.
- Serving reads only canonical fact hours before the live cutoff and adds
  committed Flink hours at or after it. Before a canonical release, opening
  balances plus Flink observations provide the provisional position.
  Canonical cutoff, publication timestamp and observation time have separate
  serving columns. Flink checkpoints and Iceberg commit metadata provide
  independent speed-layer evidence.

## Consequences

Late events and partial restatements can change past hours and all later
balances for the same natural product/store pair. Spark and the dbt
running-balance and dense-grid stages still scan history. The sparse
summary rebuilds from the candidate fact and WAP publishes it atomically.
Hourly stockout duration remains an estimate based on carried balances.
A dense completed day and a sparse product-version observation serve
different reporting grains.

The [inventory contracts](../data-model/inventory.md) describe every
boundary and the R1-R4 example. The [runbook](../runbooks/inventory-publication.md)
covers holds, pointer recovery, local refresh, and the dev cloud gate.

## Alternatives considered

- Flink-only inventory leaves closed-window late events outside the
  balance and requires Kafka replay within retention.
- Spark-only inventory waits for the next batch before exposing fresh
  movements.
- Latest-position materialization and balance checkpoints add candidate
  tables, correction invalidation and publication work. Revisit using
  measured operational workloads and keep full-history reconciliation.

## Related

- [ADR-002 — Batch vs. stream per pipeline](ADR-002-batch-vs-stream.md)
- [ADR-007 — Inventory kappa conversion](ADR-007-inventory-kappa.md)
- [ADR-009 — Write-Audit-Publish](ADR-009-write-audit-publish.md)
- `spark/identity_resolution/kafka_frontier.py`
- `transformation/dbt_project/models/intermediate/int_inventory_cutoff.sql`
- `transformation/dbt_project/models/intermediate/int_inventory_hourly.sql`
- `transformation/dbt_project/models/marts/control/inventory_publication.sql`
- `transformation/dbt_project/models/marts/finance/fact_inventory_snapshot.sql`
- `transformation/dbt_project/models/marts/serving/inventory_current_position.sql`
- `scripts/local/demo_inventory_late_event.py` (late-event recovery demo)
- `tests/integration/verify_inventory_lambda.py` (partition coverage and a
  late event through the dbt incremental build and WAP publish)
