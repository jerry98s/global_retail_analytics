# ADR-018: Publish daily loyalty finance for Customer 360

Customer 360 now records the consumed Finance release with its Spark attempt
in `control.customer_360_publication`, committed with Marketing Gold. A
Finance refresh after that candidate read does not change its receipt.
`dim_customer` reads monetary attributes directly from mapped financial
activity, independently of RFM eligibility. No Finance grain, amount, or
scoring threshold changed. The warehouse lock serializes changes to the
derived POS customer key with the live identity graph; it does not republish
Finance daily aggregates during Marketing. A receipt is not a historical
copy of the financial data.

**Status:** Accepted
**Date:** 2026-12-06
**Related:** [ADR-009](ADR-009-write-audit-publish.md), [ADR-010 amendment](ADR-010-amendment-pos-loyalty-extract.md), [ADR-015](ADR-015-pos-voids-and-returns.md), [ADR-016](ADR-016-scd2-as-of-product-joins.md)

## Context

The hourly customer job can reuse the daily financial work and still respond to
the latest verified identity links. Previously, `int_rfm_scoring` read POS staging
twice each hour, once for customer spend and frequency and once for the latest
non-voided sale date. That second calculation included anonymous sales. A refund
never changed those RFM measures.

The baseline checkout held one business day. The POS archive had 1,494 sale
lines and 61,951 Parquet bytes. The returns archive had 18 lines and 4,890
Parquet bytes. There were 349 recognized date-and-loyalty purchase groups.
The prior RFM query took a warm median of 9.063 ms in single-threaded DuckDB.
These are local sample measurements. Parquet file sizes describe the archive,
and physical query bytes and cloud costs require separate measurement.

## Decision

1. **Keep identity inputs immutable.** Publish normalized, distinct loyalty IDs
   in one file per delivered date. Commit a single manifest after all requested
   dates have passed the publisher's checks. The manifest identifies the
   source release, covered dates, extract files and their integrity metadata.
   Hourly identity reads one committed revision throughout its run.
2. **Publish daily finance aggregates with their facts.** Recompute the two
   date-and-loyalty tables from the candidate sales and returns facts in the
   daily finance run. They and a one-row control table belong to the existing
   finance WAP transaction. The control row anchors recency to the last
   recognized sale day and identifies the committed financial release.
3. **Carry original loyalty on the return fact.** Capture it while the original
   sale line is matched and eligibility is computed. This keeps the refund
   independent of the return store and the current customer key. When a
   correction changes or removes an original line, the affected return dates
   still follow ADR-015 reprocessing. The finance audit checks the attributed
   return against the original sale.
4. **Apply identity after aggregation.** Marketing reads one committed
   finance release, combines the purchase and refund amounts after each has
   been aggregated, and groups by the current resolved customer. Anonymous
   and unmapped activity remain explicit reconciliation categories. A verified
   merge changes the distribution by customer while preserving financial totals.
5. **Keep RFM and tier semantics stable.** Score purchase frequency and
   pre-refund sales as before. Expose recognized refunds and refund-adjusted
   historical spend alongside those inputs. Keep `total_lifetime_value` for
   existing consumers as a compatibility field for pre-refund historical
   sales.

## Trade-offs

- A daily table rebuild derives each aggregate from its finance fact and
  replaces the previous results as a set. This makes the logical replacement of any
  corrected date, including an eligible-to-empty date, independent of a second
  incremental window. Add date-pruned physical increments only if the measured
  finance rebuild becomes expensive.
- Recording original loyalty on `fact_returns` adds one stable attribute and a
  migration for existing rows. Joining purchases to return lines on every
  marketing run would repeat eligibility logic and risk counting a purchase
  multiple times.
- One manifest commit provides atomic reader visibility for multi-date extracts
  while keeping unchanged dates reusable. An in-place per-date overwrite
  exposes mixed versions. A full extract rebuild on every delivery repeats work
  on unchanged dates. Old immutable files must be retained for pinned readers
  and historical replay.
- Live finance tables and the release row are the consumer-readiness boundary.
  Existing metadata records execution, data quality and publication separately.
  An older validated finance release stays usable following a failed candidate
  run. Its published timestamp and coverage date show how old it is.

- Existing Finance consumers still have `fact_sales.customer_key` enrichment.
  An unmapped loyalty warning allows Finance to publish on its daily schedule.
  Marketing's amount and purchase-count reconciliation includes the unmapped
  bucket until the next identity mapping covers it.

## Local performance comparison

An isolated copy of the same one-day database was measured with 31 warm,
single-threaded DuckDB runs per path. Each path materialized its models using
CTAS. The old SQL came from `7fc57be`. Both paths returned 349 scored profiles
with the same legacy RFM outcomes.

| Measure | Previous path | Committed finance path |
|---|---:|---:|
| Hourly finance source rows scanned | 1,494 sale lines × 2 passes | 349 purchase + 3 refund + 1 release rows |
| Hourly identity rows scanned | 11,216 | 11,216 |
| Hourly intermediate financial rows read by scoring | — | 351 |
| Median complete materialization time | 11.553 ms | 16.780 ms |

The activity and scoring steps individually had medians of 11.436 ms and
5.023 ms. Finance source rows scanned fell by 88%. The extra materialization
made this small local run slower. The four new relation snapshots exported to
Parquet totaled 23,195 bytes as a storage proxy. Warm-cache profiling measured
zero physical bytes read. The result supports the scan reduction claim.
Cloud I/O and latency remain unmeasured.

In a separate scale check, the same local day was replicated across 90
synthetic dates with unique ticket IDs. Across 21 paired warm runs, the
median fell from 51.06 ms to 18.78 ms. The synthetic data contained 134,460
sale lines, 1,620 return lines, 31,410 purchase groups and 270 refund groups.
One rebuild of both daily aggregates and the control row took 173.91 ms.
This isolates the effect of adding history to the local sample.

## Product activity assessment

On the same local snapshot, product discovery read 1,494 staged POS lines and
8,993 staged inventory events and produced 500 catalog candidates. The query
does run over historical activity. This is a small sample, so the decision is
to retain the current discovery query pending evidence from a larger run.

`reference.product_master` owns product attributes. The current SCD2 creation
path uses first observed activity when it has no explicit catalog effective
date. That date is evidence that a product appeared in a source. A true
effective-dated catalog contract needs source history for product existence,
attributes and effective dates. Revisit persisted daily activity and a
combined discovery product when measured scans justify them and a consumer
needs activity history.

See [loyalty finance contracts and example](../data-model/loyalty-finance.md)
and [local publication operations](../runbooks/local-data-queries.md).
