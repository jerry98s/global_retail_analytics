# Published loyalty finance

Finance counts the sales and refunds once per day, and Customer 360 uses the
latest verified identity links to assign those amounts to customers.

```text
Sale T100, L1001, Nov 20   +46.00 -> Finance purchase day for L1001
Refund R31 of T100, Nov 22 -23.00 -> Finance refund day for L1001
Refund R32 of T100, Nov 23 -23.00 -> Finance refund day for L1001
                         Finance WAP -> committed loyalty totals
                           Identity -> hourly Customer 360 profile
```

## Dataset contracts

`control.customer_360_publication` is a one-row **Marketing** control. Its
`consumed_finance_release_id` identifies the Finance control row read by
`int_customer_financial_activity`, not necessarily the latest Finance
release when the Marketing receipt commits. `spark_execution_id` identifies
the grouped Silver release that supplied its graph and sessions.
`dim_customer` measures come from mapped activity, not from `int_rfm_scoring`.
An available release with no mapped activity gives zero; an unavailable
release gives NULL. Unmapped and anonymous amounts stay in reconciliation
buckets, and RFM still requires purchases and scores pre-refund sales.

| Dataset | Grain and key | Owner and cadence | Source and consumers |
|---|---|---|---|
| `bronze/pos_loyalty_ids` | One normalized, nonblank `loyalty_id` per business date. Unique key `(date, loyalty_id)` across the files listed by one committed manifest | Daily POS ingestion, also on operator restatement | Delivered POS sales → Spark identity resolution. A delivered empty day appears with an empty Parquet file, so it is distinguishable from missing input |
| `finance.loyalty_purchase_daily` | `(date_key, loyalty_id)` is the business grain and natural key | Daily finance warehouse DAG | Validated candidate `fact_sales` → Marketing's financial attribution and purchase scoring |
| `finance.loyalty_refunds_daily` | `(date_key, loyalty_id)` is the natural key. `date_key` is the refund date and `loyalty_id` belongs to the original sale | Daily finance warehouse DAG | Validated candidate `fact_returns` → Marketing's financial attribution and historical spend |
| `control.pos_financial_publication` | Singleton for the latest finance release. `finance_release_id` identifies the release | Daily finance warehouse DAG | Candidate facts and POS delivery provenance → Customer 360, finance reconciliation, freshness monitoring |
| `intermediate.int_customer_financial_activity` | One row per resolved customer with financial activity, plus reconciliation rows for anonymous and unmapped activity | Hourly Customer 360 DAG | Live finance release + current validated `int_identity_resolution` → `int_rfm_scoring` and Marketing's financial audit |

The two daily tables keep natural loyalty IDs. A customer's resolved key can
change while the purchase or refund stays on the same loyalty ID. Sales are
recognized only where `is_voided = false`. The Finance checks validate one
store, one date and one loyalty assignment per transaction, so distinct
transaction counts add across business days and loyalty IDs. Anonymous sales
stay in Finance's platform totals. `fact_sales.customer_key` remains a
legacy enrichment. Its unresolved loyalty-key check warns so that Finance can
publish before the next hourly identity update. Marketing reconciles those
unmatched amounts explicitly.

Purchase columns are `transaction_count`, `units_sold`, `gross_revenue`,
`net_revenue`, and `gross_margin`. Refund columns are
`refund_transaction_count`, `units_returned`, and `refund_amount`.
`refund_transaction_count` is distinct within a date and original loyalty ID.
It describes refund tickets for that loyalty grain. A ticket containing lines
for different loyalty IDs can appear in several groups. Sales and refunds keep
exact decimal amounts.

## Replacement and publication

The POS publisher writes requested dates to a new run directory, then commits
one manifest containing the new files and the unaffected committed files.
Missing input and corrupt extracts produce an explicit failure. A valid older
manifest remains usable while a new delivery is uncommitted. Its timestamp
and covered dates describe that input's age.

The finance run rebuilds the two daily tables from the pending facts and
reconciles the results. The control row identifies the finance release and its
source delivery manifest's `run_id`, publication time, business-date coverage
and latest recognized sale date. WAP stamps `published_at` inside the finance
transaction. The row also preserves platform-wide and anonymous amounts for
reconciliation. An empty corrected day leaves no obsolete rows because the daily
tables are replaced from the complete candidate facts.

The facts, daily tables and control row go live in one finance WAP transaction.
Failed audits and failed publication leave the previous release available.
The hourly finance join uses the committed release and the current identity
mapping. It keeps finance provenance with the financial result, so an hourly
profile refresh does not imply hourly POS freshness.

## Sample records and corrections

For a timeline that follows the identity map, Finance release, and served
profile together, see the [Customer 360 walkthrough with Alice](identity-resolution.md#alices-loyalty-links-late-finance-release-and-historical-sale-rekey).

These are illustrative values. For the first release, `T100` contains two units
and total net sales of 46.00. A separate line for 12.00 was voided and contributes
zero. On Nov 22, a different store returns one unit of `T100` for 23.00. A second
partial return on Nov 23 refunds the remaining 23.00. A rejected return
contributes zero.

| Purchase date | Loyalty ID | Distinct purchases | Recognized net sales |
|---|---|---:|---:|
| 20261120 | L1001 | 1 | 46.00 |
| 20261121 | L1001 | 2 | 75.00 |
| 20261121 | L2002 | 1 | 22.00 |
| 20261122 | L1001 | 1 | 50.00 |

| Refund processing date | Original loyalty ID | Refund tickets | Units returned | Recognized refund |
|---|---|---:|---:|---:|
| 20261122 | L1001 | 1 | 1 | 23.00 |
| 20261123 | L1001 | 1 | 1 | 23.00 |

The first control row carries a finance release ID such as `release-a`, source
delivery `delivery-a`, coverage through 20261123 and latest recognized sale date
20261122. The Nov 23 sales delivery has zero rows. Its accepted coverage and refunds
leave the last purchase date at Nov 22. The first Customer 360 profile for L1001 has pre-refund sales of 171.00,
refunds of 46.00, historical spend of 125.00 and purchase frequency of 4.

| Event | Customer result | Before refunds | Recognized refunds | After refunds | Purchase frequency | Last purchase |
|---|---|---:|---:|---:|---:|---|
| Initial publish | L1001 | 171.00 | 46.00 | 125.00 | 4 | 2026-11-22 |
| Initial publish | L2002 | 22.00 | 0.00 | 22.00 | 1 | 2026-11-21 |
| Verified identity merge | L1001 and L2002 share one current key | 193.00 | 46.00 | 147.00 | 5 | 2026-11-22 |
| Restate Nov 20 to void T100, then publish | Same merged customer | 147.00 | 0.00 | 147.00 | 4 | 2026-11-22 |

The hourly merge retains the same finance release and totals. The Nov 20
restatement removes that day's only eligible purchase, and both later return
dates are reprocessed. Their returns are now ineligible for a refund. Replaying
that corrected delivery retains the same business totals. If a correction
changes the original sale's loyalty assignment instead, both refund rollups
move to the corrected loyalty ID on their existing processing dates.
If a delivered correction removes the original sale line, a remaining return
with that reference fails the original-sale audit. Deliver the corrected
returns before publishing that restatement.

The reconciliation buckets keep the release auditable even when identity
coverage lags. For example, add a 10.00 anonymous purchase and a 5.00
purchase whose loyalty ID has no current mapping to the merged customer's
pre-restatement release. The intermediate totals would be:

| Attribution | Customer key | Pre-refund sales | Recognized refunds | Purchases |
|---|---|---:|---:|---:|
| Mapped | Current merged key | 193.00 | 46.00 | 5 |
| Anonymous | NULL | 10.00 | 0.00 | 1 |
| Unmapped | NULL | 5.00 | 0.00 | 1 |
| Finance control totals | — | 208.00 | 46.00 | 7 |

Marketing publishes the profile only after its own audit. The serving view
remains consent-gated. It exposes `sales_before_refunds`,
`recognized_refund_amount`, `refund_adjusted_spend`, `purchase_frequency`,
and `last_purchase_date`, with `finance_release_id`,
`finance_coverage_through_date_key` and `finance_published_at` for provenance.
`total_lifetime_value` remains the existing pre-refund historical measure for
compatibility. Purchase recency, frequency, RFM monetary scoring and loyalty
tier thresholds keep their established meanings.

Financial attributes come from `int_customer_financial_activity`, not from
RFM. With complete Finance history, a recognized loyalty refund refers to a
non-voided original sale, and the same original loyalty ID also contributes
that sale to lifetime purchase frequency. The refund-only dbt fixture tests
the profile model's behavior with incomplete purchase history; it is not an
example of a valid full-history Finance release. An unavailable Finance
release leaves profile financial measures NULL; a committed release with no
mapped activity for the profile yields zero amounts and no last purchase date.
