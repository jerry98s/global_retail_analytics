# 3. Logical dimensional model

The demo has one Bronze delivery per domain/version and candidate SQL gated
by dbt. `published` contains only the tables readers are meant to query.
Exact public grains:

| Published table | Grain | Historical and aggregation rule |
|---|---|---|
| `fact_sales` | Store, transaction, line | Void remains visible. Category is resolved at purchase date and membership tier is supplied as recorded at purchase. Anonymous purchases remain valid. |
| `fact_returns` | Store, return, line | Independent refund event, linked by store, original transaction and line. Refund belongs to the return business date. |
| `finance_daily` | Business date, store, currency | Gross less discounts and recognized refunds = net. Sum only within currency. Compute through separate fact aggregates, not a row-level fact-to-fact join. |
| `inventory_daily` | Business date, store, product | Opening, movement and closing units; select an as-of date before rolling up stock across pairs. Daily closing stock is not additive across time. |
| `fact_sessions` | Session instance | Effective verified account resolves at session start. Unmapped sessions carry a null customer key. |
| `customer_360` | Durable customer | Order counts deduplicate on store/transaction; do not sum spend across currencies. Keep activity independent of eligibility. |
| `marketing_eligible` | Durable customer | Synthetic IDs eligible **as of** the released cutoff. This is not a live activation feed. |

Store, product, customer and business date are the conformed identifiers in
this small demonstration. Products have a Type 2 history; the fixture offers
neither an independent customer-tier history nor store history. Real
warehouse deployment should preserve V1 dimension keys or migrate them
explicitly and test point-in-time relationships. Persist additional
aggregates only when query or reuse data justifies them. An inventory
transaction fact, customer cumulative snapshots and FX facts are optional
extensions, not prerequisites for this slice.

Each public table has one owner: finance publishes the first three, inventory
the daily snapshot, and marketing the last three. The three release
boundaries share an audit schema, not a Gold writer.
