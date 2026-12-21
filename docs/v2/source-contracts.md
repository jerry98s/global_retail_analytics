# 2. Source delivery contracts

The demo generates deterministic, synthetic Parquet deliveries. Each
`bronze/<domain>/v<N>/manifest.json` commits a schema version, domain, sequence
number, inclusive cutoff, and exact file set with row counts and SHA-256
content digests. The files are full history **as delivered for that version**,
not deltas; the demo writes new directories and never rewrites an existing
version. Loaders pin a manifest and validate its files, schema and counts
before handing them to dbt. For a live source, the delivery manifest and
finance controls must be produced independently of the warehouse; digests
alone do not prove the source sent everything.

| Domain | Input files | Key and correction behavior |
|---|---|---|
| Finance | `sales`, `returns`, `product_history`, `finance_controls` | Sale: store + transaction + line. Return: store + return ID + line, carrying original transaction and line, in the same currency. Highest revision wins; exact duplicate deliveries collapse, conflicting payloads for a revision fail. Products use non-overlapping half-open effective dates. POS independently supplies count and amount controls per date/store/currency. |
| Inventory | `opening_balances`, `inventory_events` | One opening baseline per store/product, immediately before its opening business date. One canonical movement per event ID, using the same revision rules as POS. Preserve signed receipt/sale/damage/return/adjustment amounts. A late revision keeps its original business date or corrects that date explicitly. |
| Marketing | `customers`, `account_links`, `sessions`, `consent_events` | Durable customer ID; verified account mappings with half-open effective dates; sessions are delivered with IDs (not synthesized from device IDs). A session revision follows the rules above. Latest consent event at or before the cutoff wins; conflicting decisions at the same instant fail. |

`customer_purchases` is an internal input copied from a published finance
release at the same business cutoff, not a separately delivered file.
IDs are strings; dates are typed; session and consent timestamps are UTC;
money is in integer minor units with an explicit currency; quantities are in
units. Missing customer, tier, or account can represent an anonymous event.
See [`inputs.py`](../../demo/inputs.py) for exact columns and nullability rules.

| Fixture | Initial delivery | Second delivery |
|---|---|---|
| Finance | `T100` appears at both stores, with a retry duplicate, a void and purchases on either side of a category change | Correct one sale outside a short lookback window and recognize a return 30 days after the sale |
| Inventory | Two opening balances; a duplicate receipt and quiet days | Deliver a late movement backdated to the first business day |
| Marketing | One authenticated and one anonymous session; a verified mapping and a grant | Revoke consent; keep prior purchases and anonymous session history |

The manifest version does not imply Kafka offset coverage. Before dropping
Kafka/Flink, prove that sources can supply a durable batch archive and attest
both closed-window completeness and replacements, or keep reliable capture
at the edge. This demo does not migrate V1 Bronze data.
