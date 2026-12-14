# Identity resolution and Customer 360 mapping

How raw identifiers become `customer_key` and flow into Customer 360.

We use **graph-based connected components** (Spark and union-find, ADR-010)
over one kind of evidence: an account verified to a loyalty card. Devices
never merge customers, and there is no probabilistic linking (ADR-003).

See [ADR-003](../decisions/ADR-003-identity-graph.md) for policy and
[ADR-010](../decisions/ADR-010-spark-graphframes-identity.md) for the engine
decision.

## Identifier sources

| Source | Field | Role |
|--------|-------|------|
| POS | `loyalty_id` | Graph node `loyalty:{value}`, from the committed loyalty manifest |
| Clickstream | `customer_id` (signed-in account, `CUST-*` in simulators) | Graph node `customer:{value}` |
| Clickstream login (v1.3+) | `properties.loyalty_id` + `properties.loyalty_link_verified` | Merge edge when verified |
| Clickstream | `client_id` + `session_instance_id` | Device-session association only, never a node |

Inventory events carry **no** customer identifier.

## Model chain

```
canonical clickstream (Iceberg) + POS loyalty IDs (Parquet)
  → Spark identity job (spark/identity_resolution/)     [ADR-010]
      → silver.identity_resolution        (full overwrite per run)
      → silver.identity_edges             (verified loyalty links that merged)
      → silver.loyalty_link_claims        (every login naming a card, verified or not)
      → silver.device_session_associations (signed-in intervals per device)
      → consumer_current/*                (run dir + atomic manifest for Spectrum/DuckDB)
  → int_identity_resolution         (thin dbt view over the silver source; adds identity_key)
  → int_identity_changes            (current vs the live published identity_graph)
  → marketing.identity_graph        (full rebuild each run)
int_identity_shared_devices         (audit: devices used by more than one account)
```

`graph_logic.py` holds the reference graph rules. Spark uses the same
`customer_keys.py` registry allocator as the Python reference. dbt consumes the
assigned keys; it does not calculate an alternative key.

## Edges (`silver.identity_edges`)

| Edge type | From → To | Rule |
|-----------|-----------|------|
| `verified_loyalty_link` | `loyalty:{id}` ↔ `customer:{id}` | Active verified relationship at the pinned execution clock |

One edge per active (loyalty, account) pair with `first_verified_at`,
`last_verified_at` and `evidence_event_id` for the current verified interval.
The pinned [relationship contract](../../ingestion/schemas/identity_link_event.json)
is independent of clickstream; `silver.identity_link_events` preserves one
row per authoritative event, with both sides of a correction on the same row.
Effective time controls ordering, and the per-pair revision breaks ties.
Identical retries are a no-op; conflicting IDs or revisions abort the release.
Revoking the last connecting path splits a component. Earlier links and
revoked claims remain auditable. Local simulator mode can use v1.3 login
flags to generate demo edges; they are not production proof.

## Connected components

Union-find resolves all active links without a hop limit. Every known identifier is a vertex, so accounts and cards without a
verified link appear as singletons.

Component representative = priority-ordered minimum node:

1. `loyalty:*` (anchor preference — stablest identifier)
2. `customer:*` (authenticated account)

All nodes in the same component share the anchor's registry `customer_key`.
Bootstrap preserves nonconflicting old keys, but a legacy candidate is never
reused for a second anchor. Later allocations start above `100000000`.
Dormant keys can return after a split. See the [migration ADR](../decisions/ADR-010-amendment-customer-identity-lifecycle.md).
`dim_customer` distinguishes `graph_anchor_type`/`graph_anchor_value` from
`associated_loyalty_count`. The compatibility `loyalty_id` label is not an
authoritative primary card. Use `marketing.identity_graph` for all members.

## Resolution methods (`intermediate.int_identity_resolution`)

| Method | Identifier | When | Confidence |
|--------|------------|------|------------|
| `component_anchor` | loyalty_id | This loyalty is the component representative | 1.0 |
| `loyalty_member` | loyalty_id | In a component anchored by a different loyalty | 1.0 |
| `loyalty_match` | customer_id | Verified to a loyalty card | 1.0 |
| `customer_id_standalone` | customer_id | No verified card | 0.9 |

## Device-session associations (`silver.device_session_associations`)

Grain `(client_id, session_instance_id, customer_id)`: the interval an
account was signed in on a device within one session instance.

| Column | Meaning |
|---|---|
| `valid_from` / `valid_to` | First signed-in event; logout, else last signed-in event |
| `end_reason` | `logout` or `last_event` |
| `evidence` | `verified_login` (a login in the instance) or `signed_in_session` (remembered sign-in) |
| `is_ambiguous` | More than one account signed in within the instance |

`intermediate.int_identity_shared_devices` lists devices used by more than
one account, for audit. Neither feeds the graph.

## Identity changes (`intermediate.int_identity_changes`)

Full outer join of `int_identity_resolution` against the live published
`marketing.identity_graph` (`source('gold_marketing', 'identity_graph')`, so
it reads live, never the WAP pending clone). `change_type` is `added`,
`removed` or `rekeyed`, with both keys. Before the first publish every
identifier is `added`.

## Sessions and attribution (`intermediate.int_session_reconstruction`)

One row per session, rebuilt in full from canonical Silver each run.

| Events | Session key | Customer |
|---|---|---|
| Envelope 1.3+ | `(client_id, session_instance_id)` under `instance:`; the producer starts a new instance after 30 idle minutes, a logout or an account switch | See below |
| Before 1.3 | `(client_id, producer session_id)`, `is_legacy = true`. Keeps `legacy:<client_id>:<producer session_id>` when both parts are nonempty, unpadded and colon-free; otherwise uses `legacy_encoded:` | Always anonymous |

Encoded keys length-prefix each part and distinguish NULL from empty. Consumers
should treat `session_id` as opaque; modern IDs are no longer bare instance IDs.
`attribution_status` comes from `silver.device_session_associations` for the
same client and instance:

| Accounts signed in during the instance | `attribution_status` | `customer_key` |
|---|---|---|
| Exactly one (login or remembered sign-in) | `attributed` | That account's key, for every event in the session, pre-login included |
| None | `anonymous` | NULL |
| More than one | `ambiguous` | NULL |

Anonymous and ambiguous sessions stay in `fact_customer_session` and in
`summary.sessions_daily_platform.session_count`, the conversion denominator.
For a converted session, `order_id` and the intermediate `conversion_value`
come from the same first checkout, ordered by canonical event time and event ID.

Restatement:
- `fact_customer_session` delete+inserts every session whose
  `session_fingerprint` changed. The fingerprint covers the complete stored
  fact row, using NULL-aware, length-prefixed values. The same run deletes
  disappeared sessions and replaces old keys when upgrading a pending clone.
  This relies on Silver holding the full clickstream history.
- `sessions_daily_platform` is rebuilt in full.
- `finance.fact_sales` reprocesses any day whose stored `customer_key` no
  longer matches the line's loyalty_id key.

## Consent

Consent needs an explicit statement for each purpose (marketing, analytics).
Nothing is inferred: loyalty membership and signing in are not consent.

- `intermediate.int_consent_events` holds one row per statement and purpose,
  from signed-in envelope 1.3+ events whose flag is a boolean with a
  `consent_source` (the Spark contract quarantines any other 1.3 consent
  flag). Pre-1.3 flags carry no source and are ignored.
- `intermediate.int_customer_consent` takes the latest statement per account
  and purpose, breaking timestamp ties in favor of a revoke. Every linked
  account must grant the purpose for a combined profile to qualify.
- Serving evaluates `marketing_consent` and the published eligibility lease
  at read time. A successful Marketing publish applies a revoke; a stalled
  refresh expires the old eligibility rather than serving it indefinitely.
  Financial processing remains independent. See [Customer consent](customer-consent.md).

## RFM and order reconciliation

- `int_customer_financial_activity` maps the committed daily purchase and
  refund tables through the current loyalty-to-customer graph. It reconciles
  mapped, unmapped, and anonymous activity against the same finance release.
- `int_rfm_scoring` uses pre-refund sales for the monetary score. Scores
  run 1 to 5, where 5 is the most recent, most frequent or highest spend.
  Recency is measured from the finance release's latest recognized sale
  date, including anonymous sales. The same release and mapping replay to
  the same business measures.
- Customer 360 exposes pre-refund sales, recognized refunds and
  refund-adjusted historical spend separately. It carries the daily finance
  release separately from the hourly profile update. Financial attributes
  come from mapped activity even when the profile is ineligible for RFM.
  `total_lifetime_value` remains historical pre-refund sales, and churn risk
  is a heuristic. See the
  [loyalty finance example](./loyalty-finance.md).
- Online checkouts are observations, not revenue. `int_order_reconciliation`
  lists one row per `order_id`, using the first checkout by event time and event
  ID so the timestamp, session and cart value all come from one event. A session
  can observe multiple orders. POS has no `order_id` yet, so every order is
  `unconfirmed`; matching needs a POS contract change.

## Customer 360 output chain

```
bronze.clickstream_records + committed POS loyalty manifest + pinned link events
  → Spark identity job → silver.identity_resolution (Iceberg)   [ADR-010]
                           → consumer_current/identity_resolution (Parquet)
  → int_identity_resolution (thin view over the silver source)
  → int_session_reconstruction → fact_customer_session
  → int_customer_financial_activity ← published daily loyalty purchases + refunds
  → int_rfm_scoring (confirmed purchases and pre-refund sales)
  → int_consent_events → int_customer_consent
  → dim_customer
  → int_order_reconciliation (checkout observations, unconfirmed)
  → identity_graph
  → Marketing WAP + control.customer_360_publication
  → customer_360_view (customer × session)
  → serving.customer_360_serving (one row per customer, sessions rolled up)
```

The grouped Silver pointer is `consumer_current/releases/clickstream.json`.
Its execution ID, exact file sets and Iceberg snapshot IDs identify the
canonical events, duplicates, quarantine, identity mapping, edges, claims,
link evidence and device associations together. The local bridge verifies
paths belong to that attempt before loading the tables and writes the pinned
execution ID to `silver.customer_identity_release` in the same transaction.
Spectrum per-table manifests are a compatibility interface; Marketing
rejects differing row-level attempt IDs. Direct per-table readers do not get
a cross-table transaction from Spectrum.

## Propagation demo

`scripts/local/demo_identity_change.py` publishes an account with an unverified
card and two in-store purchases, then verifies the account to both cards. The
lower card stays the anchor. The next build rekeys the account and the higher
card, restates the account's session, rekeys that card's POS lines and drops
the old keys from `dim_customer`. `int_identity_changes` reads the published
`identity_graph`, so the first phase is published before the second is built.

### Alice's loyalty links, late Finance release, and historical sale rekey

Customer 360 gives Alice credit for purchases in the latest committed Finance
release using the loyalty links approved for the hourly run. The purchase date
and the session date can move independently.

```text
Approved links + committed POS loyalty extract -> Spark identity mapping
Daily POS delivery -> Finance WAP -> committed purchases and refunds by loyalty ID
                     Both inputs -> join by loyalty ID -> Marketing WAP -> serving
Marketing WAP -> publish identity graph and align live fact_sales.customer_key
Finance WAP   -> align incoming fact_sales.customer_key to live Marketing graph
```

This example uses the local lifecycle in authority mode. Times are UTC and
refer to scheduled runs unless marked as publication times. Assume Alice has
one eligible Dec 13 session, consent stays valid, and there are no refunds.

The Dec 13 daily Finance run publishes `F12` at 01:22, covering deliveries
through Dec 12. The following are selected rows from
`finance.loyalty_purchase_daily`. `F13` retains the three `F12` rows and adds
the Dec 13 sale after a delayed publication on Dec 14 at 02:25.

| First release with row | `date_key` | `loyalty_id` | `transaction_count` | `net_revenue` |
|---|---:|---|---:|---:|
| F12 | 20261120 | L800 | 1 | 40.00 |
| F12 | 20261210 | L500 | 1 | 50.00 |
| F12 | 20261212 | L500 | 1 | 120.00 |
| F13 | 20261213 | L999 | 1 | 25.00 |

1. **Alice adds L999.** Alice swipes L999 at 11:00 on Dec 13. Her 14:00
   Marketing run sees account `C101` linked to `L500`. The 15:00 run also pins
   the authority's approved `C101`–`L999` link. Both cards now map to key
   `1001`, still anchored on `L500`. The link is usable before the new POS
   delivery because approved links supply both identifiers to the graph.
   `F12` contains Alice's two `L500` purchases, so her spend stays 170.00.
2. **An old sale moves to Alice's profile.** The Dec 13 16:00 run pins an
   approved link from `C101` to `L800`, which previously had its own key
   `1008`. Marketing attributes the existing 40.00 `L800` purchase in `F12`
   to `1001`, raising Alice's total to 210.00. When Marketing publishes the
   new graph and customer dimension, the same WAP transaction changes the
   live `finance.fact_sales.customer_key` to `1001`. This keeps the sales
   line pointing to a published customer when `1008` leaves `dim_customer`.
   The purchase amount and Finance release `F12` stay the same.
3. **Finance is late.** The Dec 14 02:00 run still reads `F12` because the
   01:15 Finance run has yet to publish. The POS loyalty extract has its own
   publication boundary. Spark can pin an older complete extract or a newer
   complete extract while `F12` remains live. A missing required file or
   invalid extract fails the identity run. After `F13` publishes at 02:25,
   the 03:00 Marketing run includes the 25.00 `L999` purchase.

Selected `serving.customer_360_serving` rows after each run publishes. Each
row has `customer_key = 1001`, `session_count = 1`, and
`last_session_date_key = 20261213`. With zero refunds, `refund_adjusted_spend`
equals `sales_before_refunds` in this example.

| Marketing run (UTC) | `finance_release_id` | `finance_coverage_through_date_key` | `sales_before_refunds` | `purchase_frequency` | `last_purchase_date` |
|---|---|---:|---:|---:|---|
| Dec 13 14:00 | F12 | 20261212 | 170.00 | 2 | 2026-12-12 |
| Dec 13 15:00 | F12 | 20261212 | 170.00 | 2 | 2026-12-12 |
| Dec 13 16:00 and Dec 14 02:00 | F12 | 20261212 | 210.00 | 3 | 2026-12-12 |
| Dec 14 03:00 | F13 | 20261213 | 235.00 | 4 | 2026-12-13 |

Finance coverage comes from the committed delivery. `last_purchase_date`
comes from Alice's mapped purchases, and `last_session_date_key` comes from
her served sessions. An hourly refresh alone leaves Finance coverage unchanged.

At 02:25, Finance WAP aligns the incoming sales rows to the live Marketing
graph before committing `F13`. If a pending sales row still carries `1008`,
the alignment keeps that older key from reappearing in the live fact. During
a normal incremental dbt build, `stale_days` also picks up any remaining key
mismatches and rebuilds those dates from retained POS data, including dates
outside the regular lookback. An explicit POS restatement uses the operator's
selected range.

| Live `finance.fact_sales` | Finance release | `transaction_id` | `line_item_number` | `date_key` | `loyalty_id` | `customer_key` | `net_revenue` |
|---|---|---|---:|---:|---|---:|---:|
| Before Dec 13 16:00 Marketing run publishes | F12 | T800 | 1 | 20261120 | L800 | 1008 | 40.00 |
| After Dec 13 16:00 Marketing run publishes | F12 | T800 | 1 | 20261120 | L800 | 1001 | 40.00 |
| After Dec 14 02:25 Finance publish | F13 | T800 | 1 | 20261120 | L800 | 1001 | 40.00 |

The `40.00` already counts toward Alice's spend on `F12`. The only increase
in this example when Marketing consumes `F13` is the `25.00` `L999` purchase.

### Reversible Customer 360 fixture

The [dbt/WAP lifecycle check](../../tests/integration/verify_customer_360_lifecycle.py)
and [Spark release/replay check](../../tests/integration/verify_customer_spark_release.py)
exercise the stages in scratch storage. The former uses the Python graph
reference and the actual dbt models; the latter uses the hourly Spark
entrypoint and Iceberg.

1. The raw Kafka-style envelopes for `web-a` / `si-a1` are a product view
   (10:00, anonymous), login (10:01, `C1001`), checkout (10:03,
   `ORDER-ABCDEF123456`, 95.00) and logout (10:04). Bronze keeps the original
   bytes, Kafka offsets and ingestion time. The pinned snapshot supplies
   four distinct canonical events, with no duplicates or quarantine.
2. The POS manifest commits the `L1001` and `L2002` loyalty evidence. Initial
   verified relationships connect `C1001` to `L1001`, and `C2002` and `C2003`
   to `L2002`. Only the pinned authority decisions form active edges.
   The components get the registry keys of `loyalty:L1001` (A) and
   `loyalty:L2002` (B). `int_identity_changes` captures added and rekeyed IDs.
3. The device association is `(web-a, si-a1, C1001)`. It attributes the
   entire four-event session to A, including the pre-login product view.
   Duration is 240 seconds, product views 1, conversion true. Checkout 95.00
   remains an observation, with no confirmed digital revenue.
4. The Finance release carries L1001 purchases of 46.00 (one), 75.00 (two)
   and 50.00 (one), and two recognized 23.00 refunds against the 46.00 sale.
   L2002 carries one 22.00 purchase. The mappings yield A
   **171/46/125/4** and B **22/0/22/1** (sales/refunds/adjusted/purchases).
   RFM uses pre-refund sales; `dim_customer` carries the independent financial
   amounts. A's account grants marketing and analytics; B's lack of unanimous
   grants denies those purposes. WAP publishes the dimension, graph, session
   fact and Marketing control together; serving shows only eligible A.
5. Evidence E104 verifies `C2002` to `L1001`. The same Finance release maps
   to one profile at A's key: **193/46/147/5**. B's session restates to A, but
   the merged profile cannot use A's consent for the other accounts. E105
   revokes the bridge; the two groups and original keys return, with no
   duplicated or lost money or sessions.
6. Voiding the 46.00 sale makes both dependent refunds ineligible; a new
   Finance release yields **147/0/147/4**. A later marketing revoke removes A
   from serving after publication without altering retained financial facts.
   A failed publication leaves only the previous lease, which expires.
7. Replay pins the earlier Bronze, evidence and registry. The original
   Finance fixture is retained in a separate scratch database; running the
   historical candidate there yields the initial profiles without changing
   current Marketing. A recorded ID does not substitute for retained data.

## Out of scope (P2 / ADR)

- Probabilistic device graph and cross-device inference
- Email / PII ingest (`email_hashed` column reserved; no hash pipeline yet)
- Production issuer/IAM, availability targets and revocation latency from source
- identity_graph TTL enforcement (data freshness — old relationships should expire)
