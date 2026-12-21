# 1. Business requirements

V2 demonstrates reconciled finance, daily store stock, and consent-aware
customer analytics. The **demo** uses daily freshness. This is not a decision
to remove the V1 hourly inventory or Customer 360 services.

| Decision | Demo acceptance | Production decision still needed |
|---|---|---|
| Recognize sales, discounts and refunds | T+1 by store and currency. Refund recognized on return business date and traceable to original line. Voids remain in detail, excluded from recognized amounts. Two stores may reuse a transaction ID. | Revenue recognition rules and per-currency control tolerances (demo: zero variance). |
| Explain financial changes | Same source revision produces the same results. A newer revision restates the original period exactly once. Reconciliation checks amounts **and** row counts before publication. | Source ID scope, correction authority, POS cutoffs, business-day calendars and FX policy. |
| Know daily closing stock | Opening stock plus signed canonical movements per store/product/date. Carry balances across quiet days. Late movements propagate through later days. | Authoritative count resets, stockout duration, replenishment thresholds and whether provisional hourly inventory is required. |
| Understand customers without leaking data | Recognize purchases by durable customer ID and sessions by effective verified account mapping. Unmapped sessions stay anonymous. Deny missing/withdrawn consent at the demo cutoff; no activations, contact fields or exports. | Identity ownership and approved merge rules, consent-at-use SLA, retention, RFM and whether hourly Customer 360 is required. |
| Recover independently | A failed/missing inventory or marketing delivery cannot block an independently valid finance release. A failed gate leaves that domain's prior release intact. | Cloud scheduling and release ownership by domain. |

Dates in source files are authoritative business dates. The generated inputs
use a common UTC fixture calendar; UTC timestamps in sessions and consent
apply through the included date. No implicit local-to-reporting currency
conversion or summation across currencies. Live reservation, website
personalization, near-real-time marketing, and enterprise identity master
management are outside this demo.
