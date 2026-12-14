# Customer 360 consent and serving

A merged profile is eligible for a purpose only when every account in its
current identity component explicitly grants that purpose. Linking an account
to a loyalty card does not transfer consent from another account.

## What counts as evidence

`intermediate.int_consent_events` extracts one row per event and purpose from
canonical clickstream. A statement needs an identified account in the current
identity graph, a v1.3+ session instance, a JSON boolean for the purpose, and a
non-blank `consent_source`. Legacy flags, anonymous activity and loyalty
membership are not consent.

`intermediate.int_customer_consent` selects the latest statement by event time
for each account and purpose. A revoke beats a grant at the same event time;
event ID breaks any remaining tie. It checks every account currently mapped to
the customer, including accounts that have never made a statement. A component
without accounts, a missing statement or an explicit revoke denies that purpose.
Marketing and analytics are evaluated independently.

- If account A revoked marketing at 09:00 and account B granted it at 12:00,
  their merged profile is denied. B cannot override A's decision.
- If A later re-grants marketing and B's grant still stands, marketing is
  granted. If only B granted analytics, analytics remains denied.
- If a third account joins that component without a statement, the component
  no longer has unanimous consent. A loyalty-only component is also denied.

The intermediate flags are boolean. For a grant, the existing `_consent_at` and
`_consent_source` fields identify the newest winning grant. For an explicit
denial, they identify the newest winning revoke. If denial is solely due to
missing evidence, both are NULL. `linked_account_count` and each purpose's
`_granted_account_count` show how many accounts were required and how many
granted. These evidence fields are not added to the serving views.

## The published eligibility window

Marketing's `dim_customer` candidate records
`marketing_eligibility_checked_at`, the UTC start of the dbt invocation that
built it, and `marketing_eligibility_expires_at`, that time plus the positive
integer dbt variable `marketing_eligibility_horizon_hours` (default: `2`).
The candidate retains both values when published. Neither the timestamp of a
consent event nor the later time at which WAP publishes the candidate starts or
extends the window.

`marketing.customer_360_view` uses only published `dim_customer` and
`fact_customer_session` rows. It requires `marketing_consent = true` and
`checked_at <= now < expires_at` on every read. A missing timestamp, future
check, or expired lease hides the row. `serving.customer_360_serving` rolls up
only those visible rows and still returns one row per eligible customer; its
columns do not change. An eligible customer without sessions still appears
with a zero session count.

A revoke is reflected when a new candidate containing it is published. If a
run fails to publish, the old row can remain visible only until its existing
window expires; a late publication cannot restart an expired window. This
limits the age of published decisions, not the lag or completeness of the
upstream consent source. DuckDB's clock is fixed within a transaction; readers
should use fresh queries rather than keep transactions open across reads.

This gate covers the two Customer 360 views. It does not alter access to
underlying tables, change aggregate dashboard metrics, or invalidate results
already fetched. Consumers of the row-level views should requery rather than
cache visible profiles across the expiry boundary.

The aggregate dashboard's grant count is a count at publication, not
present eligibility. `summary.consent_identity_daily` describes session
attribution, not consent evidence; the name is retained for existing reports.
Segment counts and pre-refund sales are customer-grain reporting aggregates,
not contact or export lists. Do not sum financial fields from the
customer-by-session view or add distinct customer counts across platforms.

Serving does not prove that the account assertion or consent origin was
authenticated at ingestion. Production must restrict producer credentials and
validate consent collection, role separation, allowed purposes, retention,
erasure/redaction and downstream cache or extract revocation. A filtered view
does not implement those controls or demonstrate compliance.
