# ADR-010 amendment: Reversible identity and stable warehouse keys

**Scope:** Customer 360 on `local-testing-version`. This amendment defines the
identity writer and local release boundary; it is not evidence of deployment.

## Decision

- Spark still computes full connected components. `loyalty:` sorts ahead of
  `customer:`, then the minimum namespaced identifier is the graph anchor.
  A component receives its warehouse key from the retained registry.
- Each anchor ever assigned a key keeps its positive BIGINT in an append-only
  registry, even while dormant in a merged component. Reusing an anchor after
  a split restores its key. Current component membership is not historical
  membership; use the corresponding retained release for point-in-time work.
- Only a separately pinned relationship manifest controls authoritative edges.
  Simulator login flags work only when the local runner explicitly enables
  simulator mode. `silver.loyalty_link_claims` retains client claims but does
  not confer authority. Devices never become edges. An authority that operates
  in production must be provisioned and validated independently; this branch
  provides the executable fixture contract, not such an issuer.

| Option | Collision and replay behavior | Migration and operation |
|---|---|---|
| Wide integer hash with a conflict guard | Deterministic from the anchor; can still collide and would have to stop on conflict. | Portable BIGINT; changing the formula would rekey most existing facts. |
| Deterministic UUID | Very unlikely collision, not a uniqueness guarantee; still changes when the anchor changes. | New physical type or string in several joins and serving tools; bulk rekey. |
| Separate stable external ID and warehouse key | Can retain external handles with an explicit alias history; splitting still needs policies about handles and ownership. | Adds another identifier, new consumer contracts and lifecycle management. |
| **Persisted BIGINT registry** | Unique in both directions; replay pins the generation. The elected component anchor's key wins a merge and archived anchor keys can return on a split. | Retains nonconflicting legacy keys and current join types; requires retained generations and serialized commits. |

## Migration and failure behavior

1. Keep the last published identity graph and Finance release available. Run
   an isolated candidate against the selected Bronze and POS manifest inputs.
   The first scheduled generation seeds the previous complete Silver release's
   representatives if one exists, including those now dormant, and keeps the
   legacy MD5 candidate wherever unambiguous. On a fresh lake it seeds the
   first successful graph.
   For an actual historical collision, the lexicographically first active
   anchor retains that key; every other anchor receives a distinct key above
   `100000000`. For example, `customer:C08525` and `customer:C13180` previously
   both produced `57368506`; only the former retains it if both are active
   at bootstrap. Legacy keys for anchors already dormant at bootstrap are
   unknown unless previously backfilled.
2. Verify `int_identity_changes`, the candidate graph and the session/customer
   foreign keys. Rebuild the customer dimension and Marketing summaries from
   the mapped candidates. Session keys change to the client-scoped format;
   the pending fact removes superseded keys when it replaces session rows.
3. Reconcile POS `fact_sales.customer_key` by `loyalty_id` against the same
   committed graph, including NULL, removed, merged and split assignments.
   Do not infer the POS key from a previous numeric customer key.
   Finance remains the owner of recognized sales/refunds and publishes the
   same loyalty-grain aggregates unless the underlying sale or return changed.
4. Review the WAP receipt and remediate extracts that cached old foreign keys.
   The customer-grain serving view is the financial aggregation surface.
   Its consent lease is evaluated at read time; neither a Spark completion
   nor an unaudited candidate is a Marketing release.

Allocation validates both directions and uses a conditional create per
generation. A failed candidate may reserve keys but cannot reuse them or change
the grouped release pointer. Retain the registry independently of Iceberg
snapshot expiry; deleting the registry and re-bootstrapping against later
inputs is not a recovery procedure. The JSON backend is driver-resident and
rejects more than 500,000 retained anchors. Measure capacity, Redshift type
compatibility, Spectrum reader isolation and S3 permission/retention before a
production rollout.

## Trust and scheduling

The fixture contract uses `local-loyalty-authority` as its source label.
That label is not a credential. The expected digest is obtained separately
from the file and supplied by the runner. A correction contains both the
revoked and verified pair (a revision on each); its event ID is the evidence
reference. A new accepted manifest cannot rewrite the prior accepted
history, and a scheduled run cannot switch back to simulator mode after
publishing authority evidence.

For a local Docker fixture, put an immutable manifest under the ignored
warehouse bind mount, set `SPARK_IDENTITY_LINK_MANIFEST` to its
`/tmp/iceberg/...` container path and `SPARK_IDENTITY_LINK_SHA256` to the
operator-approved lowercase digest. Without those settings the local stack
explicitly uses the simulator's deterministic account/card claims. For a
future cloud rollout, the hourly submitter reads `identity_link_manifest_uri`
and `identity_link_manifest_sha256` from Airflow configuration and fails if
they are absent. Provision an authoritative issuer, restrict S3 write
access to it, and restrict who can update the independently obtained pin.
Test a role-isolated rollout before using this path in production.
