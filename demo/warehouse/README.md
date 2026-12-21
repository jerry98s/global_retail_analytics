# Retail demo warehouse

The local publisher loads typed tables into `bronze` in a disposable DuckDB
candidate. It supplies a `retail_demo` DuckDB profile (target `local`, schema
`main`) and invokes one domain at a time:

```shell
dbt build --profiles-dir "$PROFILE_DIR" --target local \
  --select tag:finance --vars '{"cutoff":"2026-01-04"}'
```

Use the same command with `tag:inventory` or `tag:marketing`. The cutoff date
is inclusive, including timestamps through the end of that UTC date. The
publisher copies only the domain's public tables after a successful build.

| Domain | Public tables and grains |
|---|---|
| Finance | `fact_sales`: store/transaction/line; `fact_returns`: store/return/line; `finance_daily`: date/store/currency |
| Inventory | `inventory_daily`: date/store/product, with balances carried forward on days without movement |
| Marketing | `fact_sessions`: one per session, with null `customer_id` for anonymous sessions; `customer_360` and `marketing_eligible`: one per customer and per eligible customer, respectively |

`main.finance_reconciliation` is candidate-only evidence: one row per
date/store/currency/metric. A null value on one side indicates a missing grain
on that side when the inputs meet their contracts. The reconciliation test
fails on any mismatch without dropping the evidence table.

Marketing reads `bronze.customer_purchases`, a projection of previously
published nonvoid finance lines with a customer. Identical projected lines
still count toward spend. Orders are distinct by store and transaction, and
the internal `customer_spend` view never combines money across currencies.
