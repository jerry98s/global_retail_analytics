# V1 baseline

The V1 release reference is the immutable
[`0d6db0d` commit](https://github.com/jerry98s/global_retail_analytics/tree/0d6db0d763e8dcad25d8f34113947d24b6c87f48).
Its [README](https://github.com/jerry98s/global_retail_analytics/blob/0d6db0d763e8dcad25d8f34113947d24b6c87f48/README.md)
and [evidence ledger](../evidence/README.md) preserve the streaming demo, replay
procedures, and recorded results. The existing AWS main implementation and
local streaming branch are not retired by the V2 demonstration.

| V1 workflow | Main writers | Consumer / output |
|---|---|---|
| Warehouse daily batch | POS/returns Python loader, Spark inventory, dbt finance, WAP | Redshift finance sales, returns, inventory snapshots and inventory publication control |
| Marketing hourly Customer 360 | Spark clickstream and identity, dbt marketing, WAP | Silver canonical clickstream and identity exports, Gold sessions and customer analytics |
| Catalog daily product SCD2 | dbt catalog refresh and WAP | Shared historical product key lookup |
| Streaming Flink jobs | Raw Kafka capture and hourly inventory aggregation | Iceberg Bronze and provisional hourly Silver inventory |
| Quality hourly checkpoint | Great Expectations | Silver event validation evidence |
| Lakehouse maintenance | Spark | Iceberg data files and snapshot maintenance |

See the [V1 architecture](../../ARCHITECTURE.md) for the actual tables and
[operating environments](../ENVIRONMENTS.md) for existing entry points. Two
places to simplify are the provisional/canonical inventory combination and the
separate runtime for Silver quality checks. Flink's provisional result and
Spark's canonical history are not interchangeable. V1 `main` already replaces
GraphFrames with bounded union-find for identity components; older local
evidence used GraphFrames.

The ledger records 1,453 sales lines matched 1:1, 19,633 identity rows and
3,431 consent-gated customer/session rows for the August 2026 local run.
Those are historical observations, not measurements of the pinned commit.
Published inventory balances, finance amounts and runtime/resource figures for
a matched V1/V2 workload have not been captured. V2's fixtures are a proof of
specific correctness scenarios, not a financial or operational parity claim.
Do not use these results to estimate AWS savings.
