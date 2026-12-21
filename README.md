# Global Retail Analytics Platform

[![CI](https://github.com/jerry98s/global_retail_analytics/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/jerry98s/global_retail_analytics/actions/workflows/ci.yml)

A retail warehouse with three data products and different freshness and
correctness requirements:

| Consumer | Source and delivery | Published result |
|---|---|---|
| Finance | Daily POS sales and returns Parquet; Redshift Spectrum and dbt | `finance.fact_sales` and `finance.fact_returns` at line grain; auditable voids, refunds on the return date, and historical product attributes |
| Store operations | Kafka inventory; Flink for provisional hourly movement, Spark for reconciled history | `finance.fact_inventory_snapshot` and `serving.inventory_current_position`; recent observations are distinguishable from published balances |
| Marketing | Kafka clickstream and committed POS loyalty IDs; Spark identity and dbt | Hourly sessions, RFM and consent-gated Customer 360; only verified links merge customers and devices never do |

Flink retains raw Kafka records in Iceberg. Spark reads pinned inputs and
promotes canonical Silver data. Airflow schedules the jobs, and dbt tests gate
atomic Gold publication. Great Expectations checks Silver contracts.
MetricFlow defines dashboard metrics; Streamlit queries the compiled SQL.
See the [end-to-end architecture](ARCHITECTURE.md) and
[dimensional grains](docs/data-model/dimensional-model.md).

## Quick start

| Branch | Use | Start |
|---|---|---|
| `main` | AWS dev/prod code and offline checks | [Set up the offline checks](docs/ENVIRONMENTS.md#offline-checks-main). Follow the [dev cloud runbook](docs/runbooks/dev-cloud-test-run.md) for a controlled AWS test. |
| `local-testing-version` | Docker Kafka/Flink/Spark, local Iceberg and DuckDB | [Local setup](docs/ENVIRONMENTS.md#local-laptop--not-terraform); run the command below **from that branch**. |

With Docker and PowerShell, from `local-testing-version`:

```powershell
uv sync --group dev
.\scripts\local\run_local_stack.ps1 -Task all
```

Default `-DbtSource iceberg` reads the local pipeline outputs; `-DbtSource seeds`
is a fixture path, not end-to-end evidence. The cloud `-Task all` is an
infrastructure and streaming smoke test, not a Gold run.

## Evidence and limits

The [verification ledger](docs/evidence/README.md) records local end-to-end,
replay, dbt and CI evidence separately. The August 2026 local run verified raw
stream capture, POS-to-sales line counts, Spark identity and Gold publish.
That run used an earlier identity implementation; current `main` uses
bounded union-find. No completed AWS end-to-end deployment, sustained load
test or measured cloud bill is recorded.

![Streamlit dashboard from a recorded local run](docs/evidence/screenshots/01-dashboard-overview.png)

## Engineering reference

- [Environment differences and commands](docs/ENVIRONMENTS.md)
- [Data contracts](ingestion/schemas/), [models](docs/data-model/) and
  [architecture decisions](docs/decisions/)
- [Cloud warehouse setup](docs/REDSHIFT.md) and [operational scripts](scripts/README.md)
- [Bronze replay](docs/runbooks/bronze-replay.md),
  [inventory publication and recovery](docs/runbooks/inventory-publication.md)
  and [the other runbooks](docs/runbooks/)
- [Maintenance audit](docs/maintenance-audit.md)

[MIT license](LICENSE)
