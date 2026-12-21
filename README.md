# Global Retail Analytics V2

A daily retail warehouse demo for reconciled sales and refunds, historical
store inventory, and consent-aware customer analytics. Python delivers
versioned Parquet batches. dbt builds and audits finance, inventory and
marketing candidates in DuckDB, then publishes each domain independently.
No Docker, Java, AWS credentials or streaming services are needed.

## Run the demo

From the repository root with Python 3.11+ (including `venv`) and Make:

```bash
make setup
make generate
make run
make report
```

The first release shows two stores using the same POS transaction ID,
inventory carrying through quiet days, and one customer eligible at the
December 10 fixture cutoff.

```bash
make run VERSION=2
make report
make reconcile
make run VERSION=2
```

The second release restates an old MYR sale from 9,000 to 8,500 in minor
units, recognizes a 2,000 refund on the return date, and corrects closing
stock from 114 to 111 units. A consent withdrawal removes the customer from
eligibility without deleting their activity. The final rerun reports
`unchanged` for the same delivery. Amounts in different currencies are never
added together.

Use `make test` for the real dbt/DuckDB regression suite, including a
reconciliation failure with matching row counts, a missing marketing input,
and rollback after a simulated mid-publication failure. Run one domain with
`make run DOMAIN=finance VERSION=1`; use `DEMO_ROOT=.local/another-demo` for an
independent run. DuckDB outputs, release metadata and per-run dbt evidence
stay under `.local/demo-v2/` by default.

On Windows without Make, create a venv, install `demo/requirements.txt`, and
run `python -m demo.pipeline generate`, `python -m demo.pipeline run` and
`python -m demo.pipeline report` from that venv. The second release is
`python -m demo.pipeline run --version 2`.

## Design and scope

1. [Business requirements](docs/v2/business-requirements.md)
2. [Source contracts](docs/v2/source-contracts.md)
3. [Logical dimensional model](docs/v2/logical-model.md)
4. [Physical execution and migration gates](docs/v2/architecture.md)

This is the warehouse-first baseline on synthetic data. It does not claim
AWS performance, V1 data parity, or live marketing eligibility. See
[local verification results](docs/v2/evidence.md). The original
streaming platform, cloud setup and evidence are preserved in the
[V1 archive](README-v1.md) and [pinned baseline](docs/v2/baseline.md).
