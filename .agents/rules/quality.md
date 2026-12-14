---
trigger: glob
description: Great Expectations checkpoints, datasources, and run commands
globs: "**/quality/**"
---

# Data quality

No Soda project. Great Expectations **0.18.21** (`pyproject.toml`).
Config root: `quality/great_expectations/`.

GE checks the canonical Silver event contract only. Gold tables are gated by
dbt tests in each owning DAG's WAP audit; do not add Gold GE suites.

Do not run `great_expectations checkpoint run`. GE 0.18 cannot override
`runtime_parameters.query` or interpolate env vars inside checkpoint SQL.
`scripts/common/run_ge_checkpoint.py` and `scripts/local/run_ge_local.py` load
the YAML and call `context.get_validator`.

## Checkpoints

| Checkpoint | Engine | When |
|---|---|---|
| `silver_events_local` | DuckDB, Pandas batches | `python scripts/local/run_ge_local.py` |
| `silver_events_daily` | Redshift datasource `redshift_gold` (`RS_SQLALCHEMY_URL`) | `python scripts/common/run_ge_checkpoint.py --ge-root quality/great_expectations --checkpoint silver_events_daily` |

Local SQL must stay DuckDB-portable: no `TO_CHAR` or `DATEADD`.

## Traps

- Do not execute the local checkpoint through datasource `duckdb_local`. GE 0.18 SqlAlchemy + duckdb-engine raises `MetricResolutionError`. The local runner loads each query into a Pandas batch.
- `quality/great_expectations/uncommitted/` is validation output. Do not commit it.
