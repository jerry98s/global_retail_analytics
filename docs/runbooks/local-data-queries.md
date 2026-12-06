# Local Data Query Runbook

Use this runbook after the local Kafka/Flink stack has produced data into the
Docker-backed Iceberg warehouse.

## Local fidelity note (Flink Iceberg → dbt DuckDB)

Local default path reuses Flink Iceberg Parquet for dbt:

| Source | Upstream | Local dbt input |
|---|---|---|
| `bronze.clickstream_events` | Flink `clickstream_bronze_job` | `.local/iceberg/...` Parquet |
| `bronze.inventory_events` | Flink `inventory_bronze_job` | `.local/iceberg/...` Parquet |
| `silver.inventory_hourly` | Flink `inventory_silver_job` (1‑min window locally) | `.local/iceberg/...` Parquet |
| `bronze.pos_transactions` | `generate_pos_parquet --output-dir` (no local Flink POS job) | `.local/iceberg/bronze/pos_transactions/` |
| `bronze.pos_returns` | `generate_pos_returns_parquet` from the POS files, same `-Task pos-parquet` run | `.local/iceberg/bronze/pos_returns/` |
| `finance.dim_date` / `dim_store` | No stream | **dbt seeds only** |

The same `-Task pos-parquet` run commits
`.local/iceberg/bronze/pos_loyalty_ids/manifest` with the sales and returns
file hashes and the immutable loyalty file list. After changing a POS
delivery, run this task with the corrected dates as a restatement before
running Spark or dbt. The first run with this format indexes existing sales
partitions alongside the requested dates.

```powershell
.\scripts\local\run_local_stack.ps1 -Task up
.\scripts\local\run_local_stack.ps1 -Task topics
.\scripts\local\run_local_stack.ps1 -Task flink          # start BEFORE simulate
.\scripts\local\run_local_stack.ps1 -Task simulate
.\scripts\local\run_local_stack.ps1 -Task pos-parquet    # sales, returns, and loyalty ids before identity resolution
.\scripts\local\run_local_stack.ps1 -Task spark
.\scripts\local\run_local_stack.ps1 -Task dbt            # -DbtSource iceberg (default)
```

Fixture CSV bronze/silver seeds remain for CI identity scenarios:

```powershell
.\scripts\local\run_local_stack.ps1 -Task dbt -DbtSource seeds
```

## Prerequisites

```powershell
.\scripts\local\run_local_stack.ps1 -Task up
.\scripts\local\run_local_stack.ps1 -Task topics
.\scripts\local\run_local_stack.ps1 -Task flink
.\scripts\local\run_local_stack.ps1 -Task simulate -ClickstreamEventsPerSecond 500 -ClickstreamDurationSeconds 30
```

The queries below run Python inside the `flink-taskmanager` container, so your
host machine does not need `pyarrow`, `pandas`, or `duckdb` installed. The
compose file path is `infra/docker/compose/docker-compose.yml`.

For brevity in the snippets, the `docker compose` invocation is shown as:

```powershell
docker compose -f infra/docker/compose/docker-compose.yml exec -T flink-taskmanager python3 -c "<python>"
```

## Overview

```powershell
docker compose -f infra/docker/compose/docker-compose.yml exec -T flink-taskmanager python3 -c "
from pathlib import Path
import pyarrow.parquet as pq
for name, path in {
    'clickstream_events': Path('/tmp/iceberg/bronze/clickstream_events/data'),
    'inventory_hourly': Path('/tmp/iceberg/silver/inventory_hourly/data'),
}.items():
    files = sorted(path.glob('*.parquet'))
    print(f'{name}: {len(files)} parquet files')
    if files:
        t = pq.read_table([str(f) for f in files])
        print(f'  rows: {t.num_rows}')
        print(f'  columns: {\", \".join(t.column_names)}')
"
```

For a summary-only view (counts but no sample rows), drop the `head()` calls in
the cells below.

## Clickstream Queries

Count rows and summarize event types:

```powershell
docker compose -f infra/docker/compose/docker-compose.yml exec -T flink-taskmanager python3 -c "
from pathlib import Path
import pyarrow.parquet as pq
click = pq.read_table([str(f) for f in Path('/tmp/iceberg/bronze/clickstream_events/data').glob('*.parquet')]).to_pandas()
print('rows:', len(click))
print(click.groupby('event_type').size().sort_values(ascending=False).to_string())
"
```

Summarize events by platform:

```powershell
docker compose -f infra/docker/compose/docker-compose.yml exec -T flink-taskmanager python3 -c "
from pathlib import Path
import pyarrow.parquet as pq
click = pq.read_table([str(f) for f in Path('/tmp/iceberg/bronze/clickstream_events/data').glob('*.parquet')]).to_pandas()
print('rows:', len(click))
print(click.groupby('platform').size().sort_values(ascending=False).to_string())
"
```

Show checkout-related events (limit 20):

```powershell
docker compose -f infra/docker/compose/docker-compose.yml exec -T flink-taskmanager python3 -c "
from pathlib import Path
import pyarrow.parquet as pq
click = pq.read_table([str(f) for f in Path('/tmp/iceberg/bronze/clickstream_events/data').glob('*.parquet')]).to_pandas()
checkouts = click[click['event_type'].isin(['checkout_start', 'checkout'])]
print('checkout rows:', len(checkouts))
print(checkouts[['event_time', 'event_type', 'session_id', 'customer_id', 'platform', 'properties']].head(20).to_string(index=False))
"
```

Show sample clickstream rows (limit 10):

```powershell
docker compose -f infra/docker/compose/docker-compose.yml exec -T flink-taskmanager python3 -c "
from pathlib import Path
import pyarrow.parquet as pq
click = pq.read_table([str(f) for f in Path('/tmp/iceberg/bronze/clickstream_events/data').glob('*.parquet')]).to_pandas()
print(click.head(10).to_string(index=False))
"
```

## Inventory Queries

Show inventory totals (hourly deltas, NOT running balances):

```powershell
docker compose -f infra/docker/compose/docker-compose.yml exec -T flink-taskmanager python3 -c "
from pathlib import Path
import pyarrow.parquet as pq
inv = pq.read_table([str(f) for f in Path('/tmp/iceberg/silver/inventory_hourly/data').glob('*.parquet')]).to_pandas()
print('rows:', len(inv))
print(inv[['qty_delta_hour', 'qty_received_hour']].sum().to_string())
"
```

Show highest inventory snapshots by hourly delta (limit 20):

```powershell
docker compose -f infra/docker/compose/docker-compose.yml exec -T flink-taskmanager python3 -c "
from pathlib import Path
import pyarrow.parquet as pq
inv = pq.read_table([str(f) for f in Path('/tmp/iceberg/silver/inventory_hourly/data').glob('*.parquet')]).to_pandas()
print(inv.sort_values('qty_delta_hour', ascending=False).head(20).to_string(index=False))
"
```

Show negative on-hand hourly deltas (limit 20):

```powershell
docker compose -f infra/docker/compose/docker-compose.yml exec -T flink-taskmanager python3 -c "
from pathlib import Path
import pyarrow.parquet as pq
inv = pq.read_table([str(f) for f in Path('/tmp/iceberg/silver/inventory_hourly/data').glob('*.parquet')]).to_pandas()
negative = inv[inv['qty_delta_hour'] < 0].sort_values('qty_delta_hour')
print(negative.head(20).to_string(index=False))
"
```

Show sample inventory rows (limit 10):

```powershell
docker compose -f infra/docker/compose/docker-compose.yml exec -T flink-taskmanager python3 -c "
from pathlib import Path
import pyarrow.parquet as pq
inv = pq.read_table([str(f) for f in Path('/tmp/iceberg/silver/inventory_hourly/data').glob('*.parquet')]).to_pandas()
print(inv.head(10).to_string(index=False))
"
```

## Direct File Checks

List all local Parquet files:

```powershell
docker compose -f infra/docker/compose/docker-compose.yml exec flink-taskmanager bash -lc "find /tmp/iceberg -name '*.parquet' -type f | sort"
```

Clickstream data path:

```text
/tmp/iceberg/bronze/clickstream_events/data
```

Inventory hourly (silver) data path:

```text
/tmp/iceberg/silver/inventory_hourly/data
```

## Summary layer (DuckDB after `dbt`)

After `-Task dbt`, query reusable daily rollups in `local_retail.duckdb`:

```powershell
.\.venv\Scripts\python.exe -c @"
import duckdb
con = duckdb.connect('transformation/dbt_project/local_retail.duckdb', read_only=True)
for t in [
    'summary.sales_daily_store',
    'summary.inventory_daily_product_store',
    'summary.sessions_daily_platform',
]:
    n = con.execute(f'select count(*) from {t}').fetchone()[0]
    print(f'{t}: {n} rows')
print(con.execute('select * from summary.sales_daily_store limit 5').fetchdf())
"@
```

## Finance release and Customer 360

Run the POS delivery, Spark, dbt and quality steps in the order above. The
existing Finance WAP gate publishes both daily loyalty tables and
`control.pos_financial_publication` with the source facts. Query the live
relations to inspect what the next Marketing run can use.

`-Task dbt` builds pending models. Its Marketing candidate reads the latest
live Finance release, with finance activity unavailable on a cold start.
Default `-Task quality` and `-Task all` audit and publish Finance, refresh and
publish Marketing against that committed release, then audit and publish
catalog. Scoped Marketing quality refreshes its financial models from the latest
Finance release. Replay builds pending candidates and keeps live finance intact.

```powershell
.\.venv\Scripts\python.exe -c @"
import duckdb
con = duckdb.connect('transformation/dbt_project/local_retail.duckdb', read_only=True)
print(con.sql('''
    select finance_release_id, source_delivery_id, published_at,
           coverage_through_date_key, last_purchase_date_key
    from control.pos_financial_publication
''').fetchall())
for table in ('loyalty_purchase_daily', 'loyalty_refunds_daily'):
    print(con.sql(f'select * from finance.{table} order by date_key, loyalty_id limit 5').fetchall())
"@
```

| Observation | Meaning and action |
|---|---|
| No finance control row yet | Bootstrap Finance and complete its first audited publish. An hourly run can still resolve identity, with financial attribution unavailable |
| Finance control row remains on an older version | The latest committed release is still usable. Compare its `published_at` and `coverage_through_date_key` with the expected daily delivery, then consult the failed execution or data checks |
| Expected sales or return partition is absent | Recover the delivery. A deliberately empty partition is a delivered zero-row Parquet file. For a corrected date with no sales, also pass the date using `-RestateEmptyDates` |
| The committed extract is missing or fails integrity checks | Recover the listed immutable file from the original committed version or publish a validated replacement from the source delivery. A candidate extract in a run directory is not ready until the manifest points to it |
| The latest profile carries an older finance release than the live control row | The current profile reflects the Finance release captured by its hourly run. Compare the release IDs after the next successful Marketing publication |

For a corrected delivery, run the three steps below with the same date range
and pass `-RestateEmptyDates` when needed. Run Spark after `pos-parquet` when the
correction changes loyalty IDs. The finance build also reprocesses any affected
later refunds, including corrections made to the original sale.

```powershell
.\scripts\local\run_local_stack.ps1 -Task pos-parquet -RestateFrom 2026-11-20 -RestateTo 2026-11-20
.\scripts\local\run_local_stack.ps1 -Task dbt -RestateFrom 2026-11-20 -RestateTo 2026-11-20
.\scripts\local\run_local_stack.ps1 -Task quality -Scope finance -RestateFrom 2026-11-20 -RestateTo 2026-11-20
```

The table freshness observer uses the control row's publication time for the
daily release SLA, with a 28-hour threshold that includes warehouse scheduling
and catalog wait time. It also records the covered business date. A refund
table can legitimately have no recent activity. Review the finance release
before treating a gap in refund dates as a stale pipeline.

## Metadata database (local)

Operational history is written to
`transformation/dbt_project/local_metadata.duckdb` (gitignored) by
`scripts/common/metadata_observer.py` during `-Task dbt`, `-Task quality`,
and `-Task all`. Cloud equivalent: Redshift database `metadata`, schema `meta`
(see [ADR-008](../decisions/ADR-008-metadata-database.md)).

```powershell
.\.venv\Scripts\python.exe -c @"
import duckdb
con = duckdb.connect('transformation/dbt_project/local_metadata.duckdb', read_only=True)
print(con.execute('''
  select execution_id, pipeline_name, status, started_at, ended_at, duration_seconds
  from meta.pipeline_run
  order by started_at desc
  limit 5
''').fetchdf())
print(con.execute('''
  select schema_name, table_name, row_count, freshness_basis, max_event_ts,
         last_published_at, coverage_cutoff_at, lag_minutes, sla_status, measured_at
  from meta.table_freshness
  order by measured_at desc
  limit 20
''').fetchdf())
print(con.execute('''
  select check_system, status, count(*) as n
  from meta.dq_check_result
  group by 1, 2
  order by 1, 2
''').fetchdf())
"@
```

## Notes

- `.crc` files are Hadoop checksum sidecars. The actual data files end in
  `.parquet`.
- The inventory job uses a 1-hour tumbling window in `main` (production
  default). The `local-testing-version` branch shortens it to one minute and
  switches Kafka to `earliest-offset` for faster local iteration — tweak
  there, not in `main`.
- If a query returns no files, run the Flink jobs and producers again — wait
  at least one window-and-checkpoint cycle for files to appear.
- Platform layer vocabulary:
  [docs/data-model/platform-layers.md](../data-model/platform-layers.md).
