# Spark jobs

Spark runs **one** workload on the existing EMR cluster (ADR-010): identity
resolution with bounded union-find. Flink still owns all streaming; dbt still owns
all Gold marts. Do not add Spark Streaming or Spark SQL marts without
revisiting ADR-006.

## identity_resolution/

`identity_resolution_job.py` — PySpark batch job:

- Reads bronze `clickstream_events` (Iceberg, Hadoop catalog) and POS loyalty
  IDs (batch Parquet prefix).
- Builds one edge type, `verified_loyalty_link`, from v1.3 logins verified to
  a loyalty card in simulator mode. Authoritative runs use the pinned relationship
  manifest. Union-find processes active links, and Spark maps standalone IDs to
  themselves. Devices stay in the attribution path.
- Writes `silver.identity_resolution` (consumed by dbt as a source),
  `silver.identity_edges`, `silver.loyalty_link_claims` (every claim, verified
  or not) and `silver.device_session_associations` (signed-in intervals per
  device and session instance) to the silver Iceberg warehouse. Full
  overwrite per run — recompute is cheap at identifier grain.
- Publishes `consumer_current/<name>/` exports (`consumer_exports.py`):
  the four identity outputs, the canonical event/quarantine/duplicate
  sets, and `silver.inventory_hourly` read from its committed Iceberg snapshot.
  Each run writes `run=<utc ts>/` and then atomically replaces `manifest`;
  Spectrum's `LOCATION` and the local DuckDB loader both read only the files
  it lists, so a reader sees one complete run. The current and previous runs
  are kept; older ones are deleted. Consumers never glob Iceberg `data/`
  directories, where superseded snapshot files may remain.

`graph_logic.py` — engine-independent source of truth for the rules (identifier
normalization, the
merge edge, device-session associations, representative priority,
confidence and resolution methods). The local identity lifecycle uses a retained
warehouse-key registry. Covered by `tests/unit/test_spark_identity_resolution.py`;
CI also executes the real Spark DataFrame path through
`tests/integration/verify_spark_identity.py`.

`generate_fixture.py` — regenerates
`transformation/dbt_project/seeds/silver/identity_resolution.csv` and
`device_session_associations.csv` from the bronze fixture CSVs so the DuckDB CI chain can run without Spark. CI runs
`--check` to fail on drift.

## Cloud

The EMR submit lives on `main`. The marketing DAG on that branch submits the
same job hourly. Packages: Iceberg runtime 1.4.3 and the existing Kafka connectors.

## Local (laptop)

On `local-testing-version`, the same job runs in the Spark 3.4.1 Docker
image (`infra/docker/spark`, Iceberg 1.4.3 baked in)
against `.local/iceberg`. No host Spark or JDK:

```powershell
.\scripts\local\run_local_stack.ps1 -Task spark
```

`-Task all` (iceberg source) generates POS Parquet, runs this container, then
dbt. Fixture mode (`-DbtSource seeds`) needs no Spark — it reads the generated
seed.
