---
trigger: glob
description: Spark identity job, fixture check, and local submit
globs: "**/spark/**"
---

# Spark identity

One job under `spark/identity_resolution/`. No Spark Streaming and no Spark SQL marts (ADR-006). Flink owns streams; dbt owns Gold.

## What it writes

- `graph_logic.py` is the rules source. `identity_resolution_job.py` mirrors it in DataFrames.
- `event_contract.py` and `canonical_events.py` promote Bronze `*_records` to `silver.*_events`, `*_quarantine`, and `*_duplicates`. The job fails if input rows do not equal those three counts.
- Only active pinned authoritative account-to-loyalty links merge. Local simulator
  mode explicitly opts into v1.3 login claims. Devices are never graph nodes.
- Iceberg `silver.identity_resolution`, `silver.identity_edges`, `silver.loyalty_link_claims` and `silver.device_session_associations`, plus `consumer_current/*` exports (run dir + atomic `manifest`, `consumer_exports.py`), including `inventory_hourly`. Spectrum and the DuckDB bridge read only the manifest's files. Never glob Iceberg `data/` dirs or export run dirs.

## Commands

```powershell
.\scripts\local\run_local_stack.ps1 -Task spark
.\.venv\Scripts\python.exe spark\identity_resolution\generate_fixture.py --check
.\.venv\Scripts\python.exe tests\integration\verify_spark_identity.py
```

Local submit is Docker Compose profile `spark` (`infra/docker/spark`), not a host Spark install. Keep Compose, `spark_steps.PY_FILES`, and the benchmark's submit list synchronized when adding Python modules. Use the grouped clickstream release, not independent per-table pointers, for local loading or replay.

## Traps

- Do not hand-edit `transformation/dbt_project/seeds/silver/identity_resolution.csv` or `device_session_associations.csv`. Regenerate them with `generate_fixture.py`. CI runs `--check`.
- Tests import the package; spark-submit imports the scripts. Keep the `try/except` import.
- Spark checkpoints go to gitignored `.local/spark-identity-checkpoints`.
- Pins: Spark 3.4.1 (EMR 6.15 parity) and Iceberg runtime 1.4.3.
- The component solver streams active links through bounded union-find. Spark resolves standalone IDs.
