---
trigger: glob
description: dbt profile, targets, DuckDB traps, and model conventions
globs: "**/transformation/dbt_project/**"
---

# dbt

Project and profile: `global_retail_analytics` in `transformation/dbt_project/`.
Copy `profiles.yml.example` to gitignored `profiles.yml`.

## Commands

Run from the project directory. Pass `--target local` explicitly for offline
work. Copy the example profile before running dbt; keep the copy untracked.

```powershell
Set-Location transformation\dbt_project
..\..\.venv\Scripts\dbt.exe deps --profiles-dir . --target local
..\..\.venv\Scripts\dbt.exe parse --profiles-dir . --target local --vars '{wap_phase: pending}'
```

Parsing checks configuration, not data. For builds and tests use the isolated
verification procedure in `docs/runbooks/codex-workflow.md`.

| Target | Engine | Connection |
|---|---|---|
| `local` | DuckDB | file `local_retail.duckdb` |
| `dev` | Redshift | `RS_HOST` / `RS_USER` / `RS_PASSWORD`; `RS_DATABASE` default `dev` |
| `prod` | Redshift | same; `RS_DATABASE` default `prod` |

`RS_PORT` default `5439`, `RS_SCHEMA` default `staging`, `sslmode=require`.

## Traps

- `DUCKDB_PATH` may move the file; the filename must stay `local_retail.duckdb` (views bind that catalog).
- Gold tables write only after the live→`*_pending` clone, with `wap_phase=pending`. Incrementals anchor on `{{ this }}`. Cross-DAG Gold reads use `{{ wap_live_ref('model') }}`.
- Do not hand-edit CI-checked seeds: `seeds/reference/*.csv` (`python -m ingestion.batch.generate_product_master`) and `seeds/silver/identity_resolution.csv` (`python spark/identity_resolution/generate_fixture.py`).
- Iceberg mode seeds `dim_date`, `dim_store`, `product_master`, `inventory_opening_balance` only. Seeds mode is the identity CSV fixtures.

## Layers and grains

- `staging/`: `source()` cleanup only. `intermediate/`: business logic, no raw `source()`.
- `marts/`: no Bronze/Silver `source()`. A mart may `ref()` staging when the source grain is the fact (POS lines).
- Grains: `fact_sales` `(transaction_id, line_item_number)`; `fact_returns` `(return_id, return_line_number)`; `fact_inventory_snapshot` `(snapshot_date_key, snapshot_hour, product_id, store_key)`; `fact_customer_session` `session_id` encodes `(client_id, session_instance_id)` or the pre-1.3 `(client_id, producer_session_id)`. It restates on `session_fingerprint` and removes vanished keys; do not add a time lookback.
- Shared SQL uses `datediff_unit`, `dateadd_unit`, `json_path_text`, `date_key_from_date`, `date_from_date_key`, `record_hash_sha256`, `generate_product_key`, `generate_customer_key`, `generate_surrogate_key`.
- YAML descriptions and column tests. Incrementals need `unique_key`, strategy, `on_schema_change`. Gold models keep `dist`/`sort` and `+bind: false` for the warehouse dialect. `dim_date` / `dim_store` are never WAP-published.
- Identity source is `silver.identity_resolution`; `int_identity_resolution` is a thin view. Spark owns the graph.
