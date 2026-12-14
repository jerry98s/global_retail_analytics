# Raw Bronze rollout and replay

See [ADR-011](../decisions/ADR-011-replayable-bronze.md) for contracts and limits.
This is a code migration, not proof that an existing deployment has raw history.

## Rollout

1. Pause downstream dbt, GE, catalog refresh and dashboard readers. Stop the two
   old Bronze jobs; record their last offsets/checkpoints. Keep legacy tables.
2. Deploy the new job code plus `raw_bronze.py`. These jobs have new source/sink
   graphs: start fresh, do not restore incompatible old validation/dedup state.
   Choose stable `BRONZE_SOURCE_SYSTEM` per cluster/topic incarnation.
   Local Compose: set `$env:BRONZE_SOURCE_SYSTEM='retail-local-v2'` before
   recreating the Flink containers. Cloud CLI: pass
   `deploy_platform.ps1 -Action flink -BronzeSourceSystem retail-dev-v2`.
   MWAA: set the `bronze_source_system` Airflow Variable to the same value;
   it is forwarded to the YARN application master. Do not change it during
   ordinary restarts of the same source incarnation.
3. Start both raw jobs. Earliest retained Kafka offsets are recaptured into new
   `bronze.*_records` tables; wait for a successful Iceberg checkpoint commit.
   Confirm offset coverage against Kafka's earliest/end offsets. Kafka retention
   already lost is not recoverable from old filtered tables.
4. Package the Spark Python modules listed in `spark_steps.PY_FILES`;
   the deploy wrapper stages the same modules.
   Run Spark; require reconciliation counts and successful identity exports.
5. Cloud: regenerate/apply the Silver Spectrum DDL using the normal bootstrap
   procedure. New `silver.*_events` locations use `consumer_current`, not Iceberg
   `data/`. Legacy Bronze Spectrum tables can remain for historical inspection.
6. Local: run dbt/quality after Spark. Seed-only mode remains independent; do not
   switch to fixtures to mask a missing raw or canonical dataset.
7. Resume downstream schedules only after audits pass. Observe raw source lag,
   quarantine reasons, duplicate rates and raw-to-canonical reconciliation.

Local sequence (Docker must be running):

```powershell
.\scripts\local\run_local_stack.ps1 -Task up
.\scripts\local\run_local_stack.ps1 -Task topics
.\scripts\local\run_local_stack.ps1 -Task flink
.\scripts\local\run_local_stack.ps1 -Task simulate
.\scripts\local\run_local_stack.ps1 -Task pos-parquet
.\scripts\local\run_local_stack.ps1 -Task spark
.\scripts\local\run_local_stack.ps1 -Task dbt
.\scripts\local\run_local_stack.ps1 -Task quality
```

## Replay without Kafka

Scheduled processing records a single committed input per stream in
`<silver-warehouse>/execution_registry/run=<id>/inputs.json`. The manifest
includes the table UUID, snapshot and commit time, original coverage bounds,
logical date, runtime, and any POS extract manifest and object versions.
The S3 writer uses conditional creation; verify the EMR boto3/botocore
supports `PutObject(IfNoneMatch="*")` and the job role can read/write the
registry prefix before deploying. It never falls back to overwrite.

An isolated filesystem replay can use a retained S3 attempt registry and
its input catalog when the local Spark process has the necessary S3 and
catalog access. This path is not a scheduled MWAA or YARN operation:

```text
spark-submit --master 'local[2]' --packages org.apache.iceberg:iceberg-spark-runtime-3.4_2.12:1.4.3 \
  --py-files graph_logic.py,canonical_events.py,consumer_exports.py,event_contract.py,kafka_frontier.py,pos_loyalty.py,execution_manifest.py,replay_inputs.py,snapshot_lineage.py \
  identity_resolution_job.py \
  --run-mode replay --replay-of-execution-id <attempt-id> \
  --execution-registry <registry-uri> \
  --bronze-warehouse <bronze-warehouse-uri> \
  --silver-warehouse file:///isolated/silver
```

The example assumes the job directory is the working directory; supply full
paths otherwise. Use the same S3 filesystem and authentication configuration
as the source deployment. A historical identity run also needs the matching code revision and the exact
recorded extract file versions. Outputs go under the separate
`historical_runs/run=<new-id>` directory. A missing or replaced input
fails; the job never uses today's Kafka offsets for replay. `completed.json`
records output versions and any original comparison, not a Gold receipt.
After WAP, check `control.dataset_publication_history` for transactional
evidence before rerunning a publish with a lost response. Spectrum manifests
remain per-table and are not an atomic Silver release.

`full_rebuild` can select an explicit snapshot or ref; `restate` reads the
latest committed ledger and identifies entities in an explicit business-date
range, including late arrivals from later ingestion partitions. Both produce
isolated Silver candidates. Maintenance is inspection-only on AWS pending
the [Glue cutover rehearsal](iceberg-glue-migration.md). Recording an ID
does not protect a snapshot from expiration.

Use Iceberg-aware Spark SQL to inspect:

```sql
SELECT error_reason, count(*) FROM iceberg_silver.silver.clickstream_quarantine
GROUP BY error_reason;
SELECT duplicate_kind, count(*) FROM iceberg_silver.silver.clickstream_duplicates
GROUP BY duplicate_kind;
```

An unchanged snapshot and policy must yield the same canonical event IDs and
winning Kafka coordinates. A new policy can change membership; replay replaces
exports so removed rows do not remain in downstream scans. Rerun failed exports
fully while consumers stay paused. Do not treat directory existence as a
successful replay signal.

## Gold and live inventory limits

Canonical replay is not automatic historical Gold repair. dbt incrementals have
lookback windows; old corrected data requires an owner-scoped WAP rebuild:
clone live to pending, rebuild affected facts/intermediates beyond their normal
lookback, test/GE audit, then publish only that owner's tables. Preserve existing
SCD2 product history; never indiscriminately full-refresh all models or publish
seed dimensions. Use existing WAP runbooks for the audited publish procedure.

### Corrected POS files

POS days inside the `pos_restatement_days` lookback (default 3) reload on the
next daily run. For an older day, upload the corrected file over
`dt=<YYYY-MM-DD>/part-00000.parquet` (Bronze bucket versioning keeps the
previous object), then trigger the owning DAG with an inclusive range:

```text
airflow dags trigger warehouse_daily_batch_pipeline \
  --conf '{"restate_from": "2026-10-01", "restate_to": "2026-10-03"}'
```

That run skips the POS and returns generators, commits a new loyalty
manifest from the delivered POS partitions, registers each partition in
the range for both, and passes `pos_restate_from` / `pos_restate_to` to dbt:
`fact_sales`, `fact_returns` and `sales_daily_store` replace exactly those
days in pending, and
`pos_revenue_reconciles_through_gold` must match source, fact and summary
money per day before publish. Do not clear the original daily run instead: it
regenerates simulator data over the corrected file and only reloads the last
lookback days.

Returns (ADR-015): every day in the range needs a delivered
`pos_returns_bronze_s3_path` file (zero rows for a day without returns), or
`generate_pos_returns_parquet` fails before dbt runs. A returns file is a full
delivery for its date, so the restated range of `fact_returns` is replaced
whole. Later return days that refund a restated sale line, up to
`pos_return_window_days`, are rebuilt too, and `sales_daily_store` is
re-aggregated over that span.

Every day in the range must have source lines, or the audit
`pos_restatement_days_have_source_rows` blocks the publish: a missing file is
not an empty day. When a corrected delivery legitimately has no lines for a
day (all sales reversed, store closed), list it:

```text
airflow dags trigger warehouse_daily_batch_pipeline \
  --conf '{"restate_from": "2026-10-01", "restate_to": "2026-10-03", "restate_empty_dates": ["2026-10-02"]}'
```

`fact_sales` and `sales_daily_store` then delete that day in pending before
the rebuild, so it publishes with zero rows. A listed day that still has
source lines also fails the audit.
Locally, pass the same dbt vars, for example
`dbt run --select fact_sales sales_daily_store --vars '{"pos_restate_from": "2026-10-01", "pos_restate_to": "2026-10-03", "pos_restate_empty_dates": ["2026-10-02"]}'`.

Do not overwrite live `silver.inventory_hourly` from replay while Flink owns it.
Compare canonical inventory against that fast-path output first; an historical
rollup rebuild and writer handoff are separate operations, not implemented by
`--canonical-only`. Bronze remains available for that future reconciliation.

## Tests

```powershell
.\.venv\Scripts\python.exe -m pytest tests/unit -q
$env:PYTHONPATH=(Get-Location).Path
spark-submit --master local[2] --packages org.apache.iceberg:iceberg-spark-runtime-3.4_2.12:1.4.3 tests/integration/verify_bronze_replay.py --iceberg
```

The Spark regression needs the repository on `PYTHONPATH`; CI configures it.
It checks invalid bytes/tombstones, old timestamps, both duplicate classes,
deterministic winners, count conservation and replacement exports. A live Kafka
to Flink to Iceberg smoke run remains required before production rollout.
