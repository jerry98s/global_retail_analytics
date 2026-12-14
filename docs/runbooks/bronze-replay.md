# Bronze replay and maintenance

The Bronze ledger keeps each delivery as it arrived. Spark chooses one
committed version per input, and only the warehouse transaction commits
Gold. See [ADR-019](../decisions/ADR-019-bronze-input-lineage.md).

## What goes where

On the local branch, Docker maps `.local/iceberg` to `/tmp/iceberg`. In AWS,
HadoopCatalog's warehouse root is `s3://<bronze-bucket>/iceberg/`. Under
either root, `bronze/inventory_records/` and `bronze/clickstream_records/`
have Iceberg `metadata/` and `data/` directories. Raw files are partitioned by
UTC `ingestion_date`; the catalog and manifest list determine which files
belong to a snapshot. A file under `data/` is not evidence that it committed.
Glue keeps its pointer in the Data Catalog; inspect each table's actual
location rather than deriving it from the warehouse string.

Flink checkpoints save source positions and pending sink state. Iceberg
snapshots describe the committed state of one table. Kafka offsets identify a
delivery within a topic incarnation and partition; business IDs identify
events. Malformed bytes and repeat deliveries are retained in Bronze.
Complete daily POS uses its business-date delivery contract, not streaming
ingestion date. Spark reads retained Bronze across ingestion dates for a
business correction. Silver repartitioning is deferred pending measurements.

## Evidence and operator commands

`execution_registry/run=<execution-id>/inputs.json` records logical run/date,
attempt ID, table UUID/metadata/snapshot/timestamps, runtime and code digests,
replay origin, loyalty manifest when needed, and the original inventory
frontiers and clock. Each attempt binds once, using an atomic local create or
conditional S3 put. Retrying under the same ID cannot replace this evidence;
submit a new attempt to select again, or replay the recorded one. S3 requires
`PutObject` conditional-write support in the installed boto3/botocore.
Before using the registry on EMR, test conditional creation and read-back
with the job role on an isolated prefix. Keep registry objects through the
replay and audit windows, and keep the writer role from deleting evidence.

The scheduled wrapper writes live Silver and feeds the existing dbt/WAP
workflow. `completed.json` identifies the exact Spark Iceberg outputs and
consumer files and records the inventory cutoff. A replay with retained
original outputs also records added and removed canonical rows, excluding
export attempt IDs. It is not a Gold receipt.
The warehouse stores `control.dataset_publication_history` transactionally
with Gold, and reconciles the promoted Kafka frontier against the current
`control.inventory_publication` row. Query the receipt after a connection loss
before rerunning any candidate work.

The optional `meta.pipeline_run_input` query projection can be populated
from the local authoritative manifest. It is not used to resolve replay:

```powershell
.\.venv\Scripts\python.exe scripts/common/metadata_observer.py import-run-inputs --manifest <path-to-inputs.json>
```

Run from the root of `local-testing-version`, with the local Spark image
available. Use an existing execution ID from `.local/iceberg/execution_registry`
as the replay source. No current Kafka service is needed for historical replay:

```powershell
.\scripts\local\run_local_stack.ps1 -Task historical -SparkRunMode replay -SparkReplayOfExecutionId INV-R1
```

Historical outputs are under `.local/iceberg/historical_runs/run=<new-id>/`,
with separate Iceberg, export and checkpoint locations. Results never flow
into the live DuckDB or a pending Gold schema. The original snapshot must
still exist; an expired snapshot or changed UUID fails explicitly. Do not
silently substitute the latest version. A distinct latest-data assessment can
be run as `restate` (with the affected business-date range) or `full_rebuild`.

```powershell
.\scripts\local\run_local_stack.ps1 -Task historical -SparkMode inventory -SparkRunMode restate -SparkBusinessDateFrom 2026-11-20 -SparkBusinessDateTo 2026-11-20
.\scripts\local\run_local_stack.ps1 -Task historical -SparkMode inventory -SparkRunMode full_rebuild -SparkInventorySnapshotRef month_end_audit
```

These produce isolated Silver candidates, not an operator-controlled Gold
replacement. The restatement impact export lists store/product pairs or
client-scoped clickstream sessions observed in the requested date range, with their
earliest in-range business date. It is not a changed-row diff. An inventory
correction can change every subsequent balance for a product/store pair.
After assessing the change, the ordinary
scheduled Finance build uses the latest ledger and full-history balance
recalculation, with its normal coverage proof and audits. Customer 360
continues applying the current verified identity graph to approved releases.
The warehouse and marketing DAGs still submit `scheduled` mode only and
record their logical run ID/date. The local historical flags are not MWAA
publication parameters. Existing Finance POS restatement parameters are
unchanged and do not select a streaming Bronze snapshot.

The old `-Task replay` runs Spark and dbt twice on current inputs and writes
the normal shared Silver and pending tables. It tests repeatability, not
historical replay. Use it only on a disposable demo lake.

### Customer 360

The hourly Spark attempt pins the raw table UUID and snapshot ID, committed
POS loyalty manifest, relationship manifest digest and effective UTC clock,
and starting customer-key registry generation. Its completion records the
assignment digest, exact Iceberg snapshots and Parquet file sets. A replay
uses the original inputs, checks the rule/contract digests, and compares
canonical records and the mapping if original outputs are retained. It
doesn't append keys to the live registry. Runs before these inputs were
recorded cannot be replayed as exact Customer 360 identity runs.

The grouped Silver pointer is authoritative for local loading. If a candidate
fails, keep loading the preceding pointer; do not repair an individual table
manifest by choosing the newest run by filename. Spark completion is distinct
from Marketing WAP; verify `control.customer_360_publication` and the matching
warehouse receipt for the published Spark attempt and consumed Finance ID.
If the publish failed, the prior lease remains in effect until it expires.

The Finance ID in a receipt is lineage, not an archive. Exact historical Gold
replay requires a retained copy of that Finance release and its reference data,
restored into a separate scratch warehouse. Verify the Finance control ID
before building there. If that data was overwritten, report an unavailable
dependency; running against today's Finance is a latest-data restatement.

## Retention and interruption

The local defaults retain scheduled inventory input refs for 90 days and
other Spark input refs for 7 days; `--retain-input-days` overrides the
window. These are execution refs, not per-checkpoint refs. Remote Hadoop
does not create refs automatically. Ordinary snapshot expiration and raw
data retention are different: expiration does not remove raw deliveries
still referenced by the current table. Keep the execution registry and
contents needed to satisfy the replay SLA; retaining an ID alone is not
sufficient. A planned tag in `inputs.json` is not proof the tag committed.

The maintenance schedule inspects only. Review snapshot counts, refs and
planned rewrites/expiration before enabling any operations. For an explicit
local maintenance window, stop writers and active readers, verify recovery,
then select individual operations. Compaction must preserve transport
metadata, raw bytes and canonical results. The local job skips expiration
while non-main refs exist. Review ref ages and operational holds before
releasing obsolete refs during a controlled window. For month-end audits
plan a 365-day tag; for investigations retain the tag until explicit release.
No automatic orphan cleanup runs here. Scope any future orphan dry run
to one table with a threshold older than the maximum active write/restart
window, and verify all other references before any deletion.

The inspection entry point is `spark/maintenance/iceberg_maintenance.py
--dry-run --bronze-warehouse <uri> --silver-warehouse <uri>` with the same
Spark/Iceberg runtime. It previews eligibility and procedures, not an
exact deletion list. Ordinary defaults are 7 days for Bronze, 30 days for
Silver, and at least five main snapshots. Manifest rewrites should be driven
by observed metadata growth, not scheduled by default.

- No `inputs.json`: no canonical processing started. Retry as a new attempt.
- Inputs but no completion: inspect the selected refs and attempt output.
  Leave immutable inputs alone; a new replay can reuse them. DuckDB will not
  adopt an incomplete stream release. Existing Spectrum per-table pointers
  are not an atomic scope release, so an interrupted cloud write needs
  inspection before downstream work.
- Completion but no Gold receipt: Spark finished; any failed candidate/audit
  leaves Gold unchanged. A retry of a known committed WAP operation resolves
  its receipt rather than assuming pending tables still exist.
- Receipt but no frontier update: reconcile from `control.inventory_publication`
  and its candidate frontier. Never promote the isolated replay frontier.
- Tagging or maintenance interrupted: inspect committed `refs` and snapshots;
  do not infer success from the request. Do not expire snapshots or delete
  files while reader/writer state is uncertain.

## Reference scenario

Start at 115 units. The first snapshot has E1 −5, E2 +10 and E3 −3 on
November 20: **117**. The second adds E4 +4, observed November 21 but
effective November 20, and E5 −2 on November 21: **121**, then **119**.
The third adds E6 +3 on November 22: **122**. Replaying only the first input
returns **117** and leaves the latest live result alone. Fixture labels
901/902/903 are not literal Iceberg-generated IDs.

The local tests use Spark 3.4.1 with the Iceberg 1.4.3 runtime in a temporary
warehouse. Follow the [verification guide](codex-workflow.md) for the Spark
command. These checks do not prove live Flink checkpoint recovery, AWS
catalog concurrency, Spectrum publication isolation or MWAA execution.
