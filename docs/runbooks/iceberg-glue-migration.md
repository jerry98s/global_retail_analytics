# Migrate cloud Iceberg tables from HadoopCatalog to GlueCatalog

This is a catalog-pointer cutover, not a rewrite or relocation. Register the
existing committed metadata file; keep its table UUID, location, snapshots,
manifests and data files. AWS dev rehearsal is required before production.
The branch implements optional wiring; no AWS cutover or live restore has
been performed. Local Docker/DuckDB stays on HadoopCatalog.

## Phase 0 — Prove the runtime and map the cutover

1. Use the same artifacts, identities and classpaths that EMR will use. For
   Spark 3.4 use `iceberg-spark-runtime-3.4_2.12:1.4.3` plus
   `iceberg-aws-bundle:1.4.3`, with
   `org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions`.
   Flink 1.17 needs `iceberg-flink-runtime-1.17:1.4.3` plus the same AWS
   bundle on the JobManager and TaskManagers. Avoid duplicate Iceberg or
   conflicting AWS SDK jars; check where the driver, executors and Flink JVMs
   actually load the classes. Offline `javap` inspection confirmed
   `RegisterTableProcedure` in the published Spark runtime jar. The
   [1.4.3 procedure source][register] exposes `table` and `metadata_file`.
   Rehearse the `CALL` on an isolated Iceberg table to prove the deployed
   procedure and catalog integration; jar inspection does not exercise AWS.
2. Select `org.apache.iceberg.aws.glue.GlueCatalog` via `catalog-impl` and
   `org.apache.iceberg.aws.s3.S3FileIO` via `io-impl`. Use a Glue warehouse URI
   in S3. [Iceberg 1.4.3 requires AWS SDK v2 >= 2.17.131][aws143] for Glue
   optimistic locking; [its AWS bundle is built with SDK 2.20.131][sdk].
   Offline jar inspection also confirmed `GlueCatalog` and
   `UpdateTableRequest.Builder.versionId(String)`. Verify that EMR loads
   those classes and that the [Glue implementation][glue] is not falling
   back to an in-process lock. If the deployed SDK does not support it,
   stop and fix the classpath or deliberately provision and test one shared
   DynamoDB lock manager for *all* Glue writers. A Glue lock cannot
   coordinate with HadoopCatalog.
3. Inventory the actual account, region, Glue database and destination table
   for each logical table. The first pair is `bronze.inventory_records` and
   `bronze.clickstream_records`. Include every Spark-owned Silver Iceberg
   table that will be switched (canonical events, quarantine, duplicates,
   inventory coverage/cutoff and identity), and update their maintenance and
   read paths together. Inspect `silver.inventory_hourly` separately: on
   cloud it should already be Glue-backed ([ADR-017][hourly]). Leave its
   registration and Flink configuration intact and make maintenance target
   the existing Glue table. If there is an unexpected Hadoop copy, reconcile
   it with the live Glue table before proceeding; do not overwrite either.
4. Pre-create the destination databases with deliberate `locationUri` values
   in the correct account/region. `GlueCatalog` uses the database URI plus
   the table name for *new* tables; otherwise it uses
   `<warehouse>/<database>.db/<table>`. Neither changes the location of a
   registered table. Verify logical-to-physical namespace mapping across
   Spark, Flink, maintenance and intended readers. The Flink wrapper uses
   the AWS client's account/region; cross-account access with `glue.id` or
   custom region/client configuration is not wired by this change. Spark's
   promotion job supports `--bronze-catalog-type glue` and
   `--silver-catalog-type glue`, with optional `--<layer>-glue-id`; those
   switches do not rename the `bronze` and `silver` namespaces in its table
   identifiers. Use those database names for that job as implemented or
   verify a deployed namespace mapping before selecting other names.
5. Inspect name collisions in Glue before restart. The current Spectrum
   Silver schema may already contain Parquet manifest tables with names
   matching Spark Iceberg outputs. The deployed names are environment-specific;
   verify that the `bronze` and `silver` Glue databases selected by Spark
   are separate. If not, stop before registering: using another database
   requires a corresponding namespace mapping in Spark. Leave the existing
   manifest-backed external tables, POS partitions and WAP semantics unchanged.
   Do not register POS files, Spark export directories or live warehouse
   relations as Iceberg.
6. Probe access as the **actual** migration, EMR and consumer identities:
   - Migration needs Glue namespace/table lookups, `CreateTable` in the
     destination, and S3 reads for the original metadata, manifests and
     data used for validation. Provision namespace creation separately.
     Give migration **no object delete** privilege on source prefixes
     (`s3:DeleteObject` and `s3:DeleteObjectVersion`), including permissions
     granted through other roles, bucket policies or credential vending.
   - Writers need Glue reads and `UpdateTable` on the intended tables,
     narrowly scoped S3 list/read/write and multipart permissions on all
     referenced prefixes, and any separate checkpoint-store access. Grant
     delete for maintenance separately. Readers require Glue catalog reads,
     S3 reads and the relevant consumer grants. Validate KMS key policies and
     identity policies for every involved key: decrypt for reads and
     data-key generation and decrypt for SSE-KMS writes where needed.
   - For Lake Formation, verify the real governance mode, registered data
     locations, `DESCRIBE`, `CREATE_TABLE`/`ALTER` and data-location grants
     as applicable; grant `SELECT` to consumers and write permissions to the
     approved writers. If using LF-vended credentials, verify
     `lakeformation:GetDataAccess`, assume-role/session tags, key policies
     and the exact `S3FileIO` path in an isolated rehearsal. The
     [1.4.3 LF client factory][lf] can ask Glue about the table before
     acquiring S3 credentials; registration reads the original metadata
     before its create commit, so do not assume the same LF vending config
     works for a not-yet-registered table. Prove a scoped direct-access
     registration identity or stop if the governance model disallows it.
   - Test reads of existing `s3://`, `s3a://` or `s3n://` references
     with the actual S3 client. `S3FileIO` 1.4.3 can read these schemes.
     Preserve the original metadata URI and embedded paths. Check the
     intended encryption and write locations on the first new commit.

### Flink configuration

Set these for the cloud raw writers **only after registration**:

```text
ICEBERG_BRONZE_CATALOG_IMPL=org.apache.iceberg.aws.glue.GlueCatalog
ICEBERG_BRONZE_NAMESPACE=<destination Glue database, defaults to bronze>
ICEBERG_BRONZE_WAREHOUSE=s3://<bronze-bucket>/iceberg
ICEBERG_IO_IMPL=org.apache.iceberg.aws.s3.S3FileIO
```

With the class unset, raw capture still creates and writes the Hadoop
`bronze` tables and ignores the new namespace and shared I/O setting. With a
custom catalog it inserts into the existing tables and does not create an
empty replacement. Keep the existing hourly job's
`ICEBERG_SILVER_CATALOG_IMPL`, `ICEBERG_SILVER_NAMESPACE`,
`ICEBERG_SILVER_WAREHOUSE` and `ICEBERG_IO_IMPL` settings unchanged.

`streaming/bin/submit_flink_job.sh` forwards the new raw variables into
both YARN container environments. The cloud entry points on `main` are the
`streaming_manual_flink_jobs` DAG and `scripts/cloud/deploy_platform.ps1`.
They must supply the agreed Bronze values through the actual submission
path; forwarding alone does not enable them. Confirm the packaged YAML and
Python are synced together and ensure no automatic deploy/resubmit can start
the old writer while the cutover is in progress.

## Phase 1 — Freeze writes and pin the originals

1. Pause scheduling and disable automatic resubmission. Stop both raw Flink
   jobs with a verified savepoint or retain their last completed checkpoints.
   Preserve source state, Kafka group IDs, topic incarnation and offsets;
   record the savepoint/checkpoint URI, old job ID, plan/version and consumed
   and committed offsets per partition. Do not use a drain mode that changes
   event-time results for the hourly job. Ensure the final sink commit has
   settled by checking both the runtime and the catalog. Kafka can buffer
   during the freeze if retention covers the planned freeze and recovery.
2. Quiesce Spark writes, all readers that would consume mixed generations,
   compaction, snapshot expiration, orphan cleanup and any external
   optimizers on the affected prefixes. Wait for in-flight work to finish.
   Preserve the old job artifacts, state and S3 object versions or immutable
   backups of the pinned metadata and referenced files. Record S3 lifecycle
   and replication policies that might remove those objects during the window.
3. In a fresh session load each table through its **source Hadoop catalog**
   to resolve the committed metadata file URI. In Spark 3.4 Java, a table
   loaded via `Spark3Util.loadIcebergTable(spark, identifier)` exposes it
   through `HasTableOperations.operations().current().metadataFileLocation()`.
   Do not guess by listing the most recent S3 key, reading
   `version-hint.text` alone, or choosing a random JSON, temporary file,
   manifest or data directory. Record the URI and its byte checksum/object
   version, UUID, table location, current snapshot (which can be null),
   snapshot ancestry/refs, schema and partition spec IDs, manifest list,
   data-file and row totals, and representative queries. For both raw tables
   also capture counts and offset ranges per
   `(source_system, kafka_topic, kafka_partition)` at the pinned snapshots.

## Phase 2 — Register and verify without resuming writers

Use an Iceberg Spark catalog alias configured for the destination Glue
namespace (`spark.sql.catalog.glue_bronze=org.apache.iceberg.spark.SparkCatalog`
plus the `catalog-impl`, `io-impl` and `warehouse` properties above). Keep the
Hadoop alias separate for the read-only comparison. For each recorded table,
after verifying the destination name is unoccupied:

```sql
CALL glue_bronze.system.register_table(
  table => '<destination_database>.inventory_records',
  metadata_file => '<exact original committed metadata JSON URI>'
);
```

Substitute the matching catalog alias, destination identifier and URI per
table. No `CREATE TABLE AS SELECT`, metadata-copy URI, S3 rename, or recurring
registration. In 1.4.3 the [metastore registration][metastore] parses the given
file and the commit reuses its metadata location. **That release can attempt
to delete the supplied original on a failed Glue commit** through
`GlueTableOperations.cleanupMetadataAndUnlock`. Verify the registration
identity cannot delete it and that recovery evidence exists before calling.

After each call, query Glue `GetTable` in the intended account and region.
Require `Parameters.table_type=ICEBERG` and `Parameters.metadata_location`
equal to the exact original URI. Compare UUID, location, current snapshot,
ancestry/refs, schema/spec IDs, file/row totals and pinned-query results
against Phase 1. Use metadata tables and actual reads through the
destination catalog, not just procedure output. If a call fails, times out
or reports an existing name, reread the destination and original with a fresh
session. Treat an exact, verified match as already registered. Stop on any
different pointer, type, UUID, missing original or unknown status; do not
drop/recreate blindly or retry with another metadata file.

## Phase 3 — Switch writers and verify state continuity

1. Confirm the old writers cannot auto-restart. Switch both raw Flink jobs to
   Glue and restore each from the **recorded** compatible checkpoint or
   savepoint. The current submit wrapper picks the newest retained artifact by
   timestamp, so verify its logged restore path matches the recorded URI or
   use an explicit Flink restore submission. Do not allow a silent
   group-offsets restart or force restore with missing state. Use the same
   topic, group, sink schema and compatible job graph; rehearse state restore
   and the commit of any pending checkpoint against the registered table.
2. Require `RUNNING` and successful checkpoints. Inspect Glue's new metadata
   pointer, same table UUID/location and an advanced snapshot descending from
   the migration anchor. Verify original rows and raw offset ranges are
   unchanged, and use distinct dev probe records plus a second restart to
   check for missing or duplicate offsets across the boundary. Reconcile
   against Kafka and Flink checkpoint offsets rather than comparing just
   `MAX(kafka_offset)`. A healthy but idle job need not advance the snapshot.
3. Resume Spark modes against the mapped catalogs on an approved schedule;
   include the AWS bundle on the scheduled Spark classpath and pass the
   explicit catalog flags when switching each layer. The current scheduled
   step defaults to Hadoop; environment setup alone does not switch Spark.
   Check the pinned Bronze inputs, Silver outputs, export manifests and
   downstream counts. Confirm the hourly job's Glue pointer is unchanged by
   the migration and continues to advance on its own commits. Turn maintenance
   back on only once all its targets resolve to the intended Glue tables and
   retention/cleanup have been tested against the existing URI schemes and
   snapshot history. The Hadoop-only maintenance entry point is not a
   Glue maintenance runner; keep it paused for these tables.
4. Retire the Hadoop writer path and its dedicated credentials/permissions
   and remove obsolete start routes. If both catalogs used the same IAM
   role and table paths, move the Glue writers to a dedicated execution role
   before fencing the legacy writer; a bucket policy cannot distinguish
   catalog modes under the same principal. Remove migration `CreateTable`
   access when registration is complete. Preserve authorized read access,
   backups and checkpoints for the recovery window; do not purge old files.

## Rollback boundary

Registration itself is a Glue catalog commit, but while every destination
still points at its original metadata file there is no new table state. If
aborting then, stop/fence Glue writers first, reread every Glue pointer and
prove no writer committed (including restored pending checkpoints). Remove
only registrations created for this cutover, and only if needed, by
catalog-only removal (`dropTable(identifier, false)`); never purge or delete
shared metadata/data. Restore old configuration and verified prior state
after reconciling offsets. Keep a log of each table's outcome.

**Once any Glue writer advances a table beyond the registered pointer, or
its commit status is unknown, do not switch that writer back to Hadoop.**
HadoopCatalog's `vN` pointer does not see Glue's commits. Reverting the
catalog toggle or simply rewinding a snapshot could hide new rows or replay
already committed offsets. Freeze affected writers, preserve both heads and
checkpoints, reconcile the observed commit and offsets, then recover forward
on Glue. Any reverse migration requires a separately rehearsed,
state-aware reconciliation, not the pre-commit rollback procedure.

[aws143]: https://iceberg.apache.org/docs/1.4.3/aws/
[glue]: https://github.com/apache/iceberg/tree/apache-iceberg-1.4.3/aws/src/main/java/org/apache/iceberg/aws/glue
[hourly]: ../decisions/ADR-017-hourly-iceberg-read.md
[lf]: https://github.com/apache/iceberg/blob/apache-iceberg-1.4.3/aws/src/main/java/org/apache/iceberg/aws/lakeformation/LakeFormationAwsClientFactory.java
[metastore]: https://github.com/apache/iceberg/blob/apache-iceberg-1.4.3/core/src/main/java/org/apache/iceberg/BaseMetastoreCatalog.java
[register]: https://github.com/apache/iceberg/blob/apache-iceberg-1.4.3/spark/v3.4/spark/src/main/java/org/apache/iceberg/spark/procedures/RegisterTableProcedure.java
[sdk]: https://github.com/apache/iceberg/blob/apache-iceberg-1.4.3/gradle/libs.versions.toml
