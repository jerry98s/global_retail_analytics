# Inventory publication and recovery

Use the live inventory control row to identify the balance release, and
Iceberg and Flink telemetry to determine whether provisional data is current.

## Read the evidence

| Question | Evidence |
|---|---|
| Which movements are reflected in the canonical balance? | `canonical_cutoff_hour_exclusive` and `canonical_inventory_run_id` in serving. All timestamps are UTC. |
| When did the warehouse make them available? | `canonical_published_at`, stamped inside the finance WAP transaction. The metadata catalog tracks a 1,680-minute publication SLA. |
| When did the pair last move? | `last_provisional_observed_hour_key` identifies the latest eligible Flink observation. For canonical movement, use the latest fact hour before the cutoff where `movement_event_count > 0`. `as_of_hour_key` also includes retained observations whose moves were corrected away. |
| Does the balance use provisional input? | `is_provisional` indicates included speed observations, a legacy estimated balance, or absence of a canonical cutoff. It conveys no health guarantee. |
| Which Flink snapshot can the reader see? | Glue `metadata_location` and Iceberg `current-snapshot-id` in cloud. Locally the bridge logs `snapshot_id`, `snapshot_timestamp_ms`, files and rows on each refresh. |
| Is the speed job progressing? | Flink job state, checkpoint completion/failure counts, Kafka lag and the latest Iceberg commit. A quiet window can have zero new movements during successful checkpoints. |
| Is input complete? | `canonical_coverage_status` = `COMPLETE`, `INCOMPLETE`, `LOSS_ACCEPTED` or `UNAVAILABLE` in serving. Compare the cutoff to the target in the Spark audit. Check the frontier ledger for accepted loss. |

A prior validated balance is stale but usable when a run is held or a Flink
refresh is delayed. Show the cutoff and coverage on any incomplete or
accepted-loss release, which indicates degraded source coverage. Missing control means there
is no canonical cutoff. Missing or unreadable speed input means provisional
coverage is unavailable. Avoid inferring health from a zero provisional total
or from the absence of new rows. Reference pairs can validly have no movement.

## Local refresh

`-Task dbt` refreshes DuckDB from the current Iceberg hourly snapshot and the
Spark consumer manifests. For an isolated refresh, use the existing bridge.
Stop writers to the destination DuckDB while replacing its tables.

```powershell
.\.venv\Scripts\python.exe -m scripts.local.load_iceberg_to_duckdb `
    --iceberg-dir .local/iceberg --duckdb .local/scratch/inventory-check.duckdb
```

The bridge opens one HadoopCatalog metadata version per table read. An
interrupted hint update can leave a newer contiguous committed metadata
file. Abandoned files, deleted data-file entries and detached history are
ignored. Active row-level delete files fail the local append-only reader
before the transaction commits. Repeated loads of the same snapshot replace
the same rows. No Spark hourly inventory export is involved.

## Retry a held or interrupted publication

1. Read `control.inventory_publication` and the warehouse task states before
   retrying. `inventory_spark_held` and WAP dataset evidence distinguish a
   POS-only publication from an inventory refresh.
2. When Spark failed in Kafka discovery, Bronze pinning, canonicalization
   or export, the warehouse holds inventory. Retry the inventory path after
   correcting the failure. The audit rejects mixed canonical export run IDs.
3. When Spark finished and inventory dbt staging, Gold build, or audit failed,
   the combined daily candidate never publishes. Fix the failed gate and
   re-run the owned build and tests. The shared post-Spark finance gate
   currently blocks POS as well. A WAP SQL failure rolls back the entire
   transaction. Splitting the downstream gates would require independently
   versioned POS and inventory candidates, audit states and retry boundaries.
4. If WAP committed but S3 or the local filesystem pointer failed, leave
   the live fact and cutoff in place. Retry `promote_inventory_frontier`
   for that DAG or run the inventory Spark preflight on the next scheduled
   run. It reads the actual live run and cutoff, finds its immutable frontier
   and repairs `published.json`. It ignores later rejected candidates.
5. If the candidate for the live run and its matching pointer are both
   missing, restore the original artifact from durable storage before
   resuming. For a pre-frontier warehouse prepare a validated migration
   from live coverage and retained Bronze with an operator. A cold start
   without a live release checks offsets from zero.
6. If Kafka retention overtook Bronze, compare the required expired span
   with pinned Bronze. Once irrecoverable loss has been confirmed and
   accepted, rerun with `acknowledge_kafka_loss` in the warehouse DAG or
   `-AcknowledgeKafkaLoss` in the local stack. The ledger preserves the span,
   number missing, Bronze snapshot, partition and accepting run when that
   candidate publishes. Acknowledgment only waives expired missing offsets.
   It cannot waive a live gap or an unexpected partition.

Each daily run samples Kafka read-committed end offsets, allows up to the
configured catch-up interval (45 seconds by default when offsets advanced)
and pins Bronze. All offsets in the required half-open intervals need to
be accounted for. A gap holds the cutoff. Kafka producer timestamps,
compaction gaps and transaction-control offsets do not establish missing
event times. The topic contract assumes the same topic incarnation, configured
partitions, and the current non-compacting non-transactional producer.
Revalidate that contract before replacing a topic or changing retention,
compaction or producer transactions. Even complete capture at a run's
barrier permits later arrivals with older business event times.

## Cloud integration gate

Run in an authorized AWS dev environment with an isolated test product/store
and current `main` deployment assets.
Record the before/after Glue metadata versions, SQL rows and Flink checkpoint
IDs. This procedure uses the existing direct Glue external schema path.

Before the first WAP publish of the new fact, check whether a pre-existing
Redshift `finance.fact_inventory_snapshot` still declares an informational
`product_key` foreign key. Remove that specific constraint as a separate
authorized schema migration. The `-1` sentinel has no catalog row. Keep the
date and store constraints. The dbt relationship test verifies mapped product
keys.

1. Inspect the EMR Flink classpath on the test cluster. The bootstrap script
   installs Iceberg Flink runtime **1.4.3** for Flink **1.17** and the matching
   `iceberg-aws-bundle-1.4.3.jar`, the Kafka connector and MSK auth. Verify
   the inventory Silver submit receives
   `ICEBERG_SILVER_CATALOG_IMPL=org.apache.iceberg.aws.glue.GlueCatalog`,
   `ICEBERG_SILVER_NAMESPACE` equals `glue_silver_database`, and the warehouse
   points at the dev Silver bucket. Ensure the shared parser ships with the job.
2. Inspect the Flink writer permissions for Glue database/table reads and
   writes and metadata/data S3 access. Inspect the Redshift workgroup's
   external schema role for Glue and S3 read access, plus KMS decrypt if
   applicable. For Lake Formation-managed locations verify the writer's
   database/table creation or alteration and data location permissions, and
   the Redshift caller's external schema usage and table SELECT permissions
   under the actual role or federated identity. [AWS Lake Formation guidance](https://docs.aws.amazon.com/lake-formation/latest/dg/RSPC-lf.html)
   The warehouse worker also needs read access to run artifacts and write
   access to the published frontier object.
3. Read the Glue catalog registration and committed metadata using the dev
   namespace. Verify `table_type=ICEBERG` and that `metadata_location`
   points at the live Iceberg metadata in the expected region and bucket.
   Verify the `silver` external schema maps to that Glue database.

   ```sh
   aws glue get-table --database-name "$GLUE_SILVER_DB" --name inventory_hourly \
     --query 'Table.{Database:DatabaseName,Type:Parameters.table_type,Metadata:Parameters.metadata_location}'
   aws s3 cp "$ICEBERG_METADATA_LOCATION" - | jq '{id: ."current-snapshot-id", snapshots: [.snapshots[] | {id: ."snapshot-id", committed_ms: ."timestamp-ms"}]}'
   ```

   ```sql
   select schemaname, tablename, location, parameters
   from svv_external_tables
   where schemaname = 'silver' and tablename = 'inventory_hourly';
   select inventory_run_id, closed_hour_exclusive, published_at, coverage_status
   from control.inventory_publication;
   ```

   [Redshift Iceberg queries](https://docs.aws.amazon.com/redshift/latest/dg/querying-iceberg.html)
4. Save the two SQL query results below. Publish one valid movement in an
   hour at or after the live cutoff for the test pair. Send separate
   watermark-advancing activity and wait for the Flink checkpoint to commit.
   Observe the new Glue metadata version. Run the same queries without
   submitting Spark or rebuilding the view. The first query should show exactly one new
   closed-window contribution for the test movement. The second should show
   its provisional delta and an unchanged canonical run and cutoff.

   From an authorized dev producer host with `ingestion/kafka/requirements-msk.txt`
   installed, set `KAFKA_BOOTSTRAP_SERVERS` to the dev MSK IAM endpoint,
   `KAFKA_SECURITY_PROTOCOL=SASL_SSL`, and `AWS_REGION` to the cluster region.
   Set `INV_TEST_PRODUCT` and `INV_TEST_STORE` to the isolated catalog pair.
   The following sends one `+3` observation and prints the delivered offset.
   For the watermark probe, repeat after the tested hour and watermark delay
   with another isolated product in the same store.

   ```python
   import json
   import os
   from datetime import datetime, timezone
   from uuid import uuid4

   from confluent_kafka import Producer
   from ingestion.kafka.msk_config import build_producer_config

   row = {
       "event_id": str(uuid4()),
       "event_time": datetime.now(timezone.utc).isoformat(),
       "product_id": os.environ["INV_TEST_PRODUCT"],
       "store_id": os.environ["INV_TEST_STORE"],
       "scanner_id": "SCANNER-01",
       "qty_delta": 3,
       "event_type": "receipt",
       "schema_version": "2.0.0",
   }
   delivered = []
   producer = Producer(build_producer_config("dev-inventory-iceberg-check"))
   producer.produce("inventory.events.v1", key=row["store_id"], value=json.dumps(row),
                    on_delivery=lambda error, message: delivered.append((error, message)))
   if producer.flush(30) or len(delivered) != 1 or delivered[0][0] is not None:
       raise RuntimeError(f"Dev inventory delivery failed: {delivered}")
   message = delivered[0][1]
   print(row["event_id"], row["event_time"], message.partition(), message.offset())
   ```

   ```sql
   select snapshot_date_key, snapshot_hour, count(*) as row_count,
          sum(qty_delta_hour) as delta
   from silver.inventory_hourly
   where product_id = '<dev-product>' and store_id = '<dev-store>'
   group by 1, 2 order by 1, 2;

   select product_id, store_id, published_on_hand_qty, provisional_qty_delta,
          current_on_hand_qty, canonical_inventory_run_id,
          canonical_cutoff_hour_exclusive, last_provisional_observed_hour_key
   from serving.inventory_current_position
   where product_id = '<dev-product>' and store_id = '<dev-store>';
   ```

5. In that isolated dev job restart from the latest retained checkpoint with
   the existing Flink recovery procedure. Repeat both queries after a new
   checkpoint. The committed window's count and delta must remain unchanged.
   Send a distinct movement and verify exactly one additional contribution.
   Validate compatibility of retained checkpoints from before the parser
   change separately. [Flink recovery procedure](flink-operations.md)
6. Run the daily replay after complete coverage. Confirm that the same
   movement transfers from provisional delta to canonical balance once.
   In dev, simulate a pointer promotion interruption after the WAP commit,
   retry promotion and verify the recovered pointer matches live Gold.

Live dev Flink, the Redshift external query and checkpoint-recovery evidence
are deployment gates. Local manifest and dbt checks cover the corresponding
file and publishing contracts.
