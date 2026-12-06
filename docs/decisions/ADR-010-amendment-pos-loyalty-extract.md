# ADR-010 amendment: POS loyalty extract

**Status:** Accepted
**Date:** 2026-11-25
**Amends:** [ADR-010](./ADR-010-spark-graphframes-identity.md)

---

## Context

The hourly identity job was reading the full POS Parquet. It uses one column,
`loyalty_id`, and only the distinct non-blank values become graph nodes.
The input size logged on S3 was also zero, because the driver summed a local
directory that does not exist there.

A single cumulative loyalty file would have to be rebuilt and rolled back
whenever a POS day failed or was restated. Corrected POS files are delivered
by an operator, so the extract has to come from the partition that is
actually in Bronze.

## Decision

The daily POS step writes one distinct loyalty-id file per requested date
under a new run directory, then replaces one manifest. The manifest is
replaced only after every requested date has been written, and it keeps
every previously committed date this run did not touch:

```
bronze/pos_loyalty_ids/run=<id>/dt=<YYYY-MM-DD>/part-00000.parquet
bronze/pos_loyalty_ids/manifest
```

`ingestion/batch/extract_pos_loyalty_ids.py` reads the POS files for the run
dates (the business date, or every date in a restatement). A requested POS
partition that is missing fails the extract, deletes that run's files, and
leaves the previous manifest in place. An empty POS file is still committed,
so a correction that removes a card drops it. A one-day run does not drop
the other committed dates.

The manifest also records the sale and return file sets. Local publication
records content hashes. Cloud publication records S3 object version IDs and
ETags. The daily generator records the sales snapshot before generating
returns, and the delivery commit checks it again. Restatements publish the
operator's delivered sales and returns together. A delivered zero-row
Parquet file is valid, including on a day without any refunds.

The version-2 manifest includes `run_id`, UTC `published_at`, covered
`dates`, `sources` and a `source_batch_id` computed from the sales and return
source snapshots. Each `files` entry has the date, immutable relative path,
record count and SHA-256 of the Parquet file.

The hourly identity job pins one committed manifest and validates its
immutable files before writing. A newer daily delivery can be in progress
while the existing complete manifest remains usable. The job logs its
published and covered dates, with `complete_stale` for coverage older than
the previous UTC date. A missing manifest or a missing or corrupt listed file
blocks publication of a new identity version. An empty Parquet file with a
valid manifest entry can confirm a delivered empty day.

Finance still validates the sales and returns file sets against the
manifest. DuckDB validates before and after its transactional load.
The cloud warehouse DAG checks the delivery before reading POS and again
before publishing Gold. The warehouse registers both Spectrum partitions
before committing the new manifest. Marketing reads the committed Finance
aggregates through [ADR-018](ADR-018-loyalty-finance-publication.md).

Spectrum still reads the current objects in the registered partitions.
If a delivery changes during a cloud run, rerun from the input check after
the new manifest commits. Each manifest revision is retained under its run
prefix. A replay of an older cloud delivery requires restoring its
recorded object versions as a new delivery.

The bytes logged for the identity stage are the sizes of the pinned files,
so an S3 input is counted.

## Consequences

- The hourly job's schema dependency on POS is the loyalty-id column of the
  extract, not the POS line-item schema.
- The first version-2 publication rebuilds the loyalty extract for existing
  sales partitions. Republish before running the hourly identity job against
  an older standard manifest. Later publications update the requested dates
  and reject changes outside that range. To republish a corrected local
  delivery, run `-Task pos-parquet` with its restatement dates before Spark
  and dbt.
- Keep committed run files for readers that have already pinned a manifest.
  Failed candidate generations leave the previous manifest in place.
- The number of committed dates still grows by one per day, as POS does.
  Each file is the distinct ids for that day.
