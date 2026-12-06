# ADR-019: Register Bronze inputs before processing

**Status:** Accepted for local verification; cloud cutover not executed.

Bronze contains Kafka deliveries, not business events. Its partition is the
UTC date of capture. A late sale or inventory movement does not rewrite a
Bronze partition. Iceberg tracks the committed table version and its files.
Spark decides which deliveries become canonical, duplicate, or quarantined.

## Decision

- Select each raw input once by latest snapshot, retained snapshot ID, or
  named tag/branch. Use its table UUID and selected snapshot for the data
  scan, validation, audit, Kafka coverage and scan-size metrics.
- Separate the scheduler's logical run, Spark execution attempt, and
  warehouse publication. A retry that selects inputs again receives a new
  attempt ID. An existing attempt ID cannot bind a new version.
- Register immutable `inputs.json` before canonicalization, and write
  `completed.json` only after Spark outputs and validation are complete.
  The files are the replay registry; `meta.pipeline_run_input` is an optional
  query projection. Neither a Spark completion nor external telemetry is
  evidence of Gold publication.
- The DuckDB bridge pins one completed release per Silver ownership group.
  Keep per-table pointers for existing Spectrum integrations. This does not
  make multiple Spectrum pointers or multiple Iceberg table commits one
  atomic transaction.
- Use `control.dataset_publication_history` in the same warehouse transaction
  as Gold WAP. Keep `control.inventory_publication` as the current handoff.
- Local HadoopCatalog remains the default. Cloud migration to one authoritative
  GlueCatalog writer per table is a separate, quiesced cutover. Do not mix
  writable Glue and Hadoop pointers to one table.

## Reproducibility boundary

An exact **input** replay reopens the prior raw snapshots and committed
loyalty extract, and reuses the captured inventory coverage context. An exact
**transformation** replay additionally needs the same code, dependencies and
parameters. An exact **Gold** reproduction also needs the point-in-time
warehouse dependencies: opening inventory, dimension history, published
finance/identity versions and, for incrementals, their prior state. The
historical Spark path does not claim that those references have been
preserved. Reference data can be archived when small; for mutable larger
relations, prefer an immutable release or retained snapshot rather than
per-attempt copies. A run with missing evidence is not an exact reproduction.

See the [operations runbook](../runbooks/bronze-replay.md) and
[Glue migration rehearsal](../runbooks/iceberg-glue-migration.md).
