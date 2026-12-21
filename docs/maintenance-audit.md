# Maintenance audit

Reviewed `main` at `0d6db0d` and `local-testing-version` at `86016f0`. This is a
cleanup of the existing platform, not a redesign. See
[architecture](../ARCHITECTURE.md) for lineage and targets,
[environments](ENVIRONMENTS.md) for how to run each branch, and
[evidence](evidence/README.md) for prior runs. No deployed inventory or query
history was used to infer which external consumers exist.

## Assessment

1. **KEEP provisional and canonical inventory; investigate overlapping checks.**
   [Flink](../streaming/flink_jobs/inventory_silver_job.py) folds recent Kafka
   events into provisional hour windows. [Spark](../spark/identity_resolution/)
   rebuilds canonical events from committed Bronze, retaining late arrivals and
   proving offset coverage. The [publication cutoff](runbooks/inventory-publication.md)
   separates those paths in serving. They share event rules, but have different
   time, deduplication and recovery guarantees. Merging them would sacrifice
   either freshness or reconciliation.
2. **KEEP the distinct commit boundaries; investigate connector cost.**
   Iceberg commits raw inputs, the [Spark consumer exporter](../spark/identity_resolution/consumer_exports.py)
   switches Spectrum to each committed export, and [WAP](../orchestration/airflow/plugins/wap_publish.py)
   audits and publishes Gold atomically. More than one boundary means more
   storage and recovery steps. The hourly inventory feed already skips the
   export via [Glue Iceberg](decisions/ADR-017-hourly-iceberg-read.md). Apply
   that lesson selectively: direct reads of another table must first prove
   snapshot consistency, schema compatibility and backfill recovery.
3. **SIMPLIFY identity deployment; KEEP its semantics.** The hourly and daily
   modes share a [Spark application](../spark/identity_resolution/identity_resolution_job.py)
   and cluster, but run and recover separately. Scheduled, manual and local
   submit paths carry arguments and package lists, including a Spark
   checkpoint directory that no current DataFrame calls to `checkpoint` use.
   The job is still necessary for canonical Silver and identity. The
   [graph rules](../spark/identity_resolution/graph_logic.py) are already
   shared with fixture generation; GraphFrames is no longer a dependency.
   Keep the verified links, anonymous sessions, consent and restatement rules.
4. **SIMPLIFY ownership declarations; investigate warehouse materialization
   cost.** The [dbt selector contract](../orchestration/airflow/plugins/dbt_selectors.py)
   now shares finance scope between its owners and quality commands.
   Persistence decisions must account for grain and query patterns. A
   per-store/day rollup, an enriched serving view and a line-level fact
   are not three definitions of the same event. Source, Silver and Gold
   reconciliation checks have different failure modes; their labels alone
   do not establish redundancy.
5. **REMOVE inactive entry points; SIMPLIFY operational guidance.** Main and
   local have separate delivery adapters, dependency setup and wrappers.
   Repeated commands obscured which branch they actually worked on. Removed
   an unused producer, config setting and dashboard query. Preserved the
   independent operational paths and their runbooks. The cloud smoke launcher
   and local dashboard preview need targeted verification before further cleanup.

## Responsibilities and removal boundaries

| Component | Input → output and consumer | Decision and cost of removal |
|---|---|---|
| [POS batch](../ingestion/batch/) | Sales → date-partitioned Parquet; validated returns and a committed loyalty extract → Spectrum finance and Spark marketing. | **KEEP**. Sales/returns tie to a validated delivery; identity consumes an independently committed narrow extract. **REMOVE** the Kafka POS simulator, which neither path calls. |
| [Kafka and Flink](../streaming/flink_jobs/) | Inventory and clickstream → checkpointed raw Iceberg; inventory Kafka → provisional hourly movements. | **KEEP**. Raw capture can recover transport independently of Silver processing. The speed path cannot substitute for Bronze or reconciled stock. **REMOVE** the unused raw watermark setting. |
| [Iceberg, S3 and Glue](runbooks/iceberg-glue-migration.md) | Committed files and snapshots → pinned inputs and reader manifests; Glue → direct Redshift hourly access. | **KEEP**. Reading data directories instead would include superseded files. **DEFER** the raw catalog migration and retirement of legacy `bronze.*_events`; their DDL and recovery history remain. |
| [Spark and identity](data-model/identity-resolution.md) | Pinned Bronze plus POS loyalty manifest → normalized and deduplicated Silver, audits, inventory coverage and verified identity artifacts. | **KEEP**. Finance and marketing need stable outputs under correction/replay. **INVESTIGATE** broad scans and redundant checkpoint arguments; retain replay input/receipt contracts. |
| [Redshift, dbt and MetricFlow](data-model/platform-layers.md) | Spectrum, Gold and published cutoff → dimensional facts, summaries, serving views and generated dashboard SQL. | **KEEP**. Dropping external schemas, historical keys or published models breaks consumers. **INVESTIGATE** physical summaries with usage and query-plan evidence, not source references alone. |
| [Airflow and WAP](../orchestration/airflow/) | Schedule/availability → jobs, dbt pending tests, publish receipts and retryable promotion. | **KEEP**. Catalog has its own release, warehouse can continue POS on inventory failure, and marketing owns only its Gold. **SIMPLIFY** the common finance selection and validate the existing delegated catalog alert. |
| [Great Expectations](../quality/great_expectations/) | Canonical Silver → Silver contract evidence and operational alerts. | **KEEP**. Silver observability does not replace dbt source/Gold reconciliation or the pending publish gate. Measure scan cost before consolidating assertions. |
| [Streamlit](../dashboard/) and [metadata](../scripts/common/metadata_observer.py) | Serving SQL and rollups, plus fail-open pipeline signals → dashboard, separate from the replay registry. | **REMOVE** an unreferenced SQL constant, not the C360 serving view. **INVESTIGATE** the raw local preview; retain the warehouse path and operational signals. |
| [Terraform](../infra/terraform/), [cloud scripts](../scripts/cloud/) and [local scripts](../scripts/local/) | Cloud provisioning/artifact delivery versus Docker/DuckDB simulations and tests. | **KEEP** both operating modes. **SIMPLIFY** duplicated guidance and verify the smoke wrapper before consolidating deployment entry points. |

### Grain, keys and historical contracts

- **Finance:** sales and returns are separate line-grain facts with separate
  transaction dates. Conformed store, date and product keys support
  drill-across. Aggregate each fact before combining them for reporting;
  joining raw sales lines to raw return lines would fan out amounts.
- **Inventory:** movement is sparse and additive over time; stock position is
  dense daily history from opening balances and movements, semi-additive
  across dates. Both are different from the recent provisional position.
  Keep the canonical cutoff and inventory publication row atomic.
- **Marketing:** `fact_customer_session` uses reconstructed session instances,
  not a raw device ID. Identity mappings and consent differ from activity
  attribution. Preserve unknown/anonymous handling and re-keying on a
  corrected session. RFM uses confirmed POS revenue, not inferred web sales.
- **Dimensions and aggregates:** retain business keys for joins to source
  events, surrogate keys for fact relationships, and as-of date resolution
  for product Type 2 history. Avoid a new Type 2 dimension, duplicated
  calculation or persisted serving table without a measured requirement.
  Keep dbt as the authority for facts/rollups and MetricFlow for governed
  metrics. See [dimensional grains](data-model/dimensional-model.md).

### Branch comparison

Main targets Redshift Spectrum, S3, MSK and MWAA/EMR; only the hourly inventory
feed uses direct Glue Iceberg reads. The local branch uses Docker Kafka and
Flink, local Iceberg manifests and DuckDB, with seed mode for fixtures.
Local has additional stable-key/link-reversal and finance-release logic
that is not a blanket cloud port. Both use bounded union-find. The branch
review covered CI, entry points, deployment packaging, wrappers and
references in both Git trees; only `main` is changed here.

## Cleanup completed

| Component | Previous responsibility | Change and reason | Risk |
|---|---|---|---|
| Kafka POS simulator and [batch tests](../tests/unit/test_generate_pos_parquet.py) | An uncalled alternate generator; referenced only in unit tests. | Remove module and move key/quantity/store/loyalty assertions to the active Parquet generator. Keep the legacy bootstrap topic and existing partitions. | Low: no known caller; deterministic sales and returns compared. |
| [DAG verification](../tests/integration/verify_dagbag.py) | Required a direct alert on every task even when the sensor delegated it. | Verify the soft-fail sensor's direct `all_done` handoff to the warning task; cover success, failure, skip and missing states. | Low: no scheduler or alert behavior change. |
| [Flink config](../streaming/config/flink_conf.yaml) | Forwarded an unused Bronze watermark alongside the active provisional watermark. | Remove the Bronze option and forwarding. Keep the Silver default, override and validation. | Low: capture SQL for both raw streams and the active interval compared. |
| [Finance selectors](../orchestration/airflow/plugins/dbt_selectors.py) | DAG and quality commands independently repeated the finance scope. | Share mart and audit selections while retaining source tests only in the audit and preserving inventory hold exclusions. | Low: same rendered commands and dependencies in packaged DAGs. |
| [Dashboard](../dashboard/data.py) | Unreferenced C360 query constant and duplicated usage text. | Remove orphan query, deduplicate docs and clarify limits of the local preview. | Low: active SQL and dbt serving objects unchanged. |
| [README](../README.md), [architecture](../ARCHITECTURE.md) and [setup](ENVIRONMENTS.md) | Repeated lineage and drifted setup examples. | Use a short entry point and authoritative references; correct Bronze/Glue/loyalty lineage and branch-specific environments. | Low: retained ADRs, runbooks and historical evidence. |

## Verification

Baseline checks used a detached checkout of `0d6db0d`. The comparison used
the maintenance branch at `63c680c`; later audit and layer-guide edits are
documentation only. Checks ran from each repo root unless noted.

| Check | Result |
|---|---|
| `python -m pytest tests/unit -q` with CI dependencies on Python 3.11 | Baseline: 690 passed. Cleanup: 691 passed, 0 failed or skipped. Both exit 0. |
| `python scripts/cloud/build_mwaa_plugins.py` and `python tests/integration/verify_dagbag.py orchestration/airflow/dags`, with extracted plugins and real Airflow 2.8.1 | Baseline verifier exit 1: the catalog sensor intentionally delegates its alert. Cleanup exit 0: 6 DAGs and 65 tasks. Schedules, commands, dependencies, task retries/timeouts and alert callback names matched. |
| `dbt deps`, `dbt compile --select path:models`, pending finance/catalog and pending marketing compiles, and `dbt ls` against the shared finance audit selector (`--profiles-dir . --target local`, project directory in the isolated checkout) | All exit 0. No dbt files changed; the finance selection resolves and emits the same task command. |
| `python -m pytest tests/integration/test_dbt_idempotency.py -q -m integration_duckdb` in the detached checkout with a disposable dbt profile/database | 1 passed, exit 0. This verifies the unchanged dbt project on DuckDB, not Redshift publication. |
| `python -m ingestion.batch.generate_pos_parquet --date 2026-11-21 --transaction-count 250` and `python -m ingestion.batch.generate_pos_returns_parquet --date 2026-11-24` with isolated output paths | Exit 0; PyArrow comparison matched values and schema for 733 sales lines and one return. |
| Flink `capture_statements` for both streams and dashboard constants | Equality checks exit 0. Raw Bronze SQL and provisional inventory override matched; every remaining named dashboard SQL query matched. |
| Ruff, `python -m compileall`, `bash -n streaming/bin/submit_flink_job.sh`, `git diff --check`, relative Markdown links and retirement reference search | All passed. Identity and product seed `--check` commands also passed (two fixtures and two seeds). |

One module was deleted and the duplicated finance build/audit selection was
consolidated. No dependencies, published relations, business transformations,
jobs or tasks were removed. Code, configuration and tests shrank by 111 lines
net. No runtime or resource improvement was measured. No Docker end-to-end loop,
live Kafka/Flink, standalone Spark replay, MWAA scheduling or AWS/Redshift
deployment was run in this checkout. GitHub CI runs the standalone Spark and
other offline integration checks independently.

## Remaining work, in order

| Priority | Component | Problem and recommendation | Benefit | Technical effort |
|---|---|---|---|---|
| 1 | [MSK smoke launcher](../scripts/cloud/run_msk_producers.ps1) | **INVESTIGATE:** the generated remote script installs from the work dir before fetching its files, stages `ingestion/` without the referenced `streaming.flink_jobs.event_types`, and uses bare `wait`. Add a wrapper regression for staged imports and explicit child exits, then test on isolated EMR. | Trustworthy smoke result and fewer diagnosis steps. | Small wrapper fix; separate remote validation. |
| 2 | [Local dashboard](../dashboard/data.py) | **SIMPLIFY:** the legacy raw-Parquet preview globs files and can show movement as position without opening balances. Use the existing snapshot-aware DuckDB serving relation or relabel/retire the preview after checking consumers. | Remove a misleading stock display and duplicate calculation. | Small adapter change; Docker and snapshot parity checks. |
| 3 | [Spark replay and submissions](../spark/identity_resolution/) | **DEFER:** audit checkpoint-dir usage, repeated packaging and the former `partition_coverage` helper. Remove CLI compatibility only once all wrappers are migrated; move replay assertions to the current coverage contract first. | Smaller job surface without loss of regression evidence. | Coordinated cloud/local runners and replay verification. |
| 4 | [Inventory and Silver scans](data-model/inventory.md) | **INVESTIGATE:** profile Spark scan volume, export bytes and GE read cost on representative runs. Validate Flink/Spark acceptance on the shared portion of the contract with the same events, including late arrivals. | Target real cost or drift without weakening completeness. | Runtime metrics and correction/backfill fixtures. |
| 5 | [Serving, summaries and catalogs](data-model/platform-layers.md) | **DEFER:** use Redshift query history, owners, `EXPLAIN` and recovery rehearsals before replacing a stored summary with a view, retiring legacy Spectrum DDL or migrating off a manifest. | Less storage or operational surface where evidence supports it. | Multi-consumer and recovery validation; separate decisions. |

Keep the raw, canonical and published contracts, including the independent
release and recovery boundaries. Start the next pass with the smoke launcher
and preview correctness; let measured usage and recovery tests decide larger
storage and compute simplifications.
