# V2 local verification

The demo runtime was exercised at `5bc68ea` on
`cursor/lean-retail-v2-720b`, from the repository root on Linux with Python
3.12.3, dbt Core 1.12.8, dbt-duckdb 1.12.0 and DuckDB 2.0.1. The checks
used a fresh `.local/demo-final` data root and an isolated venv. Scope:
generated Parquet, real dbt candidate builds/tests, and DuckDB publication.

| Command (from repo root) | Exit | Observed result |
|---|---:|---|
| `make setup DEMO_VENV=.local/demo-clean-venv` | 0 | New venv using only the demo requirements; Ubuntu's `python3-venv` prerequisite was installed first. |
| `make generate run report DEMO_VENV=.local/demo-clean-venv DEMO_ROOT=.local/demo-final` | 0 | Three initial releases in 9.65 s; stock 114 at S01; two stores retained `T100`; C001 eligible. |
| `make run report reconcile VERSION=2 DEMO_VENV=.local/demo-clean-venv DEMO_ROOT=.local/demo-final` | 0 | Three corrected releases in 9.75 s; 20 of 20 finance comparisons zero variance. Old net sale 9,000 → 8,500 in MYR minor units; refund 2,000 on its own date; late movement takes S01 closing stock to 111; C001 no longer eligible. |
| `make run VERSION=2 DEMO_VENV=.local/demo-clean-venv DEMO_ROOT=.local/demo-final` | 0 | All three domains report `unchanged`. |
| `make test DEMO_VENV=.local/demo-clean-venv` | 0 | 10 integration scenarios passed, including bad finance amounts, missing input, conflicting revisions and rollback mid-publication. |
| `.local/demo-venv/bin/python -m pytest tests/unit -q` | 0 | 690 existing offline tests passed. |
| `.local/demo-venv/bin/ruff check ingestion streaming scripts quality orchestration spark tests demo` | 0 | Passed. |
| `.local/demo-venv/bin/python -m compileall -q ingestion streaming scripts quality orchestration spark demo` | 0 | Passed; the first compile emitted an existing V1 Airflow invalid-escape `SyntaxWarning`. |
| `git diff --check origin/main...HEAD` | 0 | Passed. |

These are synthetic fixture timings, excluding package installation. They
are not a MacBook benchmark, production-volume performance result, or a V1
speedup comparison. The retained V1 streaming/cloud workflow, Redshift
publication, and AWS costs were not rerun or measured by this check.
