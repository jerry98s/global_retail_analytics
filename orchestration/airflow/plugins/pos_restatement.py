"""POS restatement range for manual runs of warehouse_daily_batch_pipeline.

A run triggered with ``restate_from`` / ``restate_to`` (inclusive, YYYY-MM-DD)
keeps the delivered POS and returns files, registers every partition in the
range for both, and passes the range to dbt so fact_sales, fact_returns and
sales_daily_store replace exactly those days. Without them the run is the
normal daily load of ``ds``.

``restate_empty_dates`` lists days inside the range whose corrected delivery
legitimately has no lines; dbt clears only those. Any other day without
source lines fails the audit, so a missing file cannot publish as an empty day.

The DAG exposes these as Jinja macros; they import nothing from Airflow so the
validation is unit-testable.
"""

from __future__ import annotations

import json
import re
from datetime import date, timedelta
from typing import Any

_ISO_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _parse(name: str, value: Any) -> date:
    text = str(value)
    if not _ISO_DATE.match(text):
        raise ValueError(f"{name} must be YYYY-MM-DD, got {text!r}")
    try:
        return date.fromisoformat(text)
    except ValueError as exc:
        raise ValueError(f"{name} is not a real date: {text!r}") from exc


def restatement_range(params: dict[str, Any]) -> tuple[date, date] | None:
    """Validated (from, to) when both params are set, None when neither is."""
    start, end = params.get("restate_from"), params.get("restate_to")
    if start in (None, "") and end in (None, ""):
        return None
    if start in (None, "") or end in (None, ""):
        raise ValueError("restate_from and restate_to must be set together")
    first, last = _parse("restate_from", start), _parse("restate_to", end)
    if first > last:
        raise ValueError(f"restate_from {first} is after restate_to {last}")
    return first, last


def restatement_empty_dates(params: dict[str, Any]) -> list[date]:
    """Validated authorized empty days, sorted; [] when none are listed."""
    raw = params.get("restate_empty_dates")
    if raw in (None, "", []):
        return []
    if isinstance(raw, str) or not isinstance(raw, (list, tuple)):
        raise ValueError("restate_empty_dates must be a list of YYYY-MM-DD dates")
    window = restatement_range(params)
    if window is None:
        raise ValueError("restate_empty_dates needs restate_from and restate_to")
    first, last = window
    days = sorted({_parse("restate_empty_dates", value) for value in raw})
    for day in days:
        if not first <= day <= last:
            raise ValueError(f"restate_empty_dates {day} is outside {first}..{last}")
    return days


def is_restatement(params: dict[str, Any]) -> bool:
    restatement_empty_dates(params)
    return restatement_range(params) is not None


def pos_partition_dates(params: dict[str, Any], ds: str) -> list[str]:
    """POS dt= partitions the run must register: the range, else just ``ds``."""
    window = restatement_range(params)
    if window is None:
        return [_parse("ds", ds).isoformat()]
    first, last = window
    return [(first + timedelta(days=n)).isoformat() for n in range((last - first).days + 1)]


def pos_dbt_vars(
    params: dict[str, Any], delivery: str | None = None,
) -> str:
    """dbt --vars JSON for the pending build and audit of this run."""
    dbt_vars: dict[str, Any] = {"wap_phase": "pending"}
    window = restatement_range(params)
    if window is not None:
        dbt_vars["pos_restate_from"] = window[0].isoformat()
        dbt_vars["pos_restate_to"] = window[1].isoformat()
    empty_days = restatement_empty_dates(params)
    if empty_days:
        dbt_vars["pos_restate_empty_dates"] = [day.isoformat() for day in empty_days]
    if delivery is not None:
        publication = json.loads(delivery)
        delivery_id = publication["run_id"]
        if not re.fullmatch(r"[A-Za-z0-9_-]+", delivery_id):
            raise ValueError("Invalid POS delivery ID")
        dbt_vars["pos_source_delivery_id"] = delivery_id
        coverage = publication["coverage_through_date_key"]
        if coverage is not None:
            dbt_vars["pos_coverage_through_date_key"] = int(coverage)
    return json.dumps(dbt_vars)


AIRFLOW_MACROS = {
    "pos_is_restatement": is_restatement,
    "pos_partition_dates": pos_partition_dates,
    "pos_dbt_vars": pos_dbt_vars,
}
