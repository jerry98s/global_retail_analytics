"""Run the inventory Silver job's raw validation, dedup and window SQL.

Runs inside the local Flink image (PyFlink 1.17.1)::

    docker run --rm -v <repo>/streaming:/opt/streaming -v <repo>/tests:/opt/tests \
        -v <repo>/spark/identity_resolution:/opt/inventory-contract:ro \
        retail-analytics/flink:1.17.1 python /opt/tests/integration/verify_flink_inventory_dedup.py

The fixture uses the reference Nov 20-22 speed-layer events, a same-window
conflict, and additional invalid inputs. The bounded source flushes every
window for inspection. Live late arrival and Kafka recovery need a separate
test with actual watermarks and checkpoints.
"""

from __future__ import annotations

import json
import sys

sys.path.insert(0, "/opt/streaming/flink_jobs")
sys.path.insert(0, "/opt/inventory-contract")

from pyflink.common import RowKind  # noqa: E402
from pyflink.datastream import StreamExecutionEnvironment  # noqa: E402
from pyflink.table import DataTypes, EnvironmentSettings, ExplainDetail, StreamTableEnvironment  # noqa: E402

from inventory_silver_job import hourly_select_sql, validated_inventory_events  # noqa: E402

EVENTS = [
    (1, "2026-11-20T09:10:00+00:00", -5),
    (2, "2026-11-20T09:25:00.25+00:00", 10),
    (1, "2026-11-20T09:10:00+00:00", -5),
    (1, "2026-11-20T09:40:00+00:00", 100),  # Same-window payload conflict.
    (3, "2026-11-20T18:05:00+08:00", -3),  # 10:05 UTC.
    (5, "2026-11-21T11:05:00Z", -2),
]
EXPECTED = {(20261120, 9, 5, 10), (20261120, 10, -3, 0),
            (20261121, 11, -2, 0), (20261122, 8, 3, 3),
            (20261122, 9, 2**32 - 2, 2**32 - 2)}


def payload(event_id, event_time="2026-11-20T09:10:00Z", qty_delta=999, **overrides):
    event = dict(event_id=f"0806905c-5179-4839-a900-{event_id:012}", event_time=event_time,
                 store_id="STORE-001", product_id="PROD-0001", qty_delta=qty_delta,
                 event_type="adjustment", scanner_id="SCANNER-01", schema_version="2.0.0")
    event.update(overrides)
    return json.dumps(event).encode()


def main() -> int:
    missing_scanner = json.loads(payload(99, "2026-11-21T12:15:00Z", -8))
    del missing_scanner["scanner_id"]
    records = [payload(*event) for event in EVENTS]
    records.extend([
        payload(4, event_time="2026-11-20T09:40:00-garbage"),
        json.dumps(missing_scanner).encode(),
        payload(7, qty_delta="999"),
        payload(8, qty_delta=2**31),
        payload(9, is_late="false"),
        payload(10, schema_version="3.0.0"),
        payload(11, event_type="shipment"),
        payload(12, product_id="P1"),
        payload(13, qty_delta=True),
        b"{broken",
        b"\xff",
        None,
        payload(6, "2026-11-22T08:10:00Z", 3),
        payload(14, "2026-11-22T09:10:00Z", 2**31 - 1),
        payload(15, "2026-11-22T09:20:00Z", 2**31 - 1),
    ])
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)
    t_env = StreamTableEnvironment.create(env, EnvironmentSettings.in_streaming_mode())
    raw = t_env.from_elements([(value,) for value in records],
                              DataTypes.ROW([DataTypes.FIELD("raw_payload", DataTypes.BYTES())]))
    inventory = validated_inventory_events(t_env, raw, watermark_interval="INTERVAL '60' SECOND")
    t_env.create_temporary_view("inventory_events", inventory)
    select = hourly_select_sql(
        source="inventory_events", window_interval="INTERVAL '1' HOUR",
    )

    plan = t_env.explain_sql(select, ExplainDetail.CHANGELOG_MODE)
    physical = plan.split("== Optimized Physical Plan ==", 1)[-1].split("== Optimized Execution Plan ==", 1)[0]
    print(physical.strip())
    modes = {m for m in ("changelogMode=[I]", "changelogMode=[I,UB,UA]", "changelogMode=[I,UA]",
                         "changelogMode=[I,UB,UA,D]", "changelogMode=[I,D]") if m in physical}
    append_only = modes == {"changelogMode=[I]"}
    print(f"changelog modes in plan: {sorted(modes)}; append-only: {append_only}")

    rows, kinds = set(), []
    with t_env.execute_sql(select).collect() as results:
        for row in results:
            kinds.append(row.get_row_kind())
            rows.add((row[0], row[1], row[4], row[5]))
    print(f"row kinds: {[k.name for k in kinds]}")
    print(f"rows (date_key, hour, qty_delta_hour, qty_received_hour): {sorted(rows)}")

    ok = append_only and len(kinds) == len(EXPECTED) and all(k == RowKind.INSERT for k in kinds) and rows == EXPECTED
    print("PASS" if ok else f"FAIL: expected append-only rows {sorted(EXPECTED)}")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
