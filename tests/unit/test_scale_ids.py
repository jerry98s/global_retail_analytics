import json
import shlex
from pathlib import Path, PurePosixPath

import pytest

from scripts.local.benchmark_identity import (
    _identity_command,
    _manifest_files,
    parse_cpu_percent,
    parse_mem_usage,
    parse_stages,
)
from spark.identity_resolution.event_contract import INVENTORY_ID_PATTERNS
from spark.identity_resolution.scale_ids import (
    remap_clickstream,
    remap_event,
    remap_inventory,
    tag_identifier,
)


def test_tag_leaves_blanks_and_suffixes_the_rest() -> None:
    assert tag_identifier(None, 2) is None
    assert tag_identifier("  ", 2) == "  "
    assert tag_identifier("CUST-1", 2) == "CUST-1#r2"


def test_clickstream_replica_changes_people_and_keeps_the_verified_flag() -> None:
    payload = json.dumps({
        "event_id": "e1",
        "session_id": "s1",
        "session_instance_id": "i1",
        "client_id": "device-1",
        "customer_id": "CUST-1",
        "event_type": "login",
        "properties": {"loyalty_id": "LOYAL-1", "loyalty_link_verified": True},
    }).encode()
    remapped = json.loads(remap_event(payload, 3, "clickstream"))
    assert remapped["customer_id"] == "CUST-1#r3"
    assert remapped["client_id"] == "device-1#r3"
    assert remapped["session_instance_id"] == "i1#r3"
    assert remapped["event_id"] == "e1#r3"
    assert remapped["properties"]["loyalty_id"] == tag_identifier("LOYAL-1", 3)
    assert remapped["properties"]["loyalty_link_verified"] is True
    assert remapped["event_type"] == "login"


def test_anonymous_customer_stays_null_and_bad_json_is_kept() -> None:
    payload = json.dumps({"event_id": "e", "customer_id": None, "properties": {}}).encode()
    remapped = json.loads(remap_clickstream(payload, 0))
    assert remapped["customer_id"] is None
    assert remap_clickstream(b"\xff", 1) == b"\xff"


def test_inventory_retags_only_the_event() -> None:
    payload = json.dumps({"event_id": "e", "store_id": "S1", "product_id": "P1"}).encode()
    remapped = json.loads(remap_inventory(payload, 4))
    assert remapped == {"event_id": "e#r4", "store_id": "S1", "product_id": "P1"}


def test_replicas_do_not_share_ids() -> None:
    payload = json.dumps({"event_id": "e", "customer_id": "C"}).encode()
    first = json.loads(remap_event(payload, 0, "clickstream"))
    second = json.loads(remap_event(payload, 1, "clickstream"))
    assert first["customer_id"] != second["customer_id"]


def test_valid_inventory_id_stays_valid_and_duplicate_deliveries_still_match() -> None:
    payload = json.dumps({"event_id": "11223344-1234-5678-90ab-abcdef123456"})
    first = json.loads(remap_event(payload, 0, "inventory"))["event_id"]
    assert INVENTORY_ID_PATTERNS["event_id"].fullmatch(first)
    assert first == json.loads(remap_event(payload, 0, "inventory"))["event_id"]
    assert first != json.loads(remap_event(payload, 1, "inventory"))["event_id"]


def test_observed_orders_stay_valid_and_are_disjoint_across_replicas() -> None:
    payload = json.dumps({"properties": {"order_id": "ORDER-ABCDEF123456"}})
    ids = {json.loads(remap_event(payload, replica, "clickstream"))["properties"]["order_id"]
           for replica in range(10)}
    assert len(ids) == 10
    assert all(value.startswith("ORDER-") and len(value) == 18 and value[6:].isalnum() for value in ids)


def test_memory_usage_parses_docker_stats() -> None:
    assert parse_mem_usage("1.5GiB / 8GiB") == 1536
    assert parse_mem_usage("512MiB / 8GiB") == 512
    assert parse_mem_usage("") is None
    assert parse_mem_usage("n/a") is None


def test_cpu_percent_allows_more_than_one_core() -> None:
    assert parse_cpu_percent("250.50%") == 250.5
    assert parse_cpu_percent("") is None
    assert parse_cpu_percent("n/a") is None


def test_stage_lines_parse_with_a_log_prefix() -> None:
    log = 'INFO 26/11/21 BENCHMARK_STAGE {"input_bytes": 10, "seconds": 1.5, "stage": "inventory_promote"}\n'
    stages = parse_stages(log)
    assert stages["inventory_promote"]["seconds"] == 1.5
    assert stages["inventory_promote"]["input_bytes"] == 10


def test_benchmark_submits_all_workloads_as_an_isolated_full_rebuild() -> None:
    warehouse = PurePosixPath("/tmp/benchmark/scale-5")
    args = shlex.split(_identity_command(warehouse, "2g", "benchmark-build"))
    assert args[args.index("--mode") + 1] == "all"
    assert args[args.index("--run-mode") + 1] == "full_rebuild"
    assert args[args.index("--execution-id") + 1] == "benchmark-build"
    assert args[args.index("--bronze-warehouse") + 1] == f"file://{warehouse}"
    assert args[args.index("--silver-warehouse") + 1] == f"file://{warehouse}"
    assert {"execution_manifest.py", "replay_inputs.py", "snapshot_lineage.py"} <= set(
        args[args.index("--py-files") + 1].split(","),
    )
    assert "--kafka-bootstrap-servers" not in args


def test_benchmark_reads_only_exports_listed_in_the_current_attempt_manifest(tmp_path: Path) -> None:
    exports = PurePosixPath("/tmp/benchmark/scale-5/historical_runs/run=benchmark-build/exports")
    name = "identity_edges"
    base = tmp_path / name
    part = base / "run=benchmark-build" / "part-0.parquet"
    part.parent.mkdir(parents=True)
    part.touch()
    (part.parent / "unlisted.parquet").touch()
    manifest = base / "manifest"
    manifest.write_text(json.dumps({"entries": [
        {"url": f"file:{exports}/{name}/run=benchmark-build/part-0.parquet"},
    ]}), encoding="utf-8")
    assert _manifest_files(tmp_path, exports, name) == [part]

    manifest.write_text(json.dumps({"entries": [
        {"url": f"file:/tmp/benchmark/scale-5/consumer_current/{name}/run=old/part-0.parquet"},
    ]}), encoding="utf-8")
    with pytest.raises(ValueError, match="outside this attempt"):
        _manifest_files(tmp_path, exports, name)
