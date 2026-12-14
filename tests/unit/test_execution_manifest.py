import io
import json
import os
from datetime import datetime, timezone

import pytest

from scripts.local.load_iceberg_to_duckdb import _EXPORTS, _pin_consumer_exports
from spark.identity_resolution.execution_manifest import CustomerKeyRevisions, ExecutionRegistry
from spark.identity_resolution.kafka_frontier import PartitionFrontier, PublishedFrontier
from spark.identity_resolution.replay_inputs import CoverageInputs, isolated_paths, validate_intent

pytestmark = pytest.mark.unit


def _attempt(attempt_id="INV-R1", version=901):
    return {"schema_version": 1, "execution_id": attempt_id, "inputs": [{"version_id": version}]}


def test_registry_rejects_rebinding_an_attempt_and_keeps_failed_input_evidence(tmp_path):
    registry = ExecutionRegistry(tmp_path.as_uri())
    registry.write("INV-R1", "inputs", _attempt())
    with pytest.raises(FileExistsError):
        registry.write("INV-R1", "inputs", _attempt(version=902))
    assert registry.read("INV-R1", "inputs") == _attempt()
    with pytest.raises(FileNotFoundError):
        registry.read("INV-R1", "completed")
    registry.write("INV-R2", "inputs", _attempt("INV-R2", 902))
    assert registry.read("INV-R2", "inputs")["inputs"][0]["version_id"] == 902


def test_interrupted_registration_exposes_no_partial_input(tmp_path, monkeypatch):
    registry = ExecutionRegistry(str(tmp_path))

    def interrupted(*_):
        raise OSError("interrupted before atomic link")

    monkeypatch.setattr(os, "link", interrupted)
    with pytest.raises(OSError, match="interrupted"):
        registry.write("INV-R1", "inputs", _attempt())
    assert list((tmp_path / "run=INV-R1").iterdir()) == []


def test_registry_s3_uses_only_conditional_create():
    class Store:
        contents = {}

        def put_object(self, *, Bucket, Key, Body, IfNoneMatch, ContentType):
            assert (IfNoneMatch, ContentType) == ("*", "application/json")
            if (Bucket, Key) in self.contents:
                raise FileExistsError(Key)
            self.contents[Bucket, Key] = Body

        def get_object(self, *, Bucket, Key):
            return {"Body": io.BytesIO(self.contents[Bucket, Key])}

    registry = ExecutionRegistry("s3://bucket/execution_registry", s3=Store())
    registry.write("INV-R1", "inputs", _attempt())
    with pytest.raises(FileExistsError):
        registry.write("INV-R1", "inputs", _attempt(version=903))
    assert registry.read("INV-R1", "inputs") == _attempt()
    with pytest.raises(ValueError, match="Invalid execution ID"):
        registry.read("../INV-R1", "inputs")


def test_key_registry_keeps_pinned_versions_and_rejects_competing_allocations(tmp_path):
    registry = CustomerKeyRevisions(tmp_path.as_uri())
    assert registry.head() == (0, {})
    assert registry.append(0, {}, {}) == 1
    initial = {"loyalty:L1001": 10}
    assert registry.append(1, {}, initial) == 2
    with pytest.raises(FileExistsError):
        registry.append(1, {}, {"loyalty:L2002": 10})
    extended = {**initial, "loyalty:L2002": 100_000_001}
    assert registry.append(2, initial, extended) == 3
    assert registry.head() == (3, extended)
    assert registry.read(2) == initial
    assert registry.append(3, extended, extended) == 3
    with pytest.raises(ValueError, match="cannot replace"):
        registry.append(3, extended, {"loyalty:L2002": 100_000_001})


def test_coverage_roundtrip_preserves_boundaries_and_original_clock():
    inputs = CoverageInputs(
        {0: PartitionFrontier(0, 100, 110), 1: PartitionFrontier(1, None, None)},
        PublishedFrontier("older", 2026112009, {0: 90, 1: 30}, [{"missing_offset_count": 1}]),
        datetime(2026, 11, 21, 1, 15, tzinfo=timezone.utc), "inventory.events.v1", 2, 60, 3600, frozenset({0}),
    )
    assert CoverageInputs.from_document(json.loads(json.dumps(inputs.document()))) == inputs


def test_isolated_paths_and_restate_require_explicit_intent():
    validate_intent("replay", "INV-R1", "", "")
    validate_intent("restate", "", "2026-11-20", "2026-11-21")
    with pytest.raises(ValueError, match="only for replay"):
        validate_intent("scheduled", "INV-R1", "", "")
    with pytest.raises(ValueError, match="ordered"):
        validate_intent("restate", "", "2026-11-21", "2026-11-20")
    assert isolated_paths("file:///warehouse/", "R1") == (
        "file:///warehouse/historical_runs/run=R1/iceberg",
        "file:///warehouse/historical_runs/run=R1/exports",
        "file:///warehouse/historical_runs/run=R1/checkpoints",
    )


def test_duckdb_pins_one_complete_stream_release_even_when_table_pointers_move(tmp_path):
    root = tmp_path / "consumer_current"
    releases = root / "releases"
    releases.mkdir(parents=True)
    inventory = {name for name in _EXPORTS if name.startswith("inventory_")}
    exports = {}
    for name in inventory:
        name_root = root / name
        path = name_root / "run=INV-R1" / "part.parquet"
        path.parent.mkdir(parents=True)
        path.touch()
        exports[name] = [{"url": path.as_uri()}]
        # A half-written second attempt's per-table pointer is not a release.
        bad = [{"url": (name_root / "run=INV-R2" / "missing.parquet").as_uri()}]
        (name_root / "manifest").write_text(json.dumps({"entries": bad}), encoding="utf-8")
    (releases / "inventory.json").write_text(
        json.dumps({"execution_id": "INV-R1", "exports": exports}), encoding="utf-8",
    )
    assert _pin_consumer_exports(tmp_path)["inventory_events"][0].parent.name == "run=INV-R1"
