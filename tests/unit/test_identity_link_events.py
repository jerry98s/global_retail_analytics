"""Epoch, conflict, and connected-component tests for local link evidence."""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path

import pytest

from spark.identity_resolution.graph_logic import assign_resolution
from spark.identity_resolution.identity_link_events import (
    IdentityLinkManifest,
    active_identity_edges,
    load_identity_link_manifest,
    parse_identity_link_manifest,
)

pytestmark = pytest.mark.unit


def _time(day: int) -> str:
    return f"2026-10-{day:02d}T00:00:00Z"


def _as_of(day: int) -> datetime:
    return datetime(2026, 10, day, tzinfo=timezone.utc)


def _pair(customer: str = "C1", loyalty: str = "L1", revision: int = 1) -> dict:
    return {"customer_id": customer, "loyalty_id": loyalty, "revision": revision}


def _event(
    event_id: str,
    day: int,
    operation: str = "verify",
    *,
    customer: str = "C1",
    loyalty: str = "L1",
    revision: int = 1,
) -> dict:
    return {
        "event_id": event_id,
        "effective_at": _time(day),
        "operation": operation,
        "relationship": _pair(customer, loyalty, revision),
    }


def _correction() -> dict:
    return {
        "event_id": "move-card",
        "effective_at": _time(3),
        "operation": "correct",
        "from_relationship": _pair(revision=2),
        "to_relationship": _pair(customer="C2"),
    }


def _payload(*events: dict, **overrides: object) -> bytes:
    return json.dumps(
        {
            "schema_version": "1.0.0",
            "source": "local-loyalty-authority",
            "manifest_version": 1,
            "events": list(events),
            **overrides,
        }
    ).encode()


def _sha256(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def _manifest(*events: dict, **overrides: object) -> IdentityLinkManifest:
    payload = _payload(*events, **overrides)
    return parse_identity_link_manifest(payload, expected_sha256=_sha256(payload))


def test_load_requires_separate_pin_and_preserves_manifest_provenance(tmp_path: Path) -> None:
    payload = _payload(_event("issued", 1), manifest_version=7)
    pin = _sha256(payload)
    path = tmp_path / "authority.json"
    path.write_bytes(payload)

    # Get-FileHash emits uppercase; recorded provenance uses canonical lowercase.
    manifest = load_identity_link_manifest(path, expected_sha256=pin.upper())
    assert (manifest.source, manifest.schema_version, manifest.manifest_version, manifest.sha256) == (
        "local-loyalty-authority", "1.0.0", 7, pin
    )
    assert manifest.batches[0].event_id == "issued"

    path.write_bytes(payload + b"\n")
    with pytest.raises(ValueError, match="does not match the operator pin"):
        load_identity_link_manifest(path, expected_sha256=pin)
    with pytest.raises(ValueError, match="operator-supplied"):
        load_identity_link_manifest(path, expected_sha256="")


def test_browser_verification_flag_cannot_be_authority_evidence() -> None:
    forged_login = {
        "event_id": "browser1", "event_type": "login", "event_time": _time(1),
        "customer_id": "C1", "client_id": "kiosk", "session_instance_id": "visit",
        "properties": {"loyalty_id": "L1", "loyalty_link_verified": True},
    }
    browser_payload = json.dumps(forged_login).encode()
    with pytest.raises(ValueError, match="manifest must contain exactly"):
        parse_identity_link_manifest(browser_payload, expected_sha256=_sha256(browser_payload))
    with pytest.raises(ValueError, match="operation must be verify, revoke, or correct"):
        _manifest(forged_login)
    with pytest.raises(ValueError, match="unsupported.*source"):
        _manifest(_event("apparently-valid", 1), source="browser")
    assert active_identity_edges(_manifest(), as_of=_as_of(1)) == []


def test_exact_retries_and_equivalent_utc_values_are_no_ops() -> None:
    first = _event("first", 1)
    second = _event("second", 2, revision=2)
    retry = {**first, "effective_at": "2026-09-30T20:00:00-04:00"}
    canonical = _manifest(first, second)
    replay = _manifest(second, first, retry)
    assert replay.batches == canonical.batches
    assert replay.sha256 != canonical.sha256  # pins identify exact bytes, not normalized state

    (edge,) = active_identity_edges(replay, as_of=_as_of(2))
    assert asdict(edge) == {
        "src": "loyalty:L1",
        "dst": "customer:C1",
        "edge_type": "verified_loyalty_link",
        "evidence_event_id": "first",
        "first_verified_at": "2026-10-01T00:00:00+00:00",
        "last_verified_at": "2026-10-02T00:00:00+00:00",
    }


@pytest.mark.parametrize(
    ("other", "error"),
    [
        (_event("first", 2, revision=2), "conflicting identity-link event_id"),
        (_event("first", 1, customer="C2"), "conflicting identity-link event_id"),
        (_event("other", 2, "revoke"), "conflicting identity-link revision"),
        (_event("different-id", 1), "conflicting identity-link revision"),
    ],
)
def test_conflicting_event_ids_and_pair_revisions_fail(other: dict, error: str) -> None:
    first = _event("first", 1)
    for events in ((first, other), (other, first)):
        with pytest.raises(ValueError, match=error):
            _manifest(*events)


def test_revoke_reverify_and_late_effective_events() -> None:
    first = _event("initial-verify", 1)
    revocation = _event("revocation", 4, "revoke", revision=2)
    # This additional verification arrived after the revocation but is
    # effective before it, even with a higher pair revision.
    late_verify = _event("late-verify", 2, revision=3)
    reverify = _event("reverify", 6, revision=4)
    manifest = _manifest(reverify, revocation, first, late_verify)

    assert active_identity_edges(manifest, as_of=_as_of(1))[0].evidence_event_id == "initial-verify"
    assert active_identity_edges(manifest, as_of=_as_of(3))[0].last_verified_at == _as_of(2).isoformat()
    assert active_identity_edges(manifest, as_of=_as_of(4)) == []
    assert active_identity_edges(manifest, as_of=_as_of(5)) == []
    (edge,) = active_identity_edges(manifest, as_of=_as_of(6))
    assert edge.evidence_event_id == "reverify"
    assert edge.first_verified_at == edge.last_verified_at == _as_of(6).isoformat()
    assert {batch.event_id for batch in manifest.batches} == {"initial-verify", "revocation", "late-verify", "reverify"}
    assert active_identity_edges(_manifest(first), as_of=_as_of(4)) != active_identity_edges(manifest, as_of=_as_of(4))


def test_same_effective_time_uses_revision_not_input_or_event_id_order() -> None:
    initial = _event("initial", 1)
    revoke = _event("z-revoke", 3, "revoke", revision=2)
    reverify = _event("a-reverify", 3, revision=3)
    for events in ((initial, revoke, reverify), (reverify, initial, revoke)):
        (edge,) = active_identity_edges(_manifest(*events), as_of=_as_of(3))
        assert edge.evidence_event_id == "a-reverify"
        assert edge.first_verified_at == _as_of(3).isoformat()


def test_correction_is_an_atomic_normalized_batch() -> None:
    initial, correction = _event("initial", 1), _correction()
    manifest = _manifest(correction, initial, correction)
    assert len(manifest.batches) == 2
    batch = manifest.batches[1]
    assert (batch.event_id, batch.effective_at) == ("move-card", _as_of(3))
    assert [(change.operation, change.pair, change.revision) for change in batch.transitions] == [
        ("revoke", ("L1", "C1"), 2),
        ("verify", ("L1", "C2"), 1),
    ]
    assert [edge.dst for edge in active_identity_edges(manifest, as_of=_as_of(2))] == ["customer:C1"]
    (edge,) = active_identity_edges(manifest, as_of=_as_of(3))
    assert (edge.dst, edge.evidence_event_id) == ("customer:C2", "move-card")

    conflicting_target = _event("conflicting-target", 2, customer="C2")
    for events in ((initial, correction, conflicting_target), (initial, conflicting_target, correction)):
        with pytest.raises(ValueError, match="conflicting identity-link revision"):
            _manifest(*events)
    with pytest.raises(ValueError, match="correction must change the account/loyalty pair"):
        _manifest(initial, {**correction, "to_relationship": _pair(revision=3)})


def test_revoking_a_bridge_changes_components_only_without_an_alternate_path() -> None:
    nodes = {"customer:C1", "customer:C2", "loyalty:L1", "loyalty:L2"}
    first = _event("first", 1)
    second = _event("second", 1, customer="C2", loyalty="L2")
    bridge = _event("bridge", 1, customer="C2")
    revoke = _event("revoke-bridge", 3, "revoke", customer="C2", revision=2)
    alternate = _event("alternate", 2, loyalty="L2")

    def representatives(manifest: IdentityLinkManifest, day: int) -> dict[str, str]:
        rows = assign_resolution(nodes, active_identity_edges(manifest, as_of=_as_of(day)))
        return {row.identifier_value: row.component_rep_node for row in rows}

    evidence = _manifest(revoke, first, bridge, second)
    assert set(representatives(evidence, 2).values()) == {"loyalty:L1"}
    assert representatives(evidence, 3) == {
        "L1": "loyalty:L1", "C1": "loyalty:L1", "L2": "loyalty:L2", "C2": "loyalty:L2"
    }
    with_alternate = _manifest(revoke, first, bridge, alternate, second)
    assert set(representatives(with_alternate, 3).values()) == {"loyalty:L1"}


@pytest.mark.parametrize(
    ("event", "error"),
    [
        ({**_event("e", 1), "effective_at": "2026-10-01T00:00:00"}, "RFC 3339"),
        ({**_event("e", 1), "effective_at": "2026-02-29T00:00:00Z"}, "valid timestamp"),
        ({**_event("e", 1), "effective_at": "2026-10-01T00:00:00.1234567Z"}, "fractional digits"),
        (_event("e", 1, revision=True), "positive integer"),
        (_event("e", 1, revision=0), "positive integer"),
        (_event("e", 1, customer=" "), "unpadded identifier"),
        (_event("e", 1, loyalty="LOYAL\x00-ID"), "control characters"),
        (_event("e", 1, loyalty="LOYAL\ud800-ID"), "surrogates"),
    ],
)
def test_malformed_evidence_fails_closed(event: dict, error: str) -> None:
    with pytest.raises(ValueError, match=error):
        _manifest(event)


def test_manifest_rejects_duplicate_json_keys_and_unknown_schema() -> None:
    repeated = b'{"events": [], "events": []}'
    with pytest.raises(ValueError, match="duplicate JSON key"):
        parse_identity_link_manifest(repeated, expected_sha256=_sha256(repeated))
    with pytest.raises(ValueError, match="unsupported.*schema_version"):
        _manifest(schema_version="2.0.0")
    with pytest.raises(ValueError, match="manifest_version must be a positive integer"):
        _manifest(manifest_version=0)


def test_as_of_requires_explicit_offset() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        active_identity_edges(_manifest(), as_of=datetime(2026, 10, 1))
