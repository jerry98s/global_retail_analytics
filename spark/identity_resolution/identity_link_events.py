"""Operator-pinned local relationship evidence, independent of browser logins.

The local trust boundary is the expected SHA-256 supplied separately by the
operator, not the manifest's self-declared source label or a clickstream field.
This models a local authority input; it does not authenticate a production
issuer. A manifest is a complete evidence history for its pinned release.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal

try:  # package import in tests; script import under spark-submit
    from .graph_logic import EDGE_VERIFIED_LOYALTY_LINK, PREFIX_CUSTOMER, PREFIX_LOYALTY, Edge
except ImportError:  # pragma: no cover - spark-submit script mode
    from graph_logic import EDGE_VERIFIED_LOYALTY_LINK, PREFIX_CUSTOMER, PREFIX_LOYALTY, Edge

SCHEMA_VERSION = "1.0.0"
LOCAL_SOURCE = "local-loyalty-authority"
_TIMESTAMP = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?"
    r"(?:Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])"
)
_INVALID_ID_CHARACTER = re.compile(r"[\x00-\x1f\x7f\ud800-\udfff]")
_SHA256 = re.compile(r"[0-9a-fA-F]{64}")


@dataclass(frozen=True)
class LinkTransition:
    operation: Literal["verify", "revoke"]
    customer_id: str
    loyalty_id: str
    revision: int

    @property
    def pair(self) -> tuple[str, str]:
        return self.loyalty_id, self.customer_id


@dataclass(frozen=True)
class LinkEventBatch:
    event_id: str
    effective_at: datetime
    transitions: tuple[LinkTransition, ...]


@dataclass(frozen=True)
class IdentityLinkManifest:
    schema_version: str
    source: str
    manifest_version: int
    sha256: str
    batches: tuple[LinkEventBatch, ...]


def _object(value: object, fields: set[str], context: str) -> dict:
    if not isinstance(value, dict) or set(value) != fields:
        raise ValueError(f"{context} must contain exactly: {', '.join(sorted(fields))}")
    return value


def _identifier(value: object, field: str) -> str:
    if not isinstance(value, str) or not value or value != value.strip() or _INVALID_ID_CHARACTER.search(value):
        raise ValueError(f"{field} must be a non-empty, unpadded identifier without control characters or surrogates")
    return value


def _positive_int(value: object, field: str) -> int:
    if not isinstance(value, int) or isinstance(value, bool) or value < 1:
        raise ValueError(f"{field} must be a positive integer")
    return value


def _timestamp(value: object) -> datetime:
    if not isinstance(value, str) or not _TIMESTAMP.fullmatch(value):
        raise ValueError("effective_at must be an RFC 3339 timestamp with an offset and at most six fractional digits")
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)
    except (ValueError, OverflowError) as exc:
        raise ValueError("effective_at is not a valid timestamp representable in UTC") from exc


def _transition(value: object, operation: Literal["verify", "revoke"], field: str) -> LinkTransition:
    relationship = _object(value, {"customer_id", "loyalty_id", "revision"}, field)
    return LinkTransition(
        operation,
        _identifier(relationship["customer_id"], f"{field}.customer_id"),
        _identifier(relationship["loyalty_id"], f"{field}.loyalty_id"),
        _positive_int(relationship["revision"], f"{field}.revision"),
    )


def _event(value: object) -> LinkEventBatch:
    operation = value.get("operation") if isinstance(value, dict) else None
    common = {"event_id", "effective_at", "operation"}
    if operation == "correct":
        event = _object(value, common | {"from_relationship", "to_relationship"}, "correction")
        old = _transition(event["from_relationship"], "revoke", "from_relationship")
        new = _transition(event["to_relationship"], "verify", "to_relationship")
        if old.pair == new.pair:
            raise ValueError("correction must change the account/loyalty pair")
        transitions = (old, new)
    elif operation == "verify" or operation == "revoke":
        event = _object(value, common | {"relationship"}, "link event")
        transitions = (_transition(event["relationship"], operation, "relationship"),)
    else:
        raise ValueError("operation must be verify, revoke, or correct")
    return LinkEventBatch(_identifier(event["event_id"], "event_id"), _timestamp(event["effective_at"]), transitions)


def _unique_json_object(items: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in items:
        if key in result:
            raise ValueError(f"duplicate JSON key {key!r} in identity-link manifest")
        result[key] = value
    return result


def parse_identity_link_manifest(payload: bytes, *, expected_sha256: str) -> IdentityLinkManifest:
    """Verify an out-of-band pin and normalize the whole manifest or raise.

    Event IDs are global within a release. Revisions are unique per account/card
    pair, including both sides of corrections. Reordering input or repeating the
    same event leaves the normalized batches unchanged; reusing an ID or pair revision with
    different evidence invalidates the entire release.
    """
    if not isinstance(expected_sha256, str) or not _SHA256.fullmatch(expected_sha256):
        raise ValueError("expected_sha256 must be an operator-supplied SHA-256 hex digest")
    actual_sha256 = hashlib.sha256(payload).hexdigest()
    if actual_sha256 != expected_sha256.lower():
        raise ValueError("identity-link manifest SHA-256 does not match the operator pin")
    try:
        document = json.loads(payload.decode("utf-8"), object_pairs_hook=_unique_json_object)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("identity-link manifest is not valid UTF-8 JSON") from exc
    manifest = _object(document, {"schema_version", "source", "manifest_version", "events"}, "manifest")
    if manifest["schema_version"] != SCHEMA_VERSION or manifest["source"] != LOCAL_SOURCE:
        raise ValueError("unsupported identity-link manifest schema_version or source")
    version = _positive_int(manifest["manifest_version"], "manifest_version")
    if not isinstance(manifest["events"], list):
        raise ValueError("events must be an array")

    batches: dict[str, LinkEventBatch] = {}
    revisions: dict[tuple[tuple[str, str], int], str] = {}
    for raw in manifest["events"]:
        batch = _event(raw)
        if batch.event_id in batches:
            if batches[batch.event_id] != batch:
                raise ValueError(f"conflicting identity-link event_id {batch.event_id!r}")
            continue
        for transition in batch.transitions:
            key = (transition.pair, transition.revision)
            if key in revisions:
                raise ValueError(
                    f"conflicting identity-link revision {transition.revision} for pair {transition.pair!r}: "
                    f"events {revisions[key]!r} and {batch.event_id!r}"
                )
            revisions[key] = batch.event_id
        batches[batch.event_id] = batch

    return IdentityLinkManifest(
        SCHEMA_VERSION,
        LOCAL_SOURCE,
        version,
        actual_sha256,
        tuple(sorted(batches.values(), key=lambda batch: (batch.effective_at, batch.event_id))),
    )


def load_identity_link_manifest(path: str | Path, *, expected_sha256: str) -> IdentityLinkManifest:
    """Read only the explicit local path; there is no ambient or file-provided pin."""
    return parse_identity_link_manifest(Path(path).read_bytes(), expected_sha256=expected_sha256)


def active_identity_edges(manifest: IdentityLinkManifest, *, as_of: datetime) -> list[Edge]:
    """Return one graph edge per active account/card pair at an inclusive cutoff.

    Effective time orders decisions, with revision breaking ties for a pair.
    Arrival/array order never changes graph state. The first verification of
    the current active interval supplies its evidence event ID; a revoke resets
    the interval. Use both sides of each active edge as vertices, in addition to
    the graph's standalone account and POS loyalty sources.
    """
    if not isinstance(as_of, datetime) or as_of.utcoffset() is None:
        raise ValueError("as_of must be a timezone-aware datetime")
    cutoff = as_of.astimezone(timezone.utc)
    ordered = sorted(
        (
            (batch.effective_at, transition.revision, batch.event_id, transition)
            for batch in manifest.batches
            if batch.effective_at <= cutoff
            for transition in batch.transitions
        ),
        key=lambda decision: decision[:3],
    )
    active: dict[tuple[str, str], Edge] = {}
    for effective_at, _, event_id, transition in ordered:
        if transition.operation == "revoke":
            active.pop(transition.pair, None)
            continue
        timestamp = effective_at.isoformat()
        previous = active.get(transition.pair)
        active[transition.pair] = Edge(
            src=PREFIX_LOYALTY + transition.loyalty_id,
            dst=PREFIX_CUSTOMER + transition.customer_id,
            edge_type=EDGE_VERIFIED_LOYALTY_LINK,
            first_verified_at=previous.first_verified_at if previous else timestamp,
            last_verified_at=timestamp,
            evidence_event_id=previous.evidence_event_id if previous else event_id,
        )
    return [active[pair] for pair in sorted(active)]
