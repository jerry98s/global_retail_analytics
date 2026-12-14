"""Plan a complete representative-to-key registry from an explicitly pinned input.

An uninitialized registry (None) is a legacy bootstrap. An initialized
registry, even if empty, allocates new keys above the legacy range. The
caller owns snapshot pinning, writes and publication.
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterable, Mapping

LEGACY_KEY_MAX = 100_000_000
FIRST_ALLOCATED_KEY = LEGACY_KEY_MAX + 1
BIGINT_MAX = 2**63 - 1

RegistryInput = Mapping[str, int] | Iterable[tuple[str, int]]


def legacy_customer_key(rep: str) -> int:
    """Return a legacy candidate, not an assignment: two reps can collide."""
    digest_prefix = hashlib.md5(rep.encode("utf-8")).hexdigest()[:8]
    return int(digest_prefix, 16) % LEGACY_KEY_MAX + 1


def _validate_representative(rep: str) -> None:
    if not isinstance(rep, str) or not rep:
        raise ValueError("component representative must be a nonempty string")


def validate_registry(registry: RegistryInput) -> dict[str, int]:
    """Copy and validate both directions, including duplicate identical rows."""
    rows = registry.items() if isinstance(registry, Mapping) else registry
    assignments: dict[str, int] = {}
    keys: set[int] = set()
    for rep, key in rows:
        _validate_representative(rep)
        if type(key) is not int or not 1 <= key <= BIGINT_MAX:
            raise ValueError("registry customer_key must be a positive BIGINT")
        if rep in assignments or key in keys:
            raise ValueError("registry must have one row per representative and per customer_key")
        assignments[rep] = key
        keys.add(key)
    return assignments


def plan_registry(
    active_reps: Iterable[str],
    registry: RegistryInput | None = None,
) -> dict[str, int]:
    """Preserve old rows and assign deterministic, non-recycled keys to new reps.

    On bootstrap, the lexicographically first rep wins each legacy candidate.
    Bootstrap losers and post-bootstrap newcomers are allocated in
    lexicographic order, independent of input and Spark partition order.
    """
    reps: set[str] = set()
    for rep in active_reps:
        _validate_representative(rep)
        reps.add(rep)
    assignments = {} if registry is None else validate_registry(registry)
    if registry is None:
        winners: dict[int, str] = {}
        for rep in sorted(reps):
            winners.setdefault(legacy_customer_key(rep), rep)
        assignments = {rep: key for key, rep in winners.items()}

    new_reps = sorted(reps.difference(assignments))
    high_watermark = max(LEGACY_KEY_MAX, max(assignments.values(), default=0))
    if len(new_reps) > BIGINT_MAX - high_watermark:
        raise ValueError("customer key registry exhausted the BIGINT range")
    assignments.update((rep, high_watermark + i) for i, rep in enumerate(new_reps, 1))
    return assignments
