"""Unit tests for the Spark identity-resolution reference logic (ADR-003, ADR-010).

``graph_logic.py`` is the single source of truth for the identity graph
rules; the PySpark job shares it and the dbt seed fixtures are
generated from it. These tests run the scenarios encoded in
``seeds/bronze/clickstream_events.csv`` (verified link, two accounts on one
card, shared tablet, unverified claim, remembered sign-in, ambiguous
instance, legacy v1.2, anonymous device) so the rules stay pinned without a
Spark runtime.
"""

from __future__ import annotations

import csv
import json
from pathlib import Path

import pytest

from spark.identity_resolution import graph_logic as gl
from spark.identity_resolution.customer_keys import BIGINT_MAX, FIRST_ALLOCATED_KEY, legacy_customer_key, plan_registry

_REPO = Path(__file__).resolve().parents[2]
_SEEDS = _REPO / "transformation" / "dbt_project" / "seeds"
_DBT = _REPO / "transformation" / "dbt_project"
_COLLISION = ("customer:collision-17008", "customer:collision-18422")

pytestmark = pytest.mark.unit


def test_linked_anchors_span_a_long_chain_and_ignore_edge_order():
    chain = [(f"customer:C{i}", f"loyalty:L{i:05d}") for i in range(10_000)]
    chain.extend((f"customer:C{i + 1}", f"loyalty:L{i:05d}") for i in range(9_999))
    anchors = gl.linked_component_representatives(iter(chain), max_nodes=20_000)
    assert len(anchors) == 20_000
    assert set(anchors.values()) == {"loyalty:L00000"}
    assert gl.linked_component_representatives(reversed(chain)) == anchors


def test_linked_anchor_driver_limits_fail_closed():
    pair = [("customer:C1", "loyalty:L1")]
    with pytest.raises(ValueError, match="driver capacity"):
        gl.linked_component_representatives(iter(pair), max_nodes=1)
    with pytest.raises(ValueError, match="driver capacity"):
        gl.linked_component_representatives(iter(pair), max_identifier_bytes=1)
    assert gl.linked_component_representatives(iter(())) == {}


def _load_fixture() -> tuple[list[dict], list[dict]]:
    with (_SEEDS / "bronze" / "clickstream_events.csv").open(newline="", encoding="utf-8") as fh:
        clickstream = list(csv.DictReader(fh))
    with (_SEEDS / "bronze" / "pos_transactions.csv").open(newline="", encoding="utf-8") as fh:
        pos = list(csv.DictReader(fh))
    return clickstream, pos


@pytest.fixture(scope="module")
def fixture_rows() -> tuple[list[dict], list[dict]]:
    return _load_fixture()


@pytest.fixture(scope="module")
def resolved(fixture_rows) -> tuple[list[gl.Edge], list[gl.ResolutionRow], list[gl.LoyaltyClaim]]:
    clickstream, pos = fixture_rows
    return gl.resolve_identity_graph(clickstream, pos)


@pytest.fixture(scope="module")
def associations(fixture_rows) -> list[gl.DeviceSessionAssociation]:
    return gl.device_session_associations(fixture_rows[0])


def _key(rows: list[gl.ResolutionRow], type_: str, value: str) -> int:
    return _row(rows, type_, value).customer_key


def _row(rows: list[gl.ResolutionRow], type_: str, value: str) -> gl.ResolutionRow:
    matches = [r for r in rows if r.identifier_type == type_ and r.identifier_value == value]
    assert len(matches) == 1, f"expected 1 row for {type_}:{value}, got {len(matches)}"
    return matches[0]


def _login(event_id, customer, loyalty=None, verified=None, instance="si-1", client="c-1",
           time="2026-08-30 00:00:00"):
    properties = {} if loyalty is None else {"loyalty_id": loyalty, "loyalty_link_verified": verified}
    return {
        "event_id": event_id, "event_type": "login", "event_time": time,
        "session_instance_id": instance, "client_id": client, "customer_id": customer,
        "properties": json.dumps(properties),
    }


class TestCustomerKeyRegistry:
    def test_bootstrap_preserves_unambiguous_keys_and_resolves_a_real_collision(self) -> None:
        winner, loser = _COLLISION
        loyalty = "loyalty:L1001"
        assert legacy_customer_key(winner) == legacy_customer_key(loser) == 916_695
        expected = {
            winner: 916_695,
            loser: FIRST_ALLOCATED_KEY,
            # md5('loyalty:L1001')[:8] = '47e4e738'.
            loyalty: int("47e4e738", 16) % 100_000_000 + 1,
        }
        assert plan_registry([loser, winner, loyalty, loser]) == expected
        assert plan_registry(reversed(list(expected))) == expected

    def test_post_bootstrap_never_recycles_keys_even_when_their_reps_go_dormant(self) -> None:
        winner, loser = _COLLISION
        previous = {loser: 916_695, "customer:dormant": FIRST_ALLOCATED_KEY + 9}
        active = [winner, "loyalty:new:id", "customer:\N{SNOWMAN}"]
        planned = plan_registry(active, previous)
        assert planned == plan_registry(reversed(active), list(reversed(list(previous.items()))))
        assert planned == plan_registry(active, planned)
        assert {rep: planned[rep] for rep in previous} == previous
        assert {planned[rep] for rep in active} == set(range(FIRST_ALLOCATED_KEY + 10, FIRST_ALLOCATED_KEY + 13))
        assert plan_registry([loser], planned)[loser] == 916_695

    def test_initialized_empty_registry_does_not_reopen_legacy_range(self) -> None:
        winner, _ = _COLLISION
        assert plan_registry([winner], {}) == {winner: FIRST_ALLOCATED_KEY}

    @pytest.mark.parametrize(
        "registry",
        [
            [("customer:A", 1), ("customer:B", 1)],
            [("customer:A", 1), ("customer:A", 2)],
            [("customer:A", 1), ("customer:A", 1)],
            [("customer:A", 0)],
            [("customer:A", True)],
            [("customer:A", BIGINT_MAX + 1)],
            [("", 1)],
        ],
    )
    def test_malformed_registry_fails_even_if_no_rep_is_active(self, registry) -> None:
        with pytest.raises(ValueError, match="registry|representative"):
            plan_registry([], registry)

    def test_bigint_capacity_checks_only_new_reps(self) -> None:
        existing = {"customer:dormant": BIGINT_MAX}
        assert plan_registry([], existing) == existing
        with pytest.raises(ValueError, match="exhausted"):
            plan_registry(["customer:new"], existing)


class TestEdges:
    def test_only_verified_links_become_edges(self, resolved) -> None:
        edges, _, _ = resolved
        assert {(e.src, e.dst) for e in edges} == {
            ("loyalty:L1001", "customer:C1001"),
            ("loyalty:L2002", "customer:C2002"),
            ("loyalty:L2002", "customer:C2003"),
            ("loyalty:L3001", "customer:C3001"),
        }
        assert {e.edge_type for e in edges} == {gl.EDGE_VERIFIED_LOYALTY_LINK}

    def test_no_device_nodes(self, resolved) -> None:
        edges, rows, _ = resolved
        assert all(not e.src.startswith("client:") and not e.dst.startswith("client:") for e in edges)
        assert {r.identifier_type for r in rows} == {"loyalty_id", "customer_id"}

    def test_evidence_is_the_earliest_verifying_login(self) -> None:
        claims = gl.loyalty_claims([
            _login("e2", "C1", "L1", True, time="2026-08-30 02:00:00"),
            _login("e1", "C1", "L1", True, time="2026-08-30 01:00:00"),
        ])
        (edge,) = gl.build_edges(claims)
        assert (edge.evidence_event_id, edge.first_verified_at, edge.last_verified_at) == (
            "e1", "2026-08-30 01:00:00", "2026-08-30 02:00:00",
        )

    def test_unverified_and_pre_v13_claims_create_no_edges(self) -> None:
        claims = gl.loyalty_claims([
            _login("e1", "C1", "L1", False),
            _login("e2", "C2", "L1", "true"),  # a string is not verification
            _login("e3", "C3", "L1", True, instance=""),
        ])
        assert [(c.event_id, c.is_verified) for c in claims] == [("e1", False), ("e2", False)]
        assert gl.build_edges(claims) == []

    def test_claims_audit_includes_the_unverified_claim(self, resolved) -> None:
        _, _, claims = resolved
        unverified = [c for c in claims if not c.is_verified]
        assert [(c.customer_id, c.loyalty_id) for c in unverified] == [("C4001", "L1001")]

    def test_blank_and_whitespace_identifiers_are_not_nodes(self) -> None:
        clickstream = [
            _login("e1", " ", client=" client-1 "),
            _login("e2", " customer-2 ", " L2 ", True, client=" client-2 "),
            _login("e3", "customer-3", client=""),
        ]
        edges, rows, _ = gl.resolve_identity_graph(clickstream, [{"loyalty_id": " "}])
        nodes = {f"{row.identifier_type}:{row.identifier_value}" for row in rows}
        assert nodes == {"customer_id:customer-2", "customer_id:customer-3", "loyalty_id:L2"}
        assert [(e.src, e.dst) for e in edges] == [("loyalty:L2", "customer:customer-2")]


class TestResolution:
    def test_disconnected_reps_with_colliding_legacy_hashes_remain_distinct(self) -> None:
        winner, loser = _COLLISION
        clickstream = [_login("e1", winner.split(":")[1]), _login("e2", loser.split(":")[1])]
        no_edges, rows, _ = gl.resolve_identity_graph(clickstream, [])
        assert not no_edges
        assert {row.component_rep_node: row.customer_key for row in rows} == {
            winner: 916_695, loser: FIRST_ALLOCATED_KEY,
        }

    def test_verified_component_merge_and_split_preserve_dormant_assignment(self) -> None:
        customer = "customer:account"
        loyalty = "loyalty:card"
        registry = plan_registry([customer, loyalty])
        pos = [{"loyalty_id": "card"}]
        _, merged, _ = gl.resolve_identity_graph([_login("e1", "account", "card", True)], pos, registry=registry)
        _, split, _ = gl.resolve_identity_graph([_login("e2", "account", "card", False)], pos, registry=registry)
        assert {row.customer_key for row in merged} == {registry[loyalty]}
        assert {row.component_rep_node: row.customer_key for row in split} == registry

    def test_verified_link_shares_the_anchor_key(self, resolved) -> None:
        _, rows, _ = resolved
        assert _key(rows, "customer_id", "C1001") == _key(rows, "loyalty_id", "L1001")
        assert _row(rows, "loyalty_id", "L1001").resolution_method == "component_anchor"
        assert _row(rows, "customer_id", "C1001").resolution_method == "loyalty_match"

    def test_two_accounts_on_one_card_merge(self, resolved) -> None:
        _, rows, _ = resolved
        keys = {_key(rows, "customer_id", c) for c in ("C2002", "C2003")}
        assert keys == {_key(rows, "loyalty_id", "L2002")}

    def test_shared_tablet_keeps_accounts_separate(self, resolved) -> None:
        _, rows, _ = resolved
        assert _key(rows, "customer_id", "C3001") == _key(rows, "loyalty_id", "L3001")
        assert _key(rows, "customer_id", "C3002") != _key(rows, "customer_id", "C3001")
        assert _row(rows, "customer_id", "C3002").resolution_method == "customer_id_standalone"

    def test_unverified_claim_stays_standalone(self, resolved) -> None:
        _, rows, _ = resolved
        c4001 = _row(rows, "customer_id", "C4001")
        assert c4001.customer_key != _key(rows, "loyalty_id", "L1001")
        assert (c4001.resolution_method, c4001.confidence_score) == ("customer_id_standalone", 0.9)

    def test_legacy_value_equality_does_not_merge(self, resolved) -> None:
        _, rows, _ = resolved
        assert _key(rows, "customer_id", "L1001") != _key(rows, "loyalty_id", "L1001")

    def test_rows_match_the_generated_fixture(self, resolved) -> None:
        _, rows, _ = resolved
        with (_SEEDS / "silver" / "identity_resolution.csv").open(newline="", encoding="utf-8") as fh:
            fixture = {(r["identifier_type"], r["identifier_value"]): int(r["customer_key"])
                       for r in csv.DictReader(fh)}
        assert fixture == {(r.identifier_type, r.identifier_value): r.customer_key for r in rows}


class TestDeviceSessionAssociations:
    def _assoc(self, associations, client, instance, customer):
        matches = [a for a in associations
                   if (a.client_id, a.session_instance_id, a.customer_id) == (client, instance, customer)]
        assert len(matches) == 1
        return matches[0]

    def test_shared_tablet_has_one_interval_per_account(self, associations) -> None:
        tablet = sorted((a.session_instance_id, a.customer_id, a.end_reason)
                        for a in associations if a.client_id == "c-tab")
        assert [(i, c) for i, c, _ in tablet] == [("si-t1", "C3001"), ("si-t2", "C3002")]
        assert tablet[0][2] == gl.END_LOGOUT
        assert all(not a.is_ambiguous for a in associations if a.client_id == "c-tab")

    def test_remembered_sign_in_is_signed_in_session_evidence(self, associations) -> None:
        login = self._assoc(associations, "c-eee", "si-e1", "C5001")
        remembered = self._assoc(associations, "c-eee", "si-e2", "C5001")
        assert login.evidence == gl.EVIDENCE_VERIFIED_LOGIN
        assert remembered.evidence == gl.EVIDENCE_SIGNED_IN_SESSION

    def test_two_accounts_in_one_instance_are_ambiguous(self, associations) -> None:
        rows = [a for a in associations if a.client_id == "c-fff"]
        assert {a.customer_id for a in rows} == {"C6001", "C6002"}
        assert all(a.is_ambiguous for a in rows)

    def test_anonymous_and_legacy_devices_have_no_association(self, associations) -> None:
        assert not {"c-solo", "c-legacy"} & {a.client_id for a in associations}

    def test_rows_match_the_generated_fixture(self, associations) -> None:
        with (_SEEDS / "silver" / "device_session_associations.csv").open(newline="", encoding="utf-8") as fh:
            fixture = {(r["client_id"], r["session_instance_id"], r["customer_id"]) for r in csv.DictReader(fh)}
        assert fixture == {(a.client_id, a.session_instance_id, a.customer_id) for a in associations}


class TestDbtHandoffContract:
    """The dbt side of the ADR-010 handoff: sources declared, thin view, no
    leftover SQL graph or public-device models, fixtures wired into seeds."""

    def test_silver_sources_declared(self) -> None:
        src = (_DBT / "models/staging/_sources.yml").read_text(encoding="utf-8")
        assert "identity_resolution" in src
        assert "device_session_associations" in src

    def test_resolution_is_thin_view_over_source(self) -> None:
        src = (_DBT / "models/intermediate/int_identity_resolution.sql").read_text(encoding="utf-8")
        assert "source('silver', 'identity_resolution')" in src
        assert "materialized='view'" in src
        assert "generate_surrogate_key" in src

    def test_retired_models_are_gone(self) -> None:
        for name in ("int_identity_edges", "int_identity_components", "int_identity_public_devices"):
            assert not (_DBT / f"models/intermediate/{name}.sql").exists()

    def test_identity_changes_compares_with_the_published_graph(self) -> None:
        src = (_DBT / "models/intermediate/int_identity_changes.sql").read_text(encoding="utf-8")
        assert "source('gold_marketing', 'identity_graph')" in src
        assert "ref('int_identity_resolution')" in src

    def test_seed_fixtures_configured(self) -> None:
        project = (_DBT / "dbt_project.yml").read_text(encoding="utf-8")
        for name in ("identity_resolution", "device_session_associations"):
            assert name in project
            assert (_SEEDS / "silver" / f"{name}.csv").exists()

    def test_job_publishes_every_export_the_duckdb_bridge_reads(self) -> None:
        import importlib.util

        spec = importlib.util.spec_from_file_location(
            "load_iceberg_to_duckdb", _REPO / "scripts/local/load_iceberg_to_duckdb.py"
        )
        bridge = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(bridge)

        job = (_REPO / "spark/identity_resolution/identity_resolution_job.py").read_text(encoding="utf-8")
        events = (_REPO / "spark/identity_resolution/canonical_events.py").read_text(encoding="utf-8")
        for relationship, frame, name in (
            ("OUTPUT_TABLE", "resolution", "identity_resolution"),
            ("EDGES_TABLE", "edges", "identity_edges"),
            ("CLAIMS_TABLE", "claims", "loyalty_link_claims"),
            ("ASSOCIATIONS_TABLE", "associations", "device_session_associations"),
            ("LINK_EVENTS_TABLE", "evidence", "identity_link_events"),
        ):
            assert f'({relationship}, {frame})' in job
            assert f'{relationship} = f"{{SILVER_CATALOG}}.silver.{name}"' in job
        assert 'publish(frame, root, name, run_id, activate=False)' in job
        assert 'publish_release(spark, root, "clickstream", run_id, clickstream_outputs' in job
        assert "export_inventory_hourly" not in job
        assert "publish(frame, root, f'{stream}_{suffix}', run_id, activate=activate)" in events
        assert "publish(gaps, root, 'inventory_offset_gaps', run_id)" in events
        frontier = (_REPO / "spark/identity_resolution/kafka_frontier.py").read_text(encoding="utf-8")
        assert 'publish(coverage, root, "inventory_partition_coverage", run_id)' in frontier
        assert 'publish(cutoff, root, "inventory_cutoff", run_id)' in frontier
        assert set(bridge._EXPORTS) == {
            "clickstream_events", "inventory_events",
            "inventory_offset_gaps", "inventory_partition_coverage", "inventory_cutoff",
            "identity_resolution", "identity_edges",
            "loyalty_link_claims", "device_session_associations",
        }
