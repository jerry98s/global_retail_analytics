"""The inventory coverage rule, without Kafka or Spark (ADR-012)."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from unittest.mock import Mock
from uuid import UUID

import pytest

from spark.identity_resolution.event_contract import parse_event
from spark.identity_resolution.kafka_frontier import (
    COMPLETE,
    INCOMPLETE,
    LOSS_ACCEPTED,
    PartitionFrontier,
    PartitionStat,
    _parse_published_frontier,
    assess_coverage,
    frontier_document,
    hour_key,
    kafka_client_properties,
    lost_offset_count,
    parse_acknowledged_loss,
    parse_frontier,
    proven_end_offsets,
    read_frontiers,
    target_hour_exclusive,
)
from streaming.flink_jobs._config import kafka_security_options

pytestmark = pytest.mark.unit

_TARGET = datetime(2026, 11, 21, 23, 0, 0)
_TOPIC = "inventory.events.v1"


def _frontier(partition: int, earliest: int, end: int) -> PartitionFrontier:
    return PartitionFrontier(partition, earliest, end)


def _stat(partition: int, present: int, captured: int | None) -> PartitionStat:
    return PartitionStat(partition, present, captured)


def _assess(**overrides):
    args = dict(
        expected_partitions=2,
        frontiers={0: _frontier(0, 0, 10), 1: _frontier(1, 0, 10)},
        stats={0: _stat(0, 10, 9), 1: _stat(1, 10, 9)},
        previous_end_offsets={},
        previous_closed_hour=None,
        target=_TARGET,
        run_id="R1",
        bronze_snapshot_id=7,
        topic=_TOPIC,
    )
    args.update(overrides)
    return assess_coverage(**args)


def test_target_hour_is_the_latest_hour_old_enough_to_close() -> None:
    # 2026-11-22 00:15 minus 60s watermark minus 3600s lateness is 23:14 the day before.
    started = datetime(2026, 11, 22, 0, 15, tzinfo=timezone.utc)
    closed = target_hour_exclusive(started, watermark_seconds=60, lateness_seconds=3600)
    assert closed == datetime(2026, 11, 21, 23, 0, 0)
    assert hour_key(closed) == 2026112123


def test_complete_partitions_close_at_the_target() -> None:
    rows, summary = _assess()
    assert len(rows) == 2
    assert all(row["coverage_status"] == COMPLETE for row in rows)
    assert all(row["missing_offset_count"] == 0 for row in rows)
    assert summary["closed_hour_exclusive"] == 2026112123
    assert summary["coverage_status"] == COMPLETE
    assert summary["incomplete_partitions"] == 0


def test_empty_kafka_range_is_complete() -> None:
    rows, summary = _assess(
        frontiers={0: _frontier(0, 5, 5), 1: _frontier(1, 5, 5)},
        stats={},
        previous_end_offsets={0: 5, 1: 5},
    )
    assert rows[0]["required_start_offset"] == 5
    assert rows[0]["required_end_offset"] == 5
    assert rows[0]["missing_offset_count"] == 0
    assert summary["coverage_status"] == COMPLETE
    assert summary["closed_hour_exclusive"] == hour_key(_TARGET)


def test_offsets_kafka_deleted_before_bronze_captured_them_hold_the_cutoff() -> None:
    # Published through 50; Kafka now starts at 100; Bronze has only 100..119.
    rows, summary = _assess(
        frontiers={0: _frontier(0, 100, 120), 1: _frontier(1, 0, 10)},
        stats={0: _stat(0, 20, 119), 1: _stat(1, 10, 9)},
        previous_end_offsets={0: 50},
        previous_closed_hour=2026112100,
    )
    assert rows[0]["required_start_offset"] == 50
    assert rows[0]["required_end_offset"] == 120
    assert rows[0]["missing_offset_count"] == 50
    assert rows[0]["coverage_status"] == INCOMPLETE
    assert summary["coverage_status"] == INCOMPLETE
    assert summary["closed_hour_exclusive"] == 2026112100
    assert lost_offset_count(_frontier(0, 100, 120), 50, 120, _stat(0, 20, 119)) == 50


def test_offsets_kafka_deleted_after_bronze_captured_them_are_complete() -> None:
    rows, summary = _assess(
        frontiers={0: _frontier(0, 100, 120), 1: _frontier(1, 0, 10)},
        stats={0: PartitionStat(0, 70, 119, present_before_retained=50), 1: _stat(1, 10, 9)},
        previous_end_offsets={0: 50},
    )
    assert rows[0]["required_start_offset"] == 50
    assert rows[0]["missing_offset_count"] == 0
    assert summary["coverage_status"] == COMPLETE


def test_acknowledged_loss_counts_only_expired_offsets_absent_from_bronze() -> None:
    rows, summary = _assess(
        frontiers={0: _frontier(0, 100, 120), 1: _frontier(1, 0, 10)},
        stats={0: PartitionStat(0, 65, 119, present_before_retained=45), 1: _stat(1, 10, 9)},
        previous_end_offsets={0: 50},
        acknowledged_loss=frozenset({0}),
    )
    assert rows[0]["required_start_offset"] == 50
    assert rows[0]["missing_offset_count"] == 5
    assert rows[0]["coverage_status"] == LOSS_ACCEPTED
    assert summary["coverage_status"] == LOSS_ACCEPTED
    document = frontier_document(summary, rows)
    assert document["acknowledged_retention_losses"] == [{
        "inventory_run_id": "R1",
        "bronze_snapshot_id": 7,
        "kafka_topic": _TOPIC,
        "kafka_partition": 0,
        "start_offset": 50,
        "end_offset_exclusive": 100,
        "missing_offset_count": 5,
    }]
    published = _parse_published_frontier(json.dumps(document))
    next_rows, next_summary = _assess(
        frontiers={0: _frontier(0, 120, 125), 1: _frontier(1, 0, 10)},
        stats={0: _stat(0, 5, 124)},
        previous_end_offsets=published.end_offsets,
        previous_closed_hour=published.closed_hour_exclusive,
        historical_loss_accepted=bool(published.acknowledged_retention_losses),
        run_id="R2",
    )
    next_document = frontier_document(next_summary, next_rows, published.acknowledged_retention_losses)
    assert next_document["acknowledged_retention_losses"] == document["acknowledged_retention_losses"]
    assert next_document["end_offsets"] == {"0": 125, "1": 10}
    assert all(row["coverage_status"] == COMPLETE for row in next_rows)
    assert next_summary["coverage_status"] == LOSS_ACCEPTED


def test_acknowledgment_does_not_skip_a_retained_gap() -> None:
    rows, summary = _assess(
        frontiers={0: _frontier(0, 100, 120), 1: _frontier(1, 0, 10)},
        stats={0: _stat(0, 19, 119), 1: _stat(1, 10, 9)},
        previous_end_offsets={0: 50},
        acknowledged_loss=frozenset({0}),
    )
    assert rows[0]["missing_offset_count"] == 51
    assert rows[0]["coverage_status"] == INCOMPLETE
    assert proven_end_offsets(rows)[0] == 50
    assert frontier_document(summary, rows)["acknowledged_retention_losses"] == []


def test_bootstrap_accounts_for_expired_offsets() -> None:
    rows, summary = _assess(
        frontiers={0: _frontier(0, 5, 5), 1: _frontier(1, 0, 0)},
        stats={},
    )
    assert rows[0]["required_start_offset"] == 0
    assert rows[0]["missing_offset_count"] == 5
    assert summary["closed_hour_exclusive"] is None


def test_acknowledging_a_partition_without_a_loss_changes_nothing() -> None:
    rows, _ = _assess(previous_end_offsets={0: 0}, acknowledged_loss=frozenset({0}))
    assert rows[0]["required_start_offset"] == 0
    assert rows[0]["coverage_status"] == COMPLETE


def test_partition_kafka_lost_keeps_the_published_start() -> None:
    rows, _ = _assess(frontiers={0: _frontier(0, 0, 10)}, previous_end_offsets={1: 40})
    assert rows[1]["required_start_offset"] == 40
    assert proven_end_offsets(rows) == {0: 10, 1: 40}


def test_an_incomplete_partition_is_proven_only_through_its_start() -> None:
    rows, _ = _assess(
        stats={0: _stat(0, 10, 9), 1: _stat(1, 4, 3)},
        previous_end_offsets={1: 0},
    )
    assert proven_end_offsets(rows) == {0: 10, 1: 0}


def test_frontier_document_round_trips() -> None:
    rows, summary = _assess(stats={0: _stat(0, 10, 9), 1: _stat(1, 4, 3)}, previous_closed_hour=2026112110)
    document = frontier_document(summary, rows)
    assert document == {
        "inventory_run_id": "R1",
        "closed_hour_exclusive": 2026112110,
        "end_offsets": {"0": 10, "1": 0},
        "acknowledged_retention_losses": [],
    }
    assert parse_frontier(json.dumps(document)) == ("R1", 2026112110, {0: 10, 1: 0})


def test_frontier_without_a_run_id_is_rejected() -> None:
    with pytest.raises(ValueError, match="inventory_run_id"):
        parse_frontier(json.dumps({"inventory_run_id": "", "closed_hour_exclusive": None, "end_offsets": {}}))


def test_preexisting_frontier_without_loss_history_is_readable() -> None:
    legacy = {"inventory_run_id": "legacy", "closed_hour_exclusive": 2026112100, "end_offsets": {"0": 100}}
    assert _parse_published_frontier(json.dumps(legacy)).acknowledged_retention_losses == []


def test_acknowledged_loss_parses_and_rejects_unknown_partitions() -> None:
    assert parse_acknowledged_loss("", 12) == frozenset()
    assert parse_acknowledged_loss(None, 12) == frozenset()
    assert parse_acknowledged_loss("3, 7", 12) == frozenset({3, 7})
    with pytest.raises(ValueError, match="outside 0..11"):
        parse_acknowledged_loss("12", 12)
    with pytest.raises(ValueError):
        parse_acknowledged_loss("x", 12)


def test_plaintext_kafka_adds_no_security_settings() -> None:
    assert kafka_client_properties("PLAINTEXT", "AWS_MSK_IAM") == {}


def test_msk_iam_settings_match_the_flink_jobs() -> None:
    props = kafka_client_properties("SASL_SSL", "AWS_MSK_IAM")
    assert props == {
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "AWS_MSK_IAM",
        "sasl.jaas.config": "software.amazon.msk.auth.iam.IAMLoginModule required;",
        "sasl.client.callback.handler.class": "software.amazon.msk.auth.iam.IAMClientCallbackHandler",
    }
    flink = kafka_security_options({"kafka_security_protocol": "SASL_SSL", "kafka_sasl_mechanism": "AWS_MSK_IAM"})
    for key, value in props.items():
        assert f"'properties.{key}' = '{value}'" in flink


def test_unknown_kafka_security_protocol_is_rejected() -> None:
    with pytest.raises(ValueError, match="SSL"):
        kafka_client_properties("SSL", "AWS_MSK_IAM")


def test_internal_gap_holds_the_cutoff_even_with_a_captured_tail() -> None:
    rows, summary = _assess(
        stats={0: _stat(0, 10, 9), 1: _stat(1, 8, 9)},
        previous_closed_hour=2026112100,
    )
    assert rows[1]["coverage_status"] == INCOMPLETE
    assert rows[1]["missing_offset_count"] == 2
    assert summary["closed_hour_exclusive"] == 2026112100
    assert summary["coverage_status"] == INCOMPLETE
    assert summary["incomplete_partitions"] == 1


def test_lagging_partition_never_moves_the_cutoff_below_the_previous_publish() -> None:
    _, summary = _assess(
        stats={0: _stat(0, 10, 9), 1: _stat(1, 8, 7)},
        previous_closed_hour=2026112122,
    )
    assert summary["closed_hour_exclusive"] == 2026112122
    assert summary["coverage_status"] == INCOMPLETE


def test_tail_gap_holds_the_previous_cutoff() -> None:
    rows, summary = _assess(
        stats={0: _stat(0, 10, 9), 1: _stat(1, 4, 3)},
        previous_closed_hour=2026112110,
    )
    assert rows[1]["missing_offset_count"] == 6
    assert summary["closed_hour_exclusive"] == 2026112110
    assert summary["coverage_status"] == INCOMPLETE


def test_partition_kafka_does_not_have_holds_the_previous_cutoff() -> None:
    rows, summary = _assess(
        frontiers={0: _frontier(0, 0, 10)},
        previous_closed_hour=2026112120,
    )
    missing = rows[1]
    assert missing["kafka_partition"] == 1
    assert missing["required_end_offset"] is None
    assert missing["coverage_status"] == INCOMPLETE
    assert summary["closed_hour_exclusive"] == 2026112120
    assert summary["incomplete_partitions"] == 1


def test_first_run_with_a_tail_gap_has_no_cutoff_yet() -> None:
    _, summary = _assess(stats={0: _stat(0, 10, 9), 1: _stat(1, 0, None)})
    assert summary["closed_hour_exclusive"] is None
    assert summary["coverage_status"] == INCOMPLETE


def test_regressed_kafka_end_does_not_create_a_complete_empty_interval() -> None:
    rows, summary = _assess(previous_end_offsets={0: 12}, previous_closed_hour=2026112100)
    assert rows[0]["required_start_offset"] == 12
    assert rows[0]["required_end_offset"] is None
    assert rows[0]["coverage_status"] == INCOMPLETE
    assert summary["closed_hour_exclusive"] == 2026112100
    assert proven_end_offsets(rows)[0] == 12


def test_older_target_cannot_regress_a_cutoff_when_all_offsets_are_captured() -> None:
    _, summary = _assess(previous_closed_hour=2026112200)
    assert summary["coverage_status"] == COMPLETE
    assert summary["closed_hour_exclusive"] == 2026112200


@pytest.mark.parametrize("actual", [[0], [0, 1, 2]])
def test_topic_partition_discovery_fails_closed_on_count_mismatch(actual: list[int]) -> None:
    spark = Mock()
    consumer = spark._jvm.org.apache.kafka.clients.consumer.KafkaConsumer.return_value
    consumer.partitionsFor.return_value = [Mock(partition=Mock(return_value=number)) for number in actual]
    with pytest.raises(RuntimeError, match="expected partitions 0..1"):
        read_frontiers(spark, "kafka:29092", _TOPIC, 2, {})
    consumer.assign.assert_not_called()
    consumer.close.assert_called_once()


def test_kafka_sample_uses_read_committed_end_offsets() -> None:
    spark = Mock()
    jvm = spark._jvm
    consumer = jvm.org.apache.kafka.clients.consumer.KafkaConsumer.return_value
    properties = jvm.java.util.Properties.return_value
    handle = jvm.org.apache.kafka.common.TopicPartition.return_value
    handle.partition.return_value = 0
    consumer.partitionsFor.return_value = [handle]
    consumer.beginningOffsets.return_value = {handle: 40}
    consumer.endOffsets.return_value = {handle: 108}
    assert read_frontiers(spark, "kafka:29092", _TOPIC, 1, {}) == {0: _frontier(0, 40, 108)}
    properties.put.assert_any_call("isolation.level", "read_committed")
    consumer.offsetsForTimes.assert_not_called()


def test_november_inventory_coverage_consumes_every_capture_across_r1_r2_r3() -> None:
    # Scope the example to one partition, with offsets 0..99 already published.
    fixture = [
        (100, 1, "2026-11-20T09:10:00Z", "2026-11-20T09:10:00Z", -5),
        (101, 2, "2026-11-20T09:25:00Z", "2026-11-20T09:25:00Z", 10),
        (102, 1, "2026-11-20T09:10:00Z", "2026-11-20T09:30:00Z", -5),
        (103, 3, "2026-11-20T10:05:00Z", "2026-11-20T10:05:00Z", -3),
        (104, 5, "2026-11-21T11:05:00Z", "2026-11-21T11:05:00Z", -2),
        (105, 4, "2026-11-20T09:45:00Z", "2026-11-21T12:10:00Z", 4),
        (106, 7, "2026-11-21T12:15:00Z", "2026-11-21T12:15:00Z", -8),
        (107, 6, "2026-11-22T08:10:00Z", "2026-11-22T08:10:00Z", 3),
    ]
    captured = []
    for offset, event, event_time, arrival_time, delta in fixture:
        payload = {
            "event_id": str(UUID(int=event, version=4)),
            "event_time": event_time,
            "event_type": "adjustment",
            "schema_version": "2.0.0",
            "product_id": "PROD-0001",
            "store_id": "STORE-001",
            "qty_delta": delta,
        }
        if offset != 106:
            payload["scanner_id"] = "SCANNER-01"
        decision = parse_event(json.dumps(payload).encode("utf-8"), "inventory")
        captured.append((offset, arrival_time, decision))
    assert captured[0][2] == captured[2][2]
    assert captured[5][2]["error_reason"] is None
    assert captured[6][2]["error_reason"] == "missing_scanner_id"
    assert all(row[2]["error_reason"] is None for row in captured if row[0] != 106)

    previous_ends = {0: 100}
    previous_cutoff = 2026112000
    for run_no, expected_end, expected_count in ((1, 104, 4), (2, 107, 7), (3, 108, 8)):
        started = datetime(2026, 11, 20 + run_no, 1, 15, tzinfo=timezone.utc)
        target = target_hour_exclusive(started, watermark_seconds=60, lateness_seconds=3600)
        pinned = [offset for offset, arrival, _ in captured if arrival <= started.strftime("%Y-%m-%dT%H:%M:%SZ")]
        assert len(pinned) == expected_count
        offsets = [offset for offset in pinned if previous_ends[0] <= offset < expected_end]
        rows, summary = _assess(
            expected_partitions=1,
            frontiers={0: _frontier(0, 0, expected_end)},
            stats={0: _stat(0, len(set(offsets)), max(offsets))},
            previous_end_offsets=previous_ends,
            previous_closed_hour=previous_cutoff,
            target=target,
            run_id=f"R{run_no}",
            bronze_snapshot_id=run_no,
        )
        assert rows[0]["coverage_status"] == COMPLETE
        assert rows[0]["missing_offset_count"] == 0
        assert summary["closed_hour_exclusive"] == 2026112000 + 100 * run_no
        previous_ends = proven_end_offsets(rows)
        previous_cutoff = summary["closed_hour_exclusive"]
        assert previous_ends == {0: expected_end}
