"""Serializable replay intent and the inputs to inventory coverage proof."""
from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import date, datetime, timezone

try:
    from .kafka_frontier import PartitionFrontier, PublishedFrontier
except ImportError:
    from kafka_frontier import PartitionFrontier, PublishedFrontier


@dataclass(frozen=True)
class CoverageInputs:
    frontiers: dict[int, PartitionFrontier]
    previous: PublishedFrontier | None
    run_started: datetime
    topic: str
    expected_partitions: int
    watermark_seconds: int
    lateness_seconds: int
    acknowledged_loss: frozenset[int]

    def document(self) -> dict:
        return {
            "frontiers": [asdict(item) for _, item in sorted(self.frontiers.items())],
            "previous": asdict(self.previous) if self.previous else None,
            "run_started": self.run_started.isoformat(),
            "topic": self.topic,
            "expected_partitions": self.expected_partitions,
            "watermark_seconds": self.watermark_seconds,
            "lateness_seconds": self.lateness_seconds,
            "acknowledged_loss": sorted(self.acknowledged_loss),
        }

    @classmethod
    def from_document(cls, document: dict) -> CoverageInputs:
        if not document:
            raise ValueError("Original attempt has no recorded inventory coverage inputs")
        previous = document["previous"]
        if previous is not None:
            previous = PublishedFrontier(
                previous["run_id"],
                previous["closed_hour_exclusive"],
                {int(key): value for key, value in previous["end_offsets"].items()},
                previous["acknowledged_retention_losses"],
            )
        partitions = [PartitionFrontier(**row) for row in document["frontiers"]]
        start = datetime.fromisoformat(document["run_started"])
        if start.utcoffset() != timezone.utc.utcoffset(start):
            raise ValueError("Recorded inventory coverage start must be UTC")
        if len({item.partition for item in partitions}) != len(partitions):
            raise ValueError("Duplicate recorded Kafka partition")
        return cls(
            {item.partition: item for item in partitions},
            previous, start, document["topic"], document["expected_partitions"],
            document["watermark_seconds"], document["lateness_seconds"],
            frozenset(document["acknowledged_loss"]),
        )


def validate_intent(intent: str, original: str, business_from: str, business_to: str) -> None:
    if (intent == "replay") != bool(original):
        raise ValueError("--replay-of-execution-id is required and valid only for replay")
    if intent == "restate":
        if not business_from or not business_to or date.fromisoformat(business_from) > date.fromisoformat(business_to):
            raise ValueError("Restatement requires an ordered business-date range")
    elif business_from or business_to:
        raise ValueError("Business-date range is valid only for restatement")


def isolated_paths(silver_warehouse: str, execution_id: str) -> tuple[str, str, str]:
    # Caller validates the ID before it can become a filesystem component.
    prefix = f"{silver_warehouse.rstrip('/')}/historical_runs/run={execution_id}"
    return f"{prefix}/iceberg", f"{prefix}/exports", f"{prefix}/checkpoints"
