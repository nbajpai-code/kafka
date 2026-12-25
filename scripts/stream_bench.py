#!/usr/bin/env python3
"""
Zero-Dependency Offline Kafka Partitioning, Idempotent Producer & DLQ Simulator (v1.0.0).

Simulates deterministic Kafka streaming mechanics without a live broker:
- Key-based hash partitioning + partition skew ratio analysis
- Producer idempotency deduplication by message_id
- Consumer-group offset lag tracking & poison-pill Dead-Letter Queue (DLQ) isolation
"""

from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass
import hashlib
import json
import sys
from typing import Any, Dict, List, Optional, Sequence, Set


@dataclass(frozen=True)
class StreamEvent:
    message_id: str
    key: str
    payload: Dict[str, Any]
    poison_pill: bool = False


class OfflineKafkaSimulator:
    """In-memory deterministic Kafka topic, partitioner, idempotent producer, and DLQ simulator."""

    def __init__(self, topic: str, *, num_partitions: int = 4) -> None:
        if num_partitions < 1:
            raise ValueError("num_partitions must be >= 1")
        self.topic = topic
        self.num_partitions = num_partitions
        self.partitions: Dict[int, List[StreamEvent]] = {i: [] for i in range(num_partitions)}
        self.offsets: Dict[int, int] = {i: 0 for i in range(num_partitions)}
        self.dlq: List[Dict[str, Any]] = []
        self._seen_ids: Set[str] = set()
        self.deduplicated_count = 0

    def partition_for_key(self, key: str) -> int:
        digest = hashlib.sha256(key.encode("utf-8")).digest()
        return int.from_bytes(digest[:4], "big") % self.num_partitions

    def produce(self, event: StreamEvent, *, idempotent: bool = True) -> Optional[int]:
        if idempotent and event.message_id in self._seen_ids:
            self.deduplicated_count += 1
            return None
        self._seen_ids.add(event.message_id)
        part = self.partition_for_key(event.key)
        self.partitions[part].append(event)
        return part

    def consume_all(self) -> Dict[str, Any]:
        processed = 0
        dlq_added = 0
        for pid, records in self.partitions.items():
            start = self.offsets[pid]
            for ev in records[start:]:
                if ev.poison_pill:
                    self.dlq.append(
                        {
                            "topic": f"{self.topic}.dlq",
                            "source_partition": pid,
                            "message_id": ev.message_id,
                            "key": ev.key,
                            "reason": "poison_pill_deserialization_or_schema_error",
                        }
                    )
                    dlq_added += 1
                else:
                    processed += 1
                self.offsets[pid] += 1

        counts = [len(self.partitions[i]) for i in range(self.num_partitions)]
        avg = sum(counts) / self.num_partitions
        max_skew = round((max(counts) / avg), 3) if avg > 0 else 1.0
        total_lag = sum(len(self.partitions[i]) - self.offsets[i] for i in range(self.num_partitions))

        return {
            "topic": self.topic,
            "num_partitions": self.num_partitions,
            "processed_count": processed,
            "deduplicated_count": self.deduplicated_count,
            "dlq_count": dlq_added,
            "total_consumer_lag": total_lag,
            "partition_counts": {str(i): counts[i] for i in range(self.num_partitions)},
            "partition_skew_ratio": max_skew,
            "dlq_records": list(self.dlq),
        }


def run_demo_simulation() -> Dict[str, Any]:
    sim = OfflineKafkaSimulator("orders.v1", num_partitions=4)
    events = [
        StreamEvent(f"msg-{i:03d}", key=f"cust-{i % 12}", payload={"order_id": i, "amount": 25.0 + i})
        for i in range(40)
    ]
    # Add 2 duplicate retries (must be deduplicated) and 2 poison pills (must route to DLQ)
    events.append(StreamEvent("msg-001", key="cust-1", payload={"order_id": 1, "amount": 26.0}))
    events.append(StreamEvent("msg-002", key="cust-2", payload={"order_id": 2, "amount": 27.0}))
    events.append(StreamEvent("msg-bad-1", key="cust-3", payload={"corrupt": True}, poison_pill=True))
    events.append(StreamEvent("msg-bad-2", key="cust-7", payload={"corrupt": True}, poison_pill=True))

    for ev in events:
        sim.produce(ev, idempotent=True)
    return sim.consume_all()


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Offline Kafka Partitioning & DLQ Simulator")
    parser.parse_args(argv)
    report = run_demo_simulation()
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
