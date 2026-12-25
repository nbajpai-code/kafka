from __future__ import annotations

from scripts.stream_bench import OfflineKafkaSimulator, StreamEvent, run_demo_simulation


def test_offline_kafka_simulator_idempotency_partitioning_and_dlq():
    report = run_demo_simulation()
    assert report["processed_count"] == 40
    assert report["deduplicated_count"] == 2
    assert report["dlq_count"] == 2
    assert report["total_consumer_lag"] == 0
    assert report["partition_skew_ratio"] <= 2.0

    # Same key always hashes to the exact same partition
    sim = OfflineKafkaSimulator("payments", num_partitions=6)
    p1 = sim.partition_for_key("acct-42")
    p2 = sim.partition_for_key("acct-42")
    assert p1 == p2
    assert sim.produce(StreamEvent("id-1", "acct-42", {"v": 1})) == p1
    assert sim.produce(StreamEvent("id-1", "acct-42", {"v": 1})) is None
