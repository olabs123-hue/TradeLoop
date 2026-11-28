"""Reconstruct committed fictional PostgreSQL state through a NEW Kafka topic.

This integration drill exports a known complete committed event snapshot, publishes
it into a uniquely named disposable Redpanda topic, then consumes from offset zero
using a fresh consumer. It does NOT demonstrate recovery of unavailable Kafka data,
a new Kafka cluster, database restore, or a production recovery-time guarantee.
"""
from __future__ import annotations

import json
import os
import time
import uuid
from pathlib import Path

from exchangeapp.event_replay import rebuild
from exchangeapp.pg_core import PostgresExchange


def validate_rebuilt(snapshot, received):
    """Reject missing, duplicate, mutated or reordered event sets before hashing."""
    expected = snapshot["events"]
    expected_ids = [e["stable_id"] for e in expected]
    actual_ids = [e["stable_id"] for e in received]
    if not expected_ids or len(set(expected_ids)) != len(expected_ids):
        raise AssertionError("source committed-event IDs missing or duplicated")
    if len(actual_ids) != len(expected_ids) or set(actual_ids) != set(expected_ids):
        raise AssertionError("fresh-topic event set is missing or duplicated")
    by_id = {e["stable_id"]: e for e in expected}
    if any(e != by_id[e["stable_id"]] for e in received):
        raise AssertionError("fresh-topic event payload mismatch")
    result = rebuild(received)
    canonical = {key: snapshot[key] for key in ("accounts", "orders", "fills", "ledger")}
    if result["canonical"] != canonical or result["state_hash"] != snapshot["state_hash"]:
        raise AssertionError("fresh-topic replay diverged from authoritative state")
    return result


def run():
    if os.environ.get("TRADELOOP_DISPOSABLE_INTEGRATION") != "1":
        raise RuntimeError("requires disposable integration opt-in")
    dsn = os.environ.get("TRADELOOP_PG_DSN")
    if not dsn:
        raise RuntimeError("TRADELOOP_PG_DSN required")
    from confluent_kafka import Consumer, Producer, TopicPartition
    from confluent_kafka.admin import AdminClient, NewTopic

    binary = str(Path(__file__).resolve().parents[1] / "build" / "bounded_matching_session")
    snapshot = PostgresExchange(dsn, binary).state()
    events = snapshot["events"]
    if not events or not snapshot["fills"]:
        raise AssertionError("committed PostgreSQL fills and events required")
    topic = "tradeloop-replay-lab-" + uuid.uuid4().hex[:16]
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "127.0.0.1:9092")
    admin = AdminClient({"bootstrap.servers": bootstrap})
    admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)],
                        operation_timeout=20)[topic].result(timeout=25)
    producer = Producer({"bootstrap.servers": bootstrap,
                         "enable.idempotence": True, "acks": "all"})
    acknowledgements = []
    def delivered(err, msg):
        acknowledgements.append((str(err) if err else None, msg.key()))

    for event in events:
        producer.produce(topic, key=event["stable_id"],
                         value=json.dumps(event, sort_keys=True).encode("utf-8"),
                         on_delivery=delivered)
        producer.poll(0)
    outstanding = producer.flush(40)
    if outstanding or len(acknowledgements) != len(events) or any(err for err, _ in acknowledgements):
        raise AssertionError("not all fresh-topic events were broker-acknowledged")

    consumer = Consumer({"bootstrap.servers": bootstrap,
                         "group.id": "tradeloop-fresh-replay-" + uuid.uuid4().hex,
                         "enable.auto.commit": False,
                         "auto.offset.reset": "earliest"})
    received = []
    try:
        # Direct assignment starts at the beginning of this freshly created
        # single-partition topic. No prior consumer-group offsets can leak in.
        consumer.assign([TopicPartition(topic, 0, 0)])
        deadline = time.monotonic() + 50
        while len(received) < len(events) and time.monotonic() < deadline:
            msg = consumer.poll(1)
            if msg is None:
                continue
            if msg.error():
                raise AssertionError("Kafka replay consumer error: " + str(msg.error()))
            if msg.topic() != topic or msg.partition() != 0:
                raise AssertionError("unexpected Kafka topic/partition")
            event = json.loads(msg.value())
            if msg.key().decode("utf-8") != event["stable_id"]:
                raise AssertionError("Kafka key / stable ID mismatch")
            received.append(event)
        result = validate_rebuilt(snapshot, received)
        # No extra records are expected on this unique fresh topic.
        extra = consumer.poll(0.5)
        if extra is not None:
            raise AssertionError("unexpected extra record or consumer error")
    finally:
        consumer.close()

    report = {
        "scope": "fresh single-partition disposable Kafka topic populated from committed PG event snapshot",
        "topic": topic,
        "broker_acknowledged": len(acknowledgements),
        "fresh_consumer_received": len(received),
        "fills_reconstructed": result["fills"],
        "state_hash_equal": True,
        "full_account_order_fill_ledger_equal": True,
        "production_disaster_recovery_proven": False,
        "kafka_original_log_recovered": False,
    }
    Path("benchmark-results").mkdir(exist_ok=True)
    Path("benchmark-results/pg-fresh-topic-replay.json").write_text(
        json.dumps(report, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, sort_keys=True, indent=2))


if __name__ == "__main__":
    run()
