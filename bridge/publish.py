"""Replay journal-derived events into Kafka with stable IDs, at-least-once delivery.

This is a development bridge, not transactional Kafka/engine integration.
Run from repository root after cmake --build build:
  python -m bridge.publish --journal /tmp/tradeloop-demo.journal
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
from typing import Callable, Iterable, Mapping

TOPIC = "tradeloop.events.v1"


def export_events(binary: str, journal: str) -> list[dict]:
    # No shell; non-zero exit on journal corruption; no partial output published.
    result = subprocess.run([binary, journal], check=True, capture_output=True, text=True)
    events = [json.loads(line) for line in result.stdout.splitlines() if line.strip()]
    validate(events)
    return events


def validate(events: Iterable[Mapping]) -> None:
    """Fail closed for invalid or duplicate event IDs and nonmonotonic commands."""
    seen: set[str] = set()
    previous = 0
    for e in events:
        if e.get("schema_version") != 1 or not isinstance(e.get("event_id"), str):
            raise ValueError("invalid event schema or ID")
        event_id = e["event_id"]
        if event_id in seen:
            raise ValueError("duplicate event ID within export")
        seen.add(event_id)
        seq = e.get("command_seq")
        if not isinstance(seq, int) or isinstance(seq, bool) or seq < 1 or seq < previous:
            raise ValueError("command sequence out of order")
        if seq > previous + 1:
            raise ValueError("missing command sequence")
        if e.get("type") not in ("OrderProcessed", "OrderCanceled", "Fill"):
            raise ValueError("unsupported event type")
        if seq != previous and e["type"] == "Fill":
            raise ValueError("fill without preceding command")
        expected = (f"command:{seq}" if e["type"] != "Fill" else None)
        if expected and event_id != expected:
            raise ValueError("incorrect command event ID")
        previous = seq


def publish(events: Iterable[Mapping], producer, topic: str = TOPIC) -> int:
    """Publish all events with delivery callbacks. Caller should handle retries.

    Re-publishing entire journal after crash is intentional: downstream idempotency
    must prevent duplicate settlement. This function has no durable offset cursor.
    """
    errors: list[str] = []
    count = 0

    def callback(err, msg):
        if err is not None:
            errors.append(str(err))

    for event in events:
        body = json.dumps(event, sort_keys=True, separators=(",", ":")).encode()
        # Single key ensures ALL synthetic events share one Kafka partition,
        # maintaining export order for this single-instrument prototype.
        producer.produce(topic, key=b"SIM-USD", value=body, on_delivery=callback)
        producer.poll(0)
        count += 1
    remaining = producer.flush(30)
    if remaining or errors:
        raise RuntimeError(f"Kafka delivery incomplete: pending={remaining}, errors={errors[:3]}")
    return count


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--journal", required=True)
    parser.add_argument("--exporter", default="./build/journal_events")
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
    parser.add_argument("--topic", default=TOPIC)
    parser.add_argument("--dry-run", action="store_true", help="print deterministic JSON without Kafka")
    args = parser.parse_args()
    events = export_events(args.exporter, args.journal)
    if args.dry_run:
        for e in events:
            print(json.dumps(e, sort_keys=True, separators=(",", ":")))
        return
    try:
        from confluent_kafka import Producer
    except ImportError as exc:
        raise SystemExit("Install Kafka dependency: pip install -r bridge/requirements.txt") from exc
    producer = Producer({"bootstrap.servers": args.bootstrap,
                         "enable.idempotence": True,
                         "acks": "all",
                         "max.in.flight.requests.per.connection": 5})
    print(f"Published {publish(events, producer, args.topic)} events to {args.topic} (at-least-once replay)")


if __name__ == "__main__":
    main()
