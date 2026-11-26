"""Kafka demo consumer: SQLite-backed idempotent event inbox, not a settlement ledger."""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
from bridge.publish import TOPIC


def create_inbox(connection: sqlite3.Connection) -> None:
    connection.execute("""CREATE TABLE IF NOT EXISTS received_events (
        event_id TEXT PRIMARY KEY,
        command_seq INTEGER NOT NULL CHECK(command_seq > 0),
        event_type TEXT NOT NULL,
        payload TEXT NOT NULL
    )""")
    connection.commit()


def ingest(connection: sqlite3.Connection, event: dict) -> bool:
    """Exactly-once *database insert effect* per stable event_id, despite redelivery."""
    event_id = event.get("event_id")
    seq = event.get("command_seq")
    kind = event.get("type")
    if not isinstance(event_id, str) or not event_id or not isinstance(seq, int) or isinstance(seq, bool) or seq < 1:
        raise ValueError("invalid event identity or sequence")
    if event.get("schema_version") != 1 or kind not in {"OrderProcessed", "OrderCanceled", "Fill"}:
        raise ValueError("invalid event schema")
    payload = json.dumps(event, sort_keys=True, separators=(",", ":"))
    with connection:  # transaction commits before caller acknowledges Kafka offset
        prior = connection.execute("SELECT payload FROM received_events WHERE event_id=?", (event_id,)).fetchone()
        if prior is not None:
            if prior[0] != payload:
                raise ValueError("replayed event ID has different payload")
            return False
        connection.execute("INSERT INTO received_events VALUES (?, ?, ?, ?)",
                           (event_id, seq, kind, payload))
    return True


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--db", default="tradeloop-events.sqlite3")
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
    parser.add_argument("--topic", default=TOPIC)
    args = parser.parse_args()
    try:
        from confluent_kafka import Consumer
    except ImportError as exc:
        raise SystemExit("Install bridge/requirements.txt") from exc

    # Group uses one partition's ordered sequence for this initial single-symbol demo.
    consumer = Consumer({"bootstrap.servers": args.bootstrap, "group.id": "tradeloop-demo-inbox-v1",
                         "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    conn = sqlite3.connect(args.db)
    create_inbox(conn)
    consumer.subscribe([args.topic])
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                raise RuntimeError(str(msg.error()))
            event = json.loads(msg.value())
            # Never advance the Kafka offset until the inbox has committed.
            inserted = ingest(conn, event)
            consumer.commit(message=msg, asynchronous=False)
            if inserted:
                print(f"stored {event['event_id']} seq={event['command_seq']}", flush=True)
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    main()
