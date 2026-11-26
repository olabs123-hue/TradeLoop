"""At-least-once Kafka publisher of committed TradeLoop SQLite outbox events.

A committed event is never marked delivered before the Kafka producer ACKs it.
Duplicate publication after crashes is expected; consumers must deduplicate by stable_id.
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import time
from typing import Callable

TOPIC = 'tradeloop.settlement.v1'


class Outbox:
    def __init__(self, path: str):
        self.path = path
        with sqlite3.connect(self.path) as db:
            db.execute('''CREATE TABLE IF NOT EXISTS publisher_cursor (
                name TEXT PRIMARY KEY, event_id INTEGER NOT NULL CHECK(event_id>=0)
            )''')
            db.execute("INSERT OR IGNORE INTO publisher_cursor(name,event_id) VALUES('kafka',0)")

    def pending(self, limit: int = 100) -> list[dict]:
        if not (1 <= limit <= 1000):
            raise ValueError('invalid batch limit')
        with sqlite3.connect(self.path) as db:
            db.row_factory = sqlite3.Row
            return [dict(x) for x in db.execute('''
                SELECT id,stable_id,kind,payload FROM events
                WHERE id > (SELECT event_id FROM publisher_cursor WHERE name='kafka')
                ORDER BY id LIMIT ?
            ''', (limit,))]

    def ack(self, event_id: int) -> None:
        with sqlite3.connect(self.path, timeout=10, isolation_level=None) as db:
            db.execute('BEGIN IMMEDIATE')
            current = db.execute("SELECT event_id FROM publisher_cursor WHERE name='kafka'").fetchone()[0]
            if event_id > current:
                db.execute("UPDATE publisher_cursor SET event_id=? WHERE name='kafka'", (event_id,))
            db.commit()

    def run_once(self, producer, topic: str = TOPIC, max_events: int = 100) -> int:
        """Publish sequentially with delivery ACK per record before advancing cursor.

        This conservative mode avoids cursor gaps. Crashes after broker ACK and before
        local cursor commit replay events with the same stable IDs. No Kafka broker
        required to test with a delivery-callback fake producer.
        """
        processed = 0
        for event in self.pending(max_events):
            failures: list[str] = []
            confirmed = [False]
            def callback(error, message):
                if error is not None:
                    failures.append(str(error))
                else:
                    confirmed[0] = True
            body = json.dumps({
                'schema_version': 1,
                'event_id': event['stable_id'],
                'kind': event['kind'],
                'payload': json.loads(event['payload']),
            }, sort_keys=True, separators=(',', ':')).encode('utf-8')
            producer.produce(topic, key=b'SIM-USD', value=body, on_delivery=callback)
            producer.poll(0)
            if producer.flush(30) != 0 or failures or not confirmed[0]:
                raise RuntimeError('event not acknowledged by Kafka; outbox cursor unchanged')
            self.ack(event['id'])
            processed += 1
        return processed


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument('--database', default=os.environ.get('TRADELOOP_DB', 'tradeloop-demo.sqlite3'))
    parser.add_argument('--bootstrap', default=os.environ.get('KAFKA_BOOTSTRAP', '127.0.0.1:9092'))
    parser.add_argument('--topic', default=TOPIC)
    parser.add_argument('--once', action='store_true')
    args = parser.parse_args()
    from confluent_kafka import Producer
    producer = Producer({'bootstrap.servers': args.bootstrap, 'acks':'all',
                         'enable.idempotence':True, 'max.in.flight.requests.per.connection':5})
    outbox = Outbox(args.database)
    while True:
        n = outbox.run_once(producer, args.topic)
        if args.once:
            print(f'published={n}')
            return
        if not n:
            time.sleep(0.35)


if __name__ == '__main__':
    main()
