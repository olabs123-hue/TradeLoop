"""PostgreSQL-authoritative committed-event outbox -> Kafka at-least-once publisher.

Separate from SQLite publisher. Kafka ACK is required before the cursor advances.
Replayed stable event IDs must be deduplicated by downstream consumers.
"""
from __future__ import annotations
import argparse
import json
import os
import time
import psycopg
from psycopg.rows import dict_row

TOPIC='tradeloop.pgprimary.v1'

class PgOutbox:
    def __init__(self, dsn):
        self.dsn=dsn
        with psycopg.connect(dsn,autocommit=True) as db:
            db.execute("""CREATE TABLE IF NOT EXISTS pg_publisher_cursor(
                          name TEXT PRIMARY KEY, event_id BIGINT NOT NULL CHECK(event_id>=0))""")
            db.execute("""INSERT INTO pg_publisher_cursor(name,event_id)
                          VALUES('kafka',0) ON CONFLICT(name) DO NOTHING""")

    def pending(self, limit=100):
        if not 1<=limit<=1000:raise ValueError('invalid limit')
        with psycopg.connect(self.dsn,autocommit=True,row_factory=dict_row) as db:
            return db.execute("""SELECT id,stable_id,kind,payload FROM events WHERE id >
                       (SELECT event_id FROM pg_publisher_cursor WHERE name='kafka')
                       ORDER BY id LIMIT %s""",(limit,)).fetchall()

    def cursor(self):
        with psycopg.connect(self.dsn,autocommit=True) as db:
            return db.execute("SELECT event_id FROM pg_publisher_cursor WHERE name='kafka'").fetchone()[0]

    def ack(self,event_id):
        with psycopg.connect(self.dsn,autocommit=True) as db:
            with db.transaction():
                row=db.execute("SELECT event_id FROM pg_publisher_cursor WHERE name='kafka' FOR UPDATE").fetchone()
                if row is None:raise RuntimeError('missing outbox cursor')
                if event_id>row[0]:
                    db.execute("UPDATE pg_publisher_cursor SET event_id=%s WHERE name='kafka'",(event_id,))

    def run_once(self, producer, topic=TOPIC, max_events=100):
        """Batch Kafka publishes; acknowledge only a contiguous confirmed prefix.

        All event records are produced with the same key to a single ordered
        Kafka partition. A callback marks each ACK outcome independently;
        database cursor advancement only follows adjacent successful ACKs.
        A later ACK never allows skipping an earlier failed or unknown record.
        Redelivery of already-published suffix events is expected and safe
        because projection writes use stable event-ID deduplication.
        """
        events = self.pending(max_events)
        if not events:
            return 0
        results = [{"delivered": False, "failed": False} for _ in events]
        queued = 0
        enqueue_failure = None
        for i, event in enumerate(events):
            def callback(error, message, index=i):
                if error is not None:
                    results[index]["failed"] = True
                else:
                    results[index]["delivered"] = True
            envelope = {
                'schema_version': 1,
                'event_id': event['stable_id'],
                'kind': event['kind'],
                'payload': json.loads(event['payload']),
            }
            try:
                producer.produce(
                    topic,
                    key=b'SIM-USD',
                    value=json.dumps(
                        envelope, sort_keys=True, separators=(',', ':')
                    ).encode(),
                    on_delivery=callback,
                )
                queued += 1
                producer.poll(0)
            except Exception as exc:
                enqueue_failure = exc
                break

        # Do not ACK any event whose delivery is unknown, including broker
        # timeout or producer failures. Flushing is intentionally performed
        # once per bounded batch, rather than after every individual event.
        outstanding = producer.flush(30)
        prefix = 0
        for result in results[:queued]:
            if result["failed"] or not result["delivered"]:
                break
            prefix += 1
        if prefix:
            self.ack(events[prefix - 1]['id'])
        if enqueue_failure is not None:
            raise RuntimeError(
                'Kafka enqueue failed; only contiguous ACKed prefix committed'
            ) from enqueue_failure
        if outstanding or prefix != len(events):
            raise RuntimeError(
                'Kafka batch not fully acknowledged; unconfirmed suffix will retry'
            )
        return len(events)

def main():
    from confluent_kafka import Producer
    parser=argparse.ArgumentParser()
    parser.add_argument('--dsn',default=os.environ.get('TRADELOOP_PRIMARY_DSN'))
    parser.add_argument('--bootstrap',default=os.environ.get('KAFKA_BOOTSTRAP','localhost:9092'))
    parser.add_argument('--once',action='store_true')
    args=parser.parse_args()
    if not args.dsn:parser.error('missing PostgreSQL DSN')
    producer=Producer({'bootstrap.servers':args.bootstrap,
                       'enable.idempotence':True,'acks':'all'})
    outbox=PgOutbox(args.dsn)
    while True:
        n=outbox.run_once(producer)
        if args.once:
            print('published='+str(n))
            return
        if not n:time.sleep(.35)

if __name__=='__main__':main()
