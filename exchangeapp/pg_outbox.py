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
        processed=0
        for event in self.pending(max_events):
            failed=[]
            delivered=[False]
            def callback(error,message):
                if error is not None:failed.append(str(error))
                else:delivered[0]=True
            envelope={
                'schema_version':1,
                'event_id':event['stable_id'],
                'kind':event['kind'],
                'payload':json.loads(event['payload']),
            }
            producer.produce(topic,key=b'SIM-USD',value=json.dumps(
                envelope,sort_keys=True,separators=(',',':')).encode(),on_delivery=callback)
            producer.poll(0)
            if producer.flush(30)!=0 or failed or not delivered[0]:
                raise RuntimeError('broker did not acknowledge event; cursor preserved')
            self.ack(event['id'])
            processed+=1
        return processed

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
