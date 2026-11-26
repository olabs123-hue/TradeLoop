"""Kafka -> PostgreSQL idempotent demo projection of already-settled trades.

PostgreSQL is a verified secondary projection when running compose.full.yml.
The local SQLite exchange remains the authoritative simulator in this version.
Kafka delivery is at-least-once; commits happen AFTER the PG transaction.
"""
from __future__ import annotations
import argparse
import hashlib
import json
import os
import re

TOPIC='tradeloop.settlement.v1'

SCHEMA='''
CREATE TABLE IF NOT EXISTS projected_accounts(
    id TEXT PRIMARY KEY,
    cash BIGINT NOT NULL CHECK(cash >= 0),
    inventory BIGINT NOT NULL CHECK(inventory >= 0),
    seed_cash BIGINT NOT NULL,
    seed_inventory BIGINT NOT NULL
);
CREATE TABLE IF NOT EXISTS projected_fills(
    id BIGINT PRIMARY KEY,
    buyer TEXT NOT NULL REFERENCES projected_accounts(id),
    seller TEXT NOT NULL REFERENCES projected_accounts(id),
    price BIGINT NOT NULL CHECK(price > 0),
    quantity BIGINT NOT NULL CHECK(quantity > 0)
);
CREATE TABLE IF NOT EXISTS projected_ledger(
    fill_id BIGINT NOT NULL REFERENCES projected_fills(id),
    account TEXT NOT NULL REFERENCES projected_accounts(id),
    asset TEXT NOT NULL CHECK(asset IN ('CASH','ASSET')),
    delta BIGINT NOT NULL CHECK(delta <> 0),
    PRIMARY KEY(fill_id,account,asset)
);
CREATE TABLE IF NOT EXISTS processed_events(
    stable_id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    payload_hash TEXT
);
'''

class ProjectionError(ValueError):pass

def install(conn):
    with conn.transaction():
        for statement in SCHEMA.split(';'):
            if statement.strip():conn.execute(statement)
        conn.execute('ALTER TABLE processed_events ADD COLUMN IF NOT EXISTS payload_hash TEXT')

def apply_event(conn,event:dict)->bool:
    if event.get('schema_version')!=1 or not isinstance(event.get('event_id'),str):
        raise ProjectionError('invalid event envelope')
    event_id=event['event_id']; kind=event.get('kind'); p=event.get('payload')
    if not event_id or len(event_id)>200 or not isinstance(p,dict):
        raise ProjectionError('invalid event payload')
    if kind not in {'AccountSeeded','OrderPlaced','OrderCanceled','FillSettled'}:
        raise ProjectionError('unknown event kind')
    canonical=json.dumps({'schema_version':1,'event_id':event_id,'kind':kind,'payload':p},
                         sort_keys=True,separators=(',',':'),ensure_ascii=True)
    fingerprint=hashlib.sha256(canonical.encode('utf-8')).hexdigest()
    with conn.transaction():
        inserted=conn.execute(
            'INSERT INTO processed_events(stable_id,kind,payload_hash) VALUES(%s,%s,%s) '
            'ON CONFLICT DO NOTHING RETURNING stable_id',
            (event_id,kind,fingerprint)).fetchone()
        if inserted is None:
            original=conn.execute(
                'SELECT kind,payload_hash FROM processed_events WHERE stable_id=%s',
                (event_id,)).fetchone()
            if original is None or original[0]!=kind or original[1]!=fingerprint:
                raise ProjectionError('duplicate event ID with changed payload or missing fingerprint')
            return False
        if kind=='AccountSeeded':
            account=p['account'];cash=p['cash'];units=p['inventory']
            if not isinstance(account,str) or not isinstance(cash,int) or not isinstance(units,int) or min(cash,units)<0:
                raise ProjectionError('invalid account seed')
            conn.execute('INSERT INTO projected_accounts(id,cash,inventory,seed_cash,seed_inventory) VALUES(%s,%s,%s,%s,%s)',(account,cash,units,cash,units))
        elif kind=='FillSettled':
            fill_id=p['id'];qty=p['quantity'];price=p['price']
            buyer=p['buyer'];seller=p['seller']
            if any(not isinstance(x,int) or isinstance(x,bool) or x<=0 for x in (fill_id,qty,price)) or buyer==seller:
                raise ProjectionError('invalid fill data')
            cost=qty*price
            if cost>=2**62:raise ProjectionError('notional out of bounds')
            # Sort account locks to avoid deadlocks in future multi-partition use.
            locked=conn.execute('SELECT id,cash,inventory FROM projected_accounts WHERE id IN (%s,%s) ORDER BY id FOR UPDATE',(buyer,seller)).fetchall()
            balances={row[0]:(row[1],row[2]) for row in locked}
            if len(balances)!=2 or balances[buyer][0]<cost or balances[seller][1]<qty:
                raise ProjectionError('unfunded projection; prior event missing or corrupt')
            conn.execute('INSERT INTO projected_fills(id,buyer,seller,price,quantity) VALUES(%s,%s,%s,%s,%s)',(fill_id,buyer,seller,price,qty))
            conn.execute('UPDATE projected_accounts SET cash=cash-%s,inventory=inventory+%s WHERE id=%s',(cost,qty,buyer))
            conn.execute('UPDATE projected_accounts SET cash=cash+%s,inventory=inventory-%s WHERE id=%s',(cost,qty,seller))
            for account,asset,delta in [(buyer,'CASH',-cost),(seller,'CASH',cost),(buyer,'ASSET',qty),(seller,'ASSET',-qty)]:
                conn.execute('INSERT INTO projected_ledger(fill_id,account,asset,delta) VALUES(%s,%s,%s,%s)',(fill_id,account,asset,delta))
        # Order events enter the processed inbox; they do not alter balances.
    return True


def verify(conn)->dict:
    bad=conn.execute('''
        SELECT fill_id,asset,SUM(delta) FROM projected_ledger
        GROUP BY fill_id,asset HAVING SUM(delta) <> 0
    ''').fetchall()
    totals=conn.execute('SELECT SUM(cash),SUM(inventory),SUM(seed_cash),SUM(seed_inventory) FROM projected_accounts').fetchone()
    count=conn.execute('SELECT COUNT(*) FROM projected_fills').fetchone()[0]
    correct=not bad and totals is not None and (totals[0],totals[1])==(totals[2],totals[3])
    return {'balanced':bool(correct),'fills':count,'cash':totals[0] if totals else 0,'inventory':totals[1] if totals else 0}


def main():
    import psycopg
    from confluent_kafka import Consumer
    parser=argparse.ArgumentParser()
    parser.add_argument('--dsn',default=os.environ.get('TRADELOOP_PG_DSN','postgresql://tradeloop:tradeloop@localhost:5432/tradeloop'))
    parser.add_argument('--bootstrap',default=os.environ.get('KAFKA_BOOTSTRAP','localhost:9092'))
    parser.add_argument('--topic',default=TOPIC)
    parser.add_argument('--schema',default=os.environ.get('TRADELOOP_PROJECTION_SCHEMA',''))
    args=parser.parse_args()
    conn=psycopg.connect(args.dsn,autocommit=True)
    if args.schema:
        if not re.fullmatch(r'[a-z][a-z0-9_]{0,50}',args.schema):
            raise ValueError('invalid PostgreSQL projection schema')
        from psycopg import sql
        conn.execute(sql.SQL('CREATE SCHEMA IF NOT EXISTS {}').format(sql.Identifier(args.schema)))
        conn.execute(sql.SQL('SET search_path TO {}').format(sql.Identifier(args.schema)))
    install(conn)
    consumer=Consumer({'bootstrap.servers':args.bootstrap,'group.id':'tradeloop-pg-projection-v1',
                       'enable.auto.commit':False,'auto.offset.reset':'earliest'})
    consumer.subscribe([args.topic])
    try:
        while True:
            msg=consumer.poll(1)
            if msg is None:continue
            if msg.error():raise RuntimeError(str(msg.error()))
            e=json.loads(msg.value())
            apply_event(conn,e)
            # Only after DB commit, including duplicate replay.
            consumer.commit(message=msg,asynchronous=False)
    finally:
        consumer.close();conn.close()

if __name__=='__main__':main()
