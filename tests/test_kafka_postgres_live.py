"""Real Redpanda+Postgres CI integration test. Requires Docker services and env flag.

Tests account seeding, a C++-matched fill, outbox publication, Kafka consumption,
Postgres projection, replay dedupe, balanced ledger and conservation.
"""
import json
import os
import time
from pathlib import Path

import pytest

pytestmark=pytest.mark.skipif(os.environ.get('TRADELOOP_INTEGRATION')!='1',reason='requires live Redpanda + PostgreSQL')


def test_live_broker_database_projection(tmp_path):
    import psycopg
    from confluent_kafka import Consumer, Producer
    from confluent_kafka.admin import AdminClient, NewTopic
    from exchangeapp.core import Exchange
    from exchangeapp.outbox import Outbox, TOPIC
    from bridge.pg_projection import install, apply_event, verify

    bootstrap=os.environ.get('KAFKA_BOOTSTRAP','localhost:9092')
    dsn=os.environ.get('TRADELOOP_PG_DSN','postgresql://tradeloop:tradeloop@localhost:5433/tradeloop')
    for attempt in range(70):
        try:
            AdminClient({'bootstrap.servers':bootstrap}).list_topics(timeout=2)
            break
        except Exception:
            if attempt==69:raise
            time.sleep(1)
    # Explicit topic creation avoids racing Redpanda auto-create on startup.
    admin=AdminClient({'bootstrap.servers':bootstrap})
    future=admin.create_topics([NewTopic(TOPIC,num_partitions=1,replication_factor=1)],operation_timeout=15)
    try:
        future[TOPIC].result(timeout=20)
    except Exception as exc:
        if 'TOPIC_ALREADY_EXISTS' not in str(exc):
            raise
    for attempt in range(30):
        metadata=admin.list_topics(TOPIC,timeout=5)
        topic=metadata.topics.get(TOPIC)
        if topic and not topic.error and topic.partitions:
            break
        if attempt==29:raise RuntimeError('Kafka test topic did not become ready')
        time.sleep(.5)
    matcher=str(Path(__file__).resolve().parents[1]/'build'/'bounded_matching_session')
    exchange=Exchange(str(tmp_path/'exchange.sqlite3'),matcher)
    exchange.seed('buyer',10000,0)
    exchange.seed('seller',0,20)
    exchange.place('seller','maker1','sell',99,6)
    executed=exchange.place('buyer','taker1','buy',105,3)
    assert executed['fills'][0]['price']==99
    events=exchange.state()['events']
    assert len(events)==5

    conn=psycopg.connect(dsn,autocommit=True)
    install(conn)
    group='tradeloop-integration-'+str(os.getpid())+'-'+str(time.time_ns())
    consumer=Consumer({'bootstrap.servers':bootstrap,'group.id':group,
                       'auto.offset.reset':'earliest','enable.auto.commit':False})
    consumer.subscribe([TOPIC])
    try:
        sender=Producer({'bootstrap.servers':bootstrap,'enable.idempotence':True,'acks':'all'})
        assert Outbox(exchange.path).run_once(sender)==len(events)
        received=[]
        until=time.time()+45
        while len(received)<len(events) and time.time()<until:
            msg=consumer.poll(1)
            if msg is None:continue
            if msg.error() and 'UNKNOWN_TOPIC_OR_PART' in str(msg.error()):
                continue
            assert not msg.error(),str(msg.error())
            e=json.loads(msg.value())
            assert apply_event(conn,e)
            consumer.commit(message=msg,asynchronous=False)
            received.append(e)
        assert len(received)==len(events)
        for e in received:
            assert apply_event(conn,e) is False
        # Simulate a publisher crash after broker ACK but before the local cursor
        # is durably advanced. Re-publishing stable IDs MUST not settle twice.
        import sqlite3
        with sqlite3.connect(exchange.path) as sqlite:
            sqlite.execute("UPDATE publisher_cursor SET event_id=0 WHERE name='kafka'")
        assert Outbox(exchange.path).run_once(sender)==len(events)
        duplicates=[]
        deadline=time.time()+30
        while len(duplicates)<len(events) and time.time()<deadline:
            msg=consumer.poll(1)
            if msg is None:continue
            if msg.error() and 'UNKNOWN_TOPIC_OR_PART' in str(msg.error()):
                continue
            assert not msg.error(),str(msg.error())
            e=json.loads(msg.value())
            assert apply_event(conn,e) is False
            consumer.commit(message=msg,asynchronous=False)
            duplicates.append(e)
        assert len(duplicates)==len(events)
        report=verify(conn)
        assert report['balanced'] is True and report['fills']==1
        assert report['cash']==10000 and report['inventory']==20
        a=conn.execute('SELECT id,cash,inventory FROM projected_accounts ORDER BY id').fetchall()
        primary=exchange.state()['accounts']
        assert [(x['id'],x['cash'],x['inventory']) for x in primary]==a
        assert Outbox(exchange.path).pending()==[]
    finally:
        consumer.close()
        conn.close()
