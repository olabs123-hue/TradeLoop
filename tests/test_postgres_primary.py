"""Live PostgreSQL-authoritative matching/settlement regression.

Real database is supplied by integration CI; deliberately not run without it.
"""
import os
from pathlib import Path
import pytest

pytestmark=pytest.mark.skipif(os.environ.get('TRADELOOP_INTEGRATION')!='1',
                             reason='requires live test PostgreSQL')
MATCHER=str(Path(__file__).resolve().parents[1]/'build'/'bounded_matching_session')

def test_postgres_authoritative_settlement_replay_and_concurrency():
    from concurrent.futures import ThreadPoolExecutor
    from exchangeapp.pg_core import PostgresExchange
    from exchangeapp.core import TradingError
    from exchangeapp.invariants import audit

    x=PostgresExchange(os.environ['TRADELOOP_PG_DSN'], MATCHER)
    x.seed('PrimaryBuyer',10000,0)
    x.seed('PrimarySeller',0,20)
    x.place('PrimarySeller','s1','sell',100,7)
    fill=x.place('PrimaryBuyer','b1','buy',105,4)
    assert len(fill['fills'])==1 and fill['fills'][0]['price']==100
    assert x.place('PrimaryBuyer','b1','buy',105,4)['replayed']
    assert len(x.state()['ledger'])==4
    assert audit(x)['ok']
    assert x.replay_audit()['ok']
    original=x.state()['state_hash']

    x.inject_failure='before_commit'
    with pytest.raises(TradingError):
        x.place('PrimaryBuyer','bad1','buy',105,1)
    del x.inject_failure
    assert x.state()['state_hash']==original

    def attempt(i):
        try: return x.place('PrimarySeller',f'other{i}','sell',150,1)
        except TradingError: return None
    with ThreadPoolExecutor(max_workers=6) as pool:
        results=list(pool.map(attempt,range(20)))
    assert sum(v is not None for v in results)==13
    assert audit(x)['ok']
    assert x.replay_audit()['ok']
    seller=x.account('PrimarySeller')
    assert seller['inventory_locked']==16


    # Actual abrupt PostgreSQL client process death before commit.
    import subprocess
    import sys
    baseline=x.state()['state_hash']
    for i in range(2):
        child=subprocess.run([sys.executable,'-m','exchangeapp.pg_chaos_kill',
                              x.dsn,MATCHER,f'killed{i}'],timeout=30)
        assert child.returncode==-9,child.returncode
        assert x.state()['state_hash']==baseline
    assert x.replay_audit()['ok']

    # PostgreSQL outbox ACK fencing: simulated failure never advances cursor.
    from exchangeapp.pg_outbox import PgOutbox, TOPIC
    outbox=PgOutbox(x.dsn)
    initial=outbox.pending()
    assert initial
    class NeverAck:
        def produce(self,*args,**kwargs): pass
        def poll(self,*args): pass
        def flush(self,*args): return 1
    with pytest.raises(RuntimeError):
        outbox.run_once(NeverAck())
    assert outbox.cursor()==0
    assert outbox.pending()==initial

    # Real Redpanda broker; published primary events are ordered and replayable.
    import time
    import json
    from confluent_kafka import Producer,Consumer
    from confluent_kafka.admin import AdminClient,NewTopic
    bootstrap=os.environ.get('KAFKA_BOOTSTRAP','localhost:9092')
    admin=AdminClient({'bootstrap.servers':bootstrap})
    future=admin.create_topics([NewTopic(TOPIC,num_partitions=1,replication_factor=1)],
                               operation_timeout=15)
    try: future[TOPIC].result(timeout=20)
    except Exception as exc:
        if 'TOPIC_ALREADY_EXISTS' not in str(exc): raise
    publisher=Producer({'bootstrap.servers':bootstrap,'enable.idempotence':True,'acks':'all'})
    count=outbox.run_once(publisher,max_events=1000)
    assert count==len(initial)
    assert outbox.pending()==[]
    consumer=Consumer({'bootstrap.servers':bootstrap,'group.id':'tradeloop-pg-primary-test-'+str(time.time_ns()),
                       'auto.offset.reset':'earliest','enable.auto.commit':False})
    consumer.subscribe([TOPIC])
    try:
        received=[]
        deadline=time.time()+45
        while len(received)<count and time.time()<deadline:
            msg=consumer.poll(1)
            if msg is None:continue
            assert not msg.error(),str(msg.error())
            received.append(json.loads(msg.value()))
            consumer.commit(message=msg,asynchronous=False)
        assert len(received)==count
        assert [x['event_id'] for x in received]==[x['stable_id'] for x in initial]
        assert len(set(x['event_id'] for x in received))==count

        # An independent PostgreSQL schema replays the Kafka events,
        # without reading the primary accounting tables.
        import psycopg
        from psycopg import sql
        from bridge.pg_projection import install,apply_event,verify
        with psycopg.connect(x.dsn,autocommit=True) as conn:
            conn.execute('CREATE SCHEMA IF NOT EXISTS tradeloop_primary_projection')
            conn.execute('SET search_path TO tradeloop_primary_projection')
            install(conn)
            assert all(apply_event(conn,e) for e in received)
            assert all(apply_event(conn,e) is False for e in received)
            import copy
            from bridge.pg_projection import ProjectionError
            mutant=copy.deepcopy(next(e for e in received if e['kind']=='FillSettled'))
            mutant['payload']['quantity']+=1
            with pytest.raises(ProjectionError,match='changed payload'):
                apply_event(conn,mutant)
            report=verify(conn)
            assert report['balanced']
            assert report['fills']==len(x.state()['fills'])
            projected=conn.execute('SELECT id,cash,inventory FROM projected_accounts ORDER BY id').fetchall()
            primary=x.state()['accounts']
            assert projected==[(a['id'],a['cash'],a['inventory']) for a in primary]
        # Redelivery after cursor loss: no double posting to projection.
        with psycopg.connect(x.dsn,autocommit=True) as admin_conn:
            admin_conn.execute("UPDATE pg_publisher_cursor SET event_id=0 WHERE name='kafka'")
        assert outbox.run_once(publisher,max_events=1000)==count
        duplicates=[]
        deadline=time.time()+35
        while len(duplicates)<count and time.time()<deadline:
            msg=consumer.poll(1)
            if msg is None: continue
            assert not msg.error(),str(msg.error())
            duplicates.append(json.loads(msg.value()))
            consumer.commit(message=msg,asynchronous=False)
        assert len(duplicates)==count
        with psycopg.connect(x.dsn,autocommit=True) as check:
            check.execute('SET search_path TO tradeloop_primary_projection')
            assert all(apply_event(check,e) is False for e in duplicates)
            actual=check.execute('SELECT id,cash,inventory FROM projected_accounts ORDER BY id').fetchall()
            assert actual==[(a['id'],a['cash'],a['inventory']) for a in x.state()['accounts']]
        assert outbox.pending()==[]
        # Reconcile all committed primary events with independent projection.
        from exchangeapp.pg_reconcile import check as reconcile_pg
        reconciliation = reconcile_pg(x.dsn, 'tradeloop_primary_projection')
        assert reconciliation['ok'], reconciliation
        assert reconciliation['missing_event_ids'] == 0
        assert reconciliation['invalid_ledger_fills'] == 0
        # Independent event-only state rebuild, including fills arriving before
        # their taker OrderPlaced event in the committed event sequence.
        from exchangeapp.event_replay import rebuild
        current=x.state()
        reconstructed=rebuild(current['events'])
        assert reconstructed['state_hash']==current['state_hash']
    finally:
        consumer.close()
