"""Live Redpanda outage/restart drill using PostgreSQL primary outbox.

Only for CI and disposable local infrastructure; NEVER a production broker.
Run prepare, then stop broker, run offline, start broker, run recover.
"""
import argparse
import json
import os
import time
from pathlib import Path

from exchangeapp.pg_core import PostgresExchange
from exchangeapp.pg_outbox import PgOutbox, TOPIC

DSN=os.environ['TRADELOOP_PG_DSN']
BOOTSTRAP=os.environ.get('KAFKA_BOOTSTRAP','localhost:9092')
MATCHER=str(Path(__file__).resolve().parents[1]/'build'/'bounded_matching_session')

def prepare():
    x=PostgresExchange(DSN,MATCHER)
    x.seed('OutageBuyer',2000,0)
    x.seed('OutageSeller',0,12)
    x.place('OutageSeller','out-sell','sell',100,5)
    fills=x.place('OutageBuyer','out-buy','buy',105,3)['fills']
    assert len(fills)==1
    pending=PgOutbox(DSN).pending()
    assert len(pending)>=5
    print('PASS prepare: %d committed events still pending' % len(pending))

def offline():
    from confluent_kafka import Producer
    x=PostgresExchange(DSN,MATCHER)
    outbox=PgOutbox(DSN)
    before=outbox.cursor()
    pending=outbox.pending()
    baseline=x.state()['state_hash']
    assert pending
    producer=Producer({'bootstrap.servers':BOOTSTRAP,
                       'message.timeout.ms':1700,'socket.timeout.ms':500,
                       'enable.idempotence':True,'acks':'all',
                       'reconnect.backoff.max.ms':500})
    try:
        outbox.run_once(producer,max_events=1000)
    except RuntimeError:
        pass
    else:
        raise AssertionError('unexpected broker ACK during outage')
    assert outbox.cursor()==before
    assert outbox.pending()==pending
    assert x.state()['state_hash']==baseline
    print('PASS offline: no ACK, cursor unchanged, ledger hash unchanged')

def recover():
    from confluent_kafka import Producer,Consumer
    from confluent_kafka.admin import AdminClient,NewTopic
    from bridge.pg_projection import install,apply_event,verify
    import psycopg
    from psycopg import sql
    x=PostgresExchange(DSN,MATCHER)
    outbox=PgOutbox(DSN)
    pending=outbox.pending()
    assert pending
    broker=AdminClient({'bootstrap.servers':BOOTSTRAP})
    for _ in range(45):
        try: broker.list_topics(timeout=2);break
        except Exception: time.sleep(1)
    else:raise RuntimeError('broker did not return')
    producer=Producer({'bootstrap.servers':BOOTSTRAP,'enable.idempotence':True,'acks':'all'})
    sent=outbox.run_once(producer,max_events=1000)
    assert sent==len(pending)
    assert outbox.pending()==[]
    # Fresh consumer reads original AND post-outage messages. Reconciliation
    # requires every committed PG event to have been delivered.
    with x.tx() as db:
        primary_events=x.rows(db,'SELECT stable_id FROM events ORDER BY id')
    expected={r['stable_id'] for r in primary_events}
    consumer=Consumer({'bootstrap.servers':BOOTSTRAP,
                       'group.id':'tradeloop-outage-recovery-'+str(time.time_ns()),
                       'auto.offset.reset':'earliest','enable.auto.commit':False})
    consumer.subscribe([TOPIC])
    seen=set()
    try:
        with psycopg.connect(DSN,autocommit=True) as pg:
            pg.execute('CREATE SCHEMA IF NOT EXISTS tradeloop_outage_projection')
            pg.execute('SET search_path TO tradeloop_outage_projection')
            install(pg)
            until=time.monotonic()+55
            while seen!=expected and time.monotonic()<until:
                msg=consumer.poll(1)
                if msg is None:continue
                assert not msg.error(),str(msg.error())
                event=json.loads(msg.value())
                if event['event_id'] in expected:
                    apply_event(pg,event)
                    seen.add(event['event_id'])
                consumer.commit(message=msg,asynchronous=False)
            assert seen==expected,('missing committed events',sorted(expected-seen))
            assert verify(pg)['balanced']
            projected=pg.execute('SELECT id,cash,inventory FROM projected_accounts ORDER BY id').fetchall()
            primary=x.state()['accounts']
            assert projected==[(a['id'],a['cash'],a['inventory']) for a in primary]
            assert x.replay_audit()['ok']
            print('PASS recovery: %d event IDs reconstructed, balances match' % len(seen))
    finally:
        consumer.close()

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('phase',choices=['prepare','offline','recover'])
    phase=parser.parse_args().phase
    {'prepare':prepare,'offline':offline,'recover':recover}[phase]()
