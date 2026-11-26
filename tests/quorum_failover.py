"""3-node Redpanda quorum failover demo, NOT database or service failover.

prepare: create replication-factor 3, min ISR 2 topic; publish first batch;
         report the actual leader's Docker Compose service to stop.
verify:  after externally stopping that leader, wait for a DIFFERENT leader,
         publish a second batch with acks=all, then read every message.
"""
from __future__ import annotations
import argparse
import json
import os
import time
from pathlib import Path

from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic, ConfigResource

BOOTSTRAP='localhost:19092,localhost:29092,localhost:39092'
TOPIC='tradeloop.quorum.drill.v1'
LEADER_FILE=Path('/tmp/tradeloop-quorum-leader.json')
PORT_MAP={19092:'redpanda-0',29092:'redpanda-1',39092:'redpanda-2'}

def metadata():
    from confluent_kafka import Producer
    p=Producer({'bootstrap.servers':BOOTSTRAP,'socket.timeout.ms':1500})
    return p.list_topics(TOPIC,timeout=5)

def cluster_ready():
    last=None
    for _ in range(65):
        try:
            data=metadata()
            if (TOPIC in data.topics and not data.topics[TOPIC].error
                    and len(data.brokers)>=3 and data.topics[TOPIC].partitions):
                return data
        except Exception as exc:last=exc
        time.sleep(1)
    raise RuntimeError(f'cluster not ready: {last}')

def leader_info(data):
    part=data.topics[TOPIC].partitions[0]
    leader=part.leader
    broker=data.brokers.get(leader)
    if broker is None:
        raise RuntimeError('partition leader has no broker metadata')
    # Host mapping is authoritative for this Docker lab, not broker ID.
    port=broker.port
    service=PORT_MAP.get(port)
    if service is None:
        raise RuntimeError(f'unexpected broker port {port}')
    return leader,service

def publish(start,count):
    accepted=[]
    errors=[]
    p=Producer({'bootstrap.servers':BOOTSTRAP,'acks':'all',
                'enable.idempotence':True,'message.timeout.ms':15000,
                'socket.timeout.ms':1500})
    for i in range(start,start+count):
        payload=json.dumps({'event_id':f'quorum-event-{i}', 'sequence':i},
                           sort_keys=True).encode()
        def delivered(error,message):
            if error: errors.append(str(error))
            else:accepted.append(message)
        p.produce(TOPIC,key=b'SIM-USD',value=payload,on_delivery=delivered)
        p.poll(0)
    if p.flush(40)!=0 or errors or len(accepted)!=count:
        raise AssertionError(f'broker did not acknowledge all {count} events: {errors}')
    return len(accepted)

def prepare():
    admin=AdminClient({'bootstrap.servers':BOOTSTRAP})
    for attempt in range(65):
        try:
            info=admin.list_topics(timeout=4)
            if len(info.brokers)>=3:break
        except Exception:pass
        time.sleep(1)
    else: raise RuntimeError('did not discover 3 brokers')
    cfg={'min.insync.replicas':'2'}
    tasks=admin.create_topics([NewTopic(TOPIC,num_partitions=1,
                         replication_factor=3,config=cfg)],operation_timeout=15)
    tasks[TOPIC].result(timeout=25)
    data=cluster_ready()
    part=data.topics[TOPIC].partitions[0]
    if len(part.replicas)!=3 or len(part.isrs)!=3:
        raise AssertionError(f'not fully replicated: replicas={part.replicas} ISR={part.isrs}')
    published=publish(0,15)
    leader,service=leader_info(cluster_ready())
    LEADER_FILE.write_text(json.dumps({'leader':leader,'service':service}))
    print(f'PASS prepare: {published} committed events, RF=3, ISR=3; leader={service}')
    print(f'STOP_SERVICE={service}')

def verify():
    if not LEADER_FILE.exists():raise RuntimeError('run prepare first')
    stopped=json.loads(LEADER_FILE.read_text())
    old_leader=stopped['leader']
    last=None
    for attempt in range(75):
        try:
            data=metadata()
            leader=data.topics[TOPIC].partitions[0].leader
            isr=data.topics[TOPIC].partitions[0].isrs
            if leader>=0 and leader!=old_leader and len(isr)>=2:
                break
        except Exception as exc:last=exc
        time.sleep(1)
    else:raise RuntimeError(f'leader not re-elected with quorum: {last}')
    sent=publish(15,15)
    consumer=Consumer({'bootstrap.servers':BOOTSTRAP,
                       'group.id':f'tradeloop-quorum-{time.time_ns()}',
                       'auto.offset.reset':'earliest','enable.auto.commit':False})
    consumer.subscribe([TOPIC])
    got={}
    try:
        until=time.monotonic()+50
        while len(got)<30 and time.monotonic()<until:
            msg=consumer.poll(1)
            if msg is None:continue
            if msg.error():raise RuntimeError(str(msg.error()))
            evt=json.loads(msg.value())
            got[evt['sequence']]=evt['event_id']
            consumer.commit(message=msg,asynchronous=False)
        assert got=={i:f'quorum-event-{i}' for i in range(30)},got
        print(f'PASS failover: former leader={old_leader}, new leader={leader}, '
              f'published-after-failure={sent}, consumed={len(got)}')
    finally:consumer.close()

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('phase',choices=['prepare','verify'])
    args=parser.parse_args()
    {'prepare':prepare,'verify':verify}[args.phase]()
