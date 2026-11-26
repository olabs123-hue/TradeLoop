import json
from pathlib import Path
import pytest
from exchangeapp.core import Exchange
from exchangeapp.outbox import Outbox

MATCHER=str(Path(__file__).resolve().parents[1]/'build'/'matching_session')

class FakeProducer:
    def __init__(self, should_fail=False):
        self.payloads=[]
        self.should_fail=should_fail
    def produce(self, topic, key, value, on_delivery):
        self.payloads.append((topic,key,json.loads(value)))
        on_delivery(RuntimeError('synthetic broker failure') if self.should_fail else None,None)
    def poll(self, timeout): pass
    def flush(self, timeout): return 0

def test_idempotent_publication_and_failed_ack(tmp_path):
    path=str(tmp_path/'outbox.sqlite3')
    x=Exchange(path,MATCHER)
    x.seed('seller',0,8);x.seed('buyer',2000,0)
    x.place('seller','s','sell',100,3)
    x.place('buyer','b','buy',101,3)
    outbox=Outbox(path)
    expected=len(x.state()['events'])
    fail=FakeProducer(True)
    with pytest.raises(RuntimeError):outbox.run_once(fail)
    assert len(outbox.pending())==expected
    ok=FakeProducer()
    assert outbox.run_once(ok)==expected
    assert outbox.run_once(ok)==0
    assert len(ok.payloads)==expected
    assert [p[2]['event_id'] for p in ok.payloads]==[e['stable_id'] for e in x.state()['events']]
    assert any(p[2]['kind']=='FillSettled' for p in ok.payloads)
    assert all(p[1]==b'SIM-USD' for p in ok.payloads)
    assert Outbox(path).pending()==[]
