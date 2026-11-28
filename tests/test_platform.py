from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from fastapi.testclient import TestClient
from exchangeapp.core import Exchange,TradingError
from exchangeapp.api import create_app

MATCHER=str(Path(__file__).resolve().parents[1]/'build'/'bounded_matching_session')

def make(tmp_path): return Exchange(str(tmp_path/'full.sqlite3'), MATCHER)

def test_cross_account_trade_settlement_and_replay(tmp_path):
    x=make(tmp_path)
    x.seed('seller',0,20)
    x.seed('buyer',10000,0)
    sell=x.place('seller','s1','sell',100,7)
    assert sell['order']['remaining']==7
    buy=x.place('buyer','b1','buy',105,4)
    assert len(buy['fills'])==1
    assert buy['fills'][0]['price']==100
    assert buy['fills'][0]['quantity']==4
    assert x.place('buyer','b1','buy',105,4)['replayed']
    state=x.state()
    buyer=next(a for a in state['accounts'] if a['id']=='buyer')
    seller=next(a for a in state['accounts'] if a['id']=='seller')
    assert buyer['cash']==9600 and buyer['inventory']==4 and buyer['cash_locked']==0
    assert seller['cash']==400 and seller['inventory']==16 and seller['inventory_locked']==3
    assert len(state['ledger'])==4
    assert len(state['fills'])==1
    assert state['state_hash']==make(tmp_path).state()['state_hash']
    assert x.cancel('seller',sell['order']['id'])['canceled']
    assert x.cancel('seller',sell['order']['id'])['replayed']
    assert x.state()['accounts'][1]['inventory_locked']==0
    assert make(tmp_path).state()['state_hash']==x.state()['state_hash']


def test_no_overspend_no_self_trade_and_concurrent(tmp_path):
    x=make(tmp_path); x.seed('alpha',1000,10)
    x.place('alpha','a','sell',100,5)
    try:
        x.place('alpha','cross','buy',101,1)
        assert False
    except TradingError as e: assert 'self-trade' in str(e)
    def attempt(i):
        try:
            return x.place('alpha',str(i),'sell',100,1)
        except TradingError:return None
    with ThreadPoolExecutor(max_workers=8) as pool:
        successes=list(pool.map(attempt,range(15)))
    assert sum(v is not None for v in successes)==5
    assert x.state()['accounts'][0]['inventory_locked']==10
    assert not x.state()['fills']


def test_http_and_journal_reconciliation(tmp_path):
    app=create_app(str(tmp_path/'http.sqlite3'),MATCHER)
    with TestClient(app) as c:
        assert c.post('/api/accounts',json={'account':'alice','cash':5000,'inventory':0}).status_code==201
        assert c.post('/api/accounts',json={'account':'bob','cash':0,'inventory':10}).status_code==201
        assert c.post('/api/orders',json={'account':'bob','request_key':'s','side':'sell','price':95,'quantity':3}).status_code==201
        buy=c.post('/api/orders',json={'account':'alice','request_key':'b','side':'buy','price':100,'quantity':3})
        assert buy.status_code==201, buy.text
        assert buy.json()['fills'][0]['price']==95
        assert c.get('/api/state').json()['state_hash']==app.state.exchange.state()['state_hash']
        assert c.get('/api/health').json()['mode']=='simulation-only'


def test_atomic_rollback_after_injected_failure_and_replay_audit(tmp_path):
    x=make(tmp_path)
    x.seed('b',3000,0)
    x.seed('s',0,10)
    x.place('s','s1','sell',100,4)
    original=x.state()['state_hash']
    x.inject_failure='before_commit'
    try:
        x.place('b','b1','buy',102,2)
        assert False,'expected injected failure'
    except TradingError as e:
        assert e.status==503
    del x.inject_failure
    assert x.state()['state_hash']==original
    assert not x.state()['fills']
    result=x.place('b','b1','buy',102,2)
    assert len(result['fills'])==1
    assert x.replay_audit()['ok'] is True
    assert x.replay_audit()['commands']==2
    with TestClient(create_app(str(tmp_path/'full.sqlite3'),MATCHER)) as client:
        assert 'tradeloop_demo_fills_settled_total' in client.get('/metrics').text
        assert client.get('/api/replay-audit').json()['ok']


def test_multiple_replay_runs_and_market_conservation(tmp_path):
    x=make(tmp_path)
    for i in range(3):
        x.seed(f'B{i}',10000,0)
        x.seed(f'S{i}',0,100)
    for i in range(12):
        x.place(f'S{i%3}',f's{i}','sell',95+i%3,2)
        x.place(f'B{i%3}',f'b{i}','buy',98,2)
    s=x.state()
    assert len(s['fills'])==12
    assert len(s['ledger'])==48
    assert sum(a['cash'] for a in s['accounts'])==30000
    assert sum(a['inventory'] for a in s['accounts'])==300
    baseline=x.replay_audit()['replay_hash']
    assert all(x.replay_audit()['replay_hash']==baseline for _ in range(10))
    assert baseline==s['state_hash']
    assert len({e['stable_id'] for e in s['events']})==len(s['events'])


def test_real_process_sigkill_before_commit_no_imbalanced_ledger(tmp_path):
    import subprocess
    import sys
    x=make(tmp_path)
    x.seed('buyer',10000,0)
    x.seed('seller',0,10)
    x.place('seller','s1','sell',100,3)
    baseline=x.state()['state_hash']
    for n in range(3):
        child=subprocess.run([sys.executable,'-m','exchangeapp.chaos_kill',x.path,MATCHER,'buyer',f'chaos{n}'])
        assert child.returncode == -9,child.returncode
        assert x.state()['state_hash']==baseline
        assert x.state()['fills']==[]
    good=x.place('buyer','chaos0','buy',102,2)
    assert len(good['fills'])==1
    assert x.replay_audit()['ok']


def test_isolated_chaos_api_and_original_state_unchanged(tmp_path):
    app=create_app(str(tmp_path/'actual.sqlite3'),MATCHER)
    with TestClient(app) as client:
        before=client.get('/api/state').json()['state_hash']
        result=client.post('/api/demo/chaos-audit')
        assert result.status_code==200,result.text
        assert result.json()['faults_injected']==3
        assert result.json()['all_precommit_rollbacks_clean']
        assert result.json()['replay_hash_equal']
        assert client.get('/api/state').json()['state_hash']==before
