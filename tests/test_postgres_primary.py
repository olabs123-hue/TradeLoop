"""Live PostgreSQL-authoritative matching/settlement regression.

Real database is supplied by integration CI; deliberately not run without it.
"""
import os
from pathlib import Path
import pytest

pytestmark=pytest.mark.skipif(os.environ.get('TRADELOOP_INTEGRATION')!='1',
                             reason='requires live test PostgreSQL')
MATCHER=str(Path(__file__).resolve().parents[1]/'build'/'matching_session')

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
