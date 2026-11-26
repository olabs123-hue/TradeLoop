"""Local individual session enforcement and no cross-account API exposure."""
import os
from pathlib import Path
from fastapi.testclient import TestClient
import pytest
from exchangeapp.api import create_app

MATCHER=str(Path(__file__).resolve().parents[1]/'build'/'matching_session')

def test_multiuser_session_and_account_authorization(tmp_path,monkeypatch):
    monkeypatch.setenv('TRADELOOP_AUTH_DB',str(tmp_path/'users.sqlite3'))
    monkeypatch.delenv('TRADELOOP_DEMO_TOKEN',raising=False)
    app=create_app(str(tmp_path/'exchange.sqlite3'),MATCHER)
    with TestClient(app) as c:
        assert c.get('/api/state').status_code==401
        assert c.post('/api/accounts',json={'account':'a','cash':10,'inventory':10}).status_code==403
        assert c.get('/metrics').status_code==403
        assert c.post('/api/auth/register',json={'username':'Alice','password':'CorrectHorseBattery123!'}).status_code==201
        assert c.post('/api/auth/register',json={'username':'Bob','password':'AnotherStrongPassword123!'}).status_code==201
        assert c.post('/api/auth/register',json={'username':'Alice','password':'CorrectHorseBattery123!'}).status_code==409
        assert c.post('/api/auth/login',json={'username':'Alice','password':'wrong'}).status_code==401
        a=c.post('/api/auth/login',json={'username':'Alice','password':'CorrectHorseBattery123!'}).json()
        b=c.post('/api/auth/login',json={'username':'Bob','password':'AnotherStrongPassword123!'}).json()
        assert a['account']!=b['account']
        ha={'Authorization':'Bearer '+a['access_token']}
        hb={'Authorization':'Bearer '+b['access_token']}
        # Accounts are initialized with fixed simulated funds only.
        assert c.post('/api/orders',json={'account':b['account'],'request_key':'attack','side':'sell','price':100,'quantity':1},headers=ha).status_code==403
        assert c.post('/api/orders',json={'account':b['account'],'request_key':'sell','side':'sell','price':100,'quantity':2},headers=hb).status_code==201
        assert c.post('/api/orders',json={'account':a['account'],'request_key':'buy','side':'buy','price':100,'quantity':1},headers=ha).status_code==201
        sa=c.get('/api/state',headers=ha).json()
        sb=c.get('/api/state',headers=hb).json()
        assert len(sa['accounts'])==1 and sa['accounts'][0]['id']==a['account']
        assert len(sb['accounts'])==1 and sb['accounts'][0]['id']==b['account']
        assert all(o['account']==a['account'] for o in sa['orders'])
        assert sa['events']==[] and sa['ledger']==[]
        assert c.get('/api/replay-audit',headers=ha).status_code==403
        assert c.post('/api/orders/1/cancel',params={'account':b['account']},headers=ha).status_code==403
        assert c.post('/api/auth/logout',headers=ha).status_code==200
        assert c.get('/api/state',headers=ha).status_code==401
        assert c.get('/api/state',headers=hb).status_code==200
        with pytest.raises(Exception):
            with c.websocket_connect('/ws/state') as ws:
                ws.receive_json()
        with c.websocket_connect('/ws/state',subprotocols=['tradeloop','tradeloop-user.'+b['access_token']]) as ws:
            snapshot=ws.receive_json()
            assert len(snapshot['accounts'])==1
            assert snapshot['accounts'][0]['id']==b['account']
            assert snapshot['ledger']==[] and snapshot['events']==[]
            assert all(x['account']==b['account'] for x in snapshot['orders'])
            assert c.post('/api/auth/logout',headers=hb).status_code==200
            from starlette.websockets import WebSocketDisconnect
            with pytest.raises(WebSocketDisconnect) as disconnected:
                ws.receive_json()
            assert disconnected.value.code==1008

def test_auth_is_opt_in(tmp_path,monkeypatch):
    monkeypatch.delenv('TRADELOOP_AUTH_DB',raising=False)
    with TestClient(create_app(str(tmp_path/'demo.sqlite3'),MATCHER)) as c:
        assert c.get('/api/state').status_code==200
        assert c.post('/api/auth/register',json={'username':'User','password':'longlongpassword'}).status_code==404


def test_login_throttling_and_session_expiry(tmp_path,monkeypatch):
    import sqlite3
    monkeypatch.setenv('TRADELOOP_AUTH_DB',str(tmp_path/'identity.sqlite3'))
    monkeypatch.delenv('TRADELOOP_DEMO_TOKEN',raising=False)
    with TestClient(create_app(str(tmp_path/'trade.sqlite3'),MATCHER)) as c:
        assert c.post('/api/auth/register',json={'username':'ThrottledUser','password':'StrongEnoughPassword123!'}).status_code==201
        for i in range(4):
            assert c.post('/api/auth/login',json={'username':'ThrottledUser','password':'bad'}).status_code==401
        assert c.post('/api/auth/login',json={'username':'ThrottledUser','password':'bad'}).status_code==429
        assert c.post('/api/auth/login',json={'username':'ThrottledUser','password':'StrongEnoughPassword123!'}).status_code==429
        with sqlite3.connect(str(tmp_path/'identity.sqlite3')) as db:
            db.execute('UPDATE login_attempts SET locked_until=0 WHERE username=?',('ThrottledUser',))
        response=c.post('/api/auth/login',json={'username':'ThrottledUser','password':'StrongEnoughPassword123!'})
        assert response.status_code==200,response.text
        token=response.json()['access_token']
        headers={'Authorization':'Bearer '+token}
        assert c.get('/api/auth/me',headers=headers).status_code==200
        with sqlite3.connect(str(tmp_path/'identity.sqlite3')) as db:
            db.execute('UPDATE sessions SET expires_at=1')
        assert c.get('/api/state',headers=headers).status_code==401
