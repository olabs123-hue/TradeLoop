"""Shared demo key gating for sensitive REST API, metrics and WebSocket."""
from pathlib import Path
from fastapi.testclient import TestClient
import pytest
from exchangeapp.api import create_app

MATCHER = str(Path(__file__).resolve().parents[1] / 'build' / 'matching_session')
KEY = 'tradeLoopTestOnlyKey_1234567890'

def test_authenticated_read_write_and_metrics(tmp_path,monkeypatch):
    monkeypatch.setenv('TRADELOOP_DEMO_TOKEN',KEY)
    with TestClient(create_app(str(tmp_path/'secured.sqlite3'),MATCHER)) as client:
        assert client.get('/api/state').status_code == 401
        assert client.get('/metrics').status_code == 401
        assert client.post('/api/accounts',json={'account':'Alice','cash':1000,'inventory':0}).status_code == 401
        good={'Authorization':'Bearer '+KEY}
        assert client.post('/api/accounts',json={'account':'Alice','cash':1000,'inventory':0},headers=good).status_code == 201
        assert client.get('/api/state',headers=good).status_code == 200
        assert client.get('/api/invariant-audit',headers=good).json()['ok']
        assert client.get('/metrics',headers=good).status_code == 200
        assert client.get('/api/health',headers=good).json()['authenticated'] is True
        with pytest.raises(Exception):
            with client.websocket_connect('/ws/state') as ws:
                ws.receive_json()
        with client.websocket_connect('/ws/state',subprotocols=['tradeloop','tradeloop-auth.'+KEY]) as ws:
            assert ws.receive_json()['accounts'][0]['id']=='Alice'

def test_local_default_keeps_demos_working(tmp_path,monkeypatch):
    monkeypatch.delenv('TRADELOOP_DEMO_TOKEN',raising=False)
    with TestClient(create_app(str(tmp_path/'local.sqlite3'),MATCHER)) as client:
        assert client.get('/api/state').status_code == 200
        assert client.get('/api/health').json()['authenticated'] is False

def test_reject_unsafe_key(tmp_path,monkeypatch):
    monkeypatch.setenv('TRADELOOP_DEMO_TOKEN','short')
    with pytest.raises(RuntimeError):
        create_app(str(tmp_path/'unsafe.sqlite3'),MATCHER)
