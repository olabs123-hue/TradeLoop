"""Persistent reservation invariants, idempotency, concurrency, and HTTP contract."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from fastapi.testclient import TestClient

from gateway.api import create_app
from gateway.risk import RiskStore, RiskError


def test_reservations_concurrency_and_restarts(tmp_path: Path):
    path = str(tmp_path / 'risk.sqlite3')
    risk = RiskStore(path)
    risk.seed_demo_account('buyer', 1_000, 0)
    risk.seed_demo_account('seller', 0, 12)
    assert risk.reserve('buyer', 'buy1', 'r1', 'buy', 100, 6)['reserved'] == 600
    assert risk.reserve('buyer', 'buy1', 'r1', 'buy', 100, 6)['replayed'] is True
    try:
        risk.reserve('buyer', 'buy1', 'r1', 'buy', 100, 8)
        assert False, 'idempotency mutation must reject'
    except RiskError:
        pass
    try:
        risk.reserve('buyer', 'buy2', 'r2', 'buy', 100, 5)
        assert False, 'overspend must reject'
    except RiskError:
        pass
    # Multiple concurrent requests serialize through SQLite BEGIN IMMEDIATE.
    def attempt(i):
        try:
            return risk.reserve('seller', f's{i}', f'k{i}', 'sell', 100, 1)
        except RiskError:
            return None
    with ThreadPoolExecutor(max_workers=16) as pool:
        result = list(pool.map(attempt, range(40)))
    assert sum(x is not None for x in result) == 12
    assert risk.account('seller')['inventory_reserved'] == 12
    assert risk.account('buyer')['cash_reserved'] == 600
    restarted = RiskStore(path)
    assert restarted.account('buyer')['cash_reserved'] == 600
    assert restarted.cancel('buyer', 'buy1')['replayed'] is False
    assert restarted.cancel('buyer', 'buy1')['replayed'] is True
    assert restarted.account('buyer')['cash_reserved'] == 0
    assert restarted.reserve('buyer', 'buy3', 'r3', 'buy', 100, 10)['reserved'] == 1000


def test_http_and_edge_cases(tmp_path: Path):
    with TestClient(create_app(str(tmp_path / 'api.sqlite3'))) as client:
        assert client.get('/health').json()['matcher_connected'] is False
        assert client.post('/demo/accounts', json={'account': 'a', 'cash': 100, 'inventory': 3}).status_code == 201
        order = {'account': 'a', 'order_id': '1', 'request_id': 'req-1', 'side': 'buy', 'price': 10, 'quantity': 8}
        assert client.post('/orders/reserve', json=order).status_code == 201
        assert client.post('/orders/reserve', json=order).json()['replayed'] is True
        assert client.post('/orders/reserve', json={**order, 'price': 11}).status_code == 409
        assert client.post('/orders/reserve', json={**order, 'order_id': '2', 'request_id': 'req-2', 'quantity': 3}).status_code == 409
        assert client.post('/orders/reserve', json={**order, 'order_id': 'huge', 'request_id': 'huge', 'price': 2**62}).status_code == 422
        assert client.post('/orders/reserve', json={**order, 'kind': 'market'}).status_code == 422
        assert client.post('/orders/1/cancel', params={'account': 'a'}).status_code == 200
        assert client.get('/demo/accounts/a').json()['cash_reserved'] == 0
        assert client.post('/orders/reserve', json={**order, 'order_id': '3', 'request_id': 'req-3', 'quantity': 10}).status_code == 201
