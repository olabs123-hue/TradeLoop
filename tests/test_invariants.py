"""Checks complete fill postings, account state, locked reserves and event outbox."""
import sqlite3
from pathlib import Path
from fastapi.testclient import TestClient
from exchangeapp.api import create_app
from exchangeapp.core import Exchange
from exchangeapp.invariants import audit

MATCHER = str(Path(__file__).resolve().parents[1] / 'build' / 'matching_session')

def create_trade(tmp_path):
    exchange = Exchange(str(tmp_path / 'audit.sqlite3'), MATCHER)
    exchange.seed('buyer', 5000, 0)
    exchange.seed('seller', 0, 20)
    exchange.place('seller', 'sell1', 'sell', 100, 8)
    exchange.place('buyer', 'buy1', 'buy', 105, 3)
    return exchange

def test_valid_trade_and_read_only_endpoint(tmp_path):
    exchange = create_trade(tmp_path)
    report = audit(exchange)
    assert report['ok'], report
    assert report['fills_checked'] == 1
    assert report['ledger_entries_checked'] == 4
    with TestClient(create_app(exchange.path, MATCHER)) as client:
        assert client.get('/api/invariant-audit').json()['ok']

def test_detect_balanced_but_wrong_ledger(tmp_path):
    exchange = create_trade(tmp_path)
    with sqlite3.connect(exchange.path) as db:
        db.execute("UPDATE ledger SET delta=delta+1 WHERE asset='CASH' AND delta>0")
        db.execute("UPDATE ledger SET delta=delta-1 WHERE asset='CASH' AND delta<0")
    report = audit(exchange)
    assert not report['ok']
    assert any('ledger entry mismatch' in error for error in report['errors'])

def test_detect_bad_reservation(tmp_path):
    exchange = create_trade(tmp_path)
    with sqlite3.connect(exchange.path) as db:
        db.execute("UPDATE accounts SET inventory_locked=0 WHERE id='seller'")
    assert any('inventory reservation mismatch' in error for error in audit(exchange)['errors'])

def test_detect_missing_outbox_event(tmp_path):
    exchange = create_trade(tmp_path)
    with sqlite3.connect(exchange.path) as db:
        db.execute("DELETE FROM events WHERE stable_id LIKE 'fill:%'")
    assert any('outbox' in error for error in audit(exchange)['errors'])
