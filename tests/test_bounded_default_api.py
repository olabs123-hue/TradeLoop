"""Default bounded matcher acceptance via real FastAPI + SQLite transaction."""
from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from exchangeapp.api import create_app
from exchangeapp.core import Exchange, TradingError
from exchangeapp.price_bands import configured_band

ROOT = Path(__file__).resolve().parents[1]
BOUNDED = ROOT / "build" / "bounded_matching_session"
LEGACY = ROOT / "build" / "matching_session"


def client(tmp_path):
    return TestClient(create_app(str(tmp_path / "bounded-default.sqlite3")))


def test_default_executable_is_bounded_and_legacy_is_explicit_fallback(tmp_path, monkeypatch):
    monkeypatch.delenv("TRADELOOP_MATCHER", raising=False)
    x = Exchange(str(tmp_path / "default.sqlite3"))
    assert Path(x.binary).name == "bounded_matching_session"
    assert x.bounded_default
    y = Exchange(str(tmp_path / "legacy.sqlite3"), str(LEGACY))
    assert not y.bounded_default


def test_legacy_fallback_cannot_reopen_existing_bounded_session(tmp_path):
    path = str(tmp_path / "bound.sqlite3")
    Exchange(path, str(BOUNDED))
    with pytest.raises(RuntimeError, match="legacy matcher cannot reopen"):
        Exchange(path, str(LEGACY))


def test_http_price_band_preflight_and_atomicity(tmp_path, monkeypatch):
    monkeypatch.delenv("TRADELOOP_MATCHER", raising=False)
    monkeypatch.setenv("TRADELOOP_PRICE_LOW", "95")
    monkeypatch.setenv("TRADELOOP_PRICE_HIGH", "105")
    with client(tmp_path) as api:
        buyer = {"account":"buyer","cash":10000,"inventory":0}
        assert api.post("/api/accounts",json=buyer).status_code == 201
        x = api.app.state.exchange
        baseline = x.state()["state_hash"]
        request = dict(account="buyer", request_key="bad", side="buy",price=106,quantity=1)
        rejected = api.post("/api/orders",json=request)
        assert rejected.status_code == 422
        assert rejected.json()["detail"] == "price outside band"
        assert x.state()["state_hash"] == baseline
        assert api.post("/api/orders",json={**request,"price":105}).status_code == 201
        assert x.replay_audit()["ok"]


def test_existing_session_cannot_change_collar(tmp_path, monkeypatch):
    monkeypatch.setenv("TRADELOOP_PRICE_LOW", "90")
    monkeypatch.setenv("TRADELOOP_PRICE_HIGH", "110")
    path = str(tmp_path / "frozen.sqlite3")
    a = Exchange(path)
    a.seed("seller",0,5)
    a.place("seller","rest","sell",100,1)
    monkeypatch.setenv("TRADELOOP_PRICE_LOW","91")
    with pytest.raises(RuntimeError, match="session price band"):
        Exchange(path)


def test_http_resting_capacity_rejection_rolls_back(tmp_path, monkeypatch):
    monkeypatch.delenv("TRADELOOP_MATCHER", raising=False)
    monkeypatch.setenv("TRADELOOP_TEST_REDUCED_CAPACITY", "1")
    monkeypatch.setenv("TRADELOOP_TEST_RESTING_SLOTS", "2")
    monkeypatch.delenv("TRADELOOP_TEST_TRADE_BUFFER", raising=False)
    with client(tmp_path) as api:
        assert api.post("/api/accounts",json={
            "account":"seller","cash":0,"inventory":10}).status_code == 201
        for key, price in (("one",100),("two",101)):
            assert api.post("/api/orders",json={
                "account":"seller","request_key":key,"side":"sell",
                "price":price,"quantity":1}).status_code == 201
        x = api.app.state.exchange
        before = x.state()["state_hash"]
        rejection = api.post("/api/orders",json={
            "account":"seller","request_key":"three","side":"sell",
            "price":102,"quantity":1})
        assert rejection.status_code == 409
        assert rejection.json()["detail"] == "resting capacity reached"
        assert x.state()["state_hash"] == before
        assert x.replay_audit()["ok"]


def test_http_trade_buffer_rejection_rolls_back(tmp_path, monkeypatch):
    monkeypatch.delenv("TRADELOOP_MATCHER", raising=False)
    monkeypatch.setenv("TRADELOOP_TEST_REDUCED_CAPACITY", "1")
    monkeypatch.setenv("TRADELOOP_TEST_RESTING_SLOTS", "2")
    monkeypatch.setenv("TRADELOOP_TEST_TRADE_BUFFER", "1")
    with client(tmp_path) as api:
        assert api.post("/api/accounts",json={
            "account":"seller","cash":0,"inventory":10}).status_code == 201
        x = api.app.state.exchange
        before = x.state()["state_hash"]
        rejected = api.post("/api/orders",json={
            "account":"seller","request_key":"first","side":"sell",
            "price":100,"quantity":1})
        assert rejected.status_code == 409
        assert rejected.json()["detail"] == "trade buffer capacity too small"
        assert x.state()["state_hash"] == before


def test_sparse_external_id_is_valid_in_bounded_session(tmp_path):
    x = Exchange(str(tmp_path / "range.sqlite3"), str(BOUNDED))
    with x.tx() as db:
        response = x.matcher(db,{
            "kind":"N","order_id":2**54+5,
            "side":"B","price":100,"quantity":1
        })
    assert response["accepted"] is True


def test_cli_large_unique_ids_and_duplicate_rejection():
    huge = 2**54+7
    command = f"N {huge} S 100 1\nN {huge} B 100 1\n"
    p = subprocess.run([str(BOUNDED)],input=command,text=True,capture_output=True,
                       timeout=8,check=True)
    results = [json.loads(s) for s in p.stdout.splitlines()]
    assert results[0]["accepted"] is True
    assert results[1]["accepted"] is False
    assert results[1]["reason"] == "duplicate order ID"


@pytest.mark.parametrize("low,high",[(0,1),(1,4097),(20,10),("garbage","30")])
def test_invalid_collar_fails_at_startup(monkeypatch,tmp_path,low,high):
    monkeypatch.setenv("TRADELOOP_PRICE_LOW",str(low))
    monkeypatch.setenv("TRADELOOP_PRICE_HIGH",str(high))
    with pytest.raises(ValueError,match="band"):
        Exchange(str(tmp_path / "bad.sqlite3"))
