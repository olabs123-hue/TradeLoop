"""Real local API tests for isolated books, per-symbol collars and ledgers."""
import json

import pytest
from fastapi.testclient import TestClient

from exchangeapp.api_symbols import create_symbols_app
from exchangeapp.symbol_sessions import parse_symbol_bands, IsolatedSymbolSessions


def test_two_symbol_books_never_cross_match_or_share_accounting(tmp_path,monkeypatch):
    monkeypatch.delenv("TRADELOOP_DEMO_TOKEN",raising=False)
    app = create_symbols_app(tmp_path,{"ALFA":(90,110),"BETA":(190,210)})
    with TestClient(app) as api:
        for symbol in ("ALFA","BETA"):
            assert api.post(f"/api/markets/{symbol}/accounts",
                json={"account":"seller","cash":0,"inventory":20}).status_code == 201
            assert api.post(f"/api/markets/{symbol}/accounts",
                json={"account":"buyer","cash":10000,"inventory":0}).status_code == 201
        a=api.post("/api/markets/ALFA/orders",json={
            "account":"seller","request_key":"a","side":"sell",
            "price":100,"quantity":3})
        assert a.status_code == 201
        b=api.post("/api/markets/BETA/orders",json={
            "account":"buyer","request_key":"b","side":"buy",
            "price":200,"quantity":2})
        assert b.status_code == 201
        assert b.json()["fills"] == []
        assert a.json()["order"]["id"] == b.json()["order"]["id"] == 1
        alpha=api.app.state.symbol_sessions.exchange("ALFA")
        beta=api.app.state.symbol_sessions.exchange("BETA")
        assert not alpha.state()["fills"] and not beta.state()["fills"]
        assert not alpha.state()["ledger"] and not beta.state()["ledger"]

        c=api.post("/api/markets/ALFA/orders",json={
            "account":"buyer","request_key":"a-buy","side":"buy",
            "price":100,"quantity":2})
        assert c.status_code == 201
        assert len(c.json()["fills"]) == 1
        assert alpha.state()["ledger"]
        assert beta.state()["ledger"] == []
        assert api.get("/api/markets/ALFA/replay-audit").json()["ok"]
        assert api.get("/api/markets/BETA/replay-audit").json()["ok"]
        assert api.get("/api/markets/ALFA/invariant-audit").json()["ok"]
        assert api.get("/api/markets/BETA/invariant-audit").json()["ok"]

        prior=beta.state()["state_hash"]
        bad=api.post("/api/markets/BETA/orders",json={
            "account":"seller","request_key":"bad","side":"sell",
            "price":100,"quantity":1})
        assert bad.status_code==422
        assert bad.json()["detail"]=="price outside band"
        assert prior==beta.state()["state_hash"]
        assert api.post("/api/markets/UNKNOWN/orders",json={
            "account":"buyer","request_key":"b","side":"buy",
            "price":100,"quantity":1}).status_code==404


def test_restart_rejects_symbol_band_reinterpretation(tmp_path):
    IsolatedSymbolSessions(tmp_path,{"ALFA":(100,105)})
    with pytest.raises(RuntimeError,match="session price band"):
        IsolatedSymbolSessions(tmp_path,{"ALFA":(101,105)})


@pytest.mark.parametrize("raw",[
    "not json", "{}", '[]',
    '{"ALFA":[1,4097]}','{"../B":[1,2]}',
    '{"ALFA":[10,5]}','{"ALFA":[true,2]}',
])
def test_reject_invalid_symbol_mapping(raw):
    with pytest.raises(ValueError):
        parse_symbol_bands(raw)


def test_reference_plus_minus_radius_per_symbol():
    assert parse_symbol_bands(
        '{"ALFA":{"reference_tick":100,"radius_ticks":10},'
        '"BETA":{"reference_tick":200,"radius_ticks":10}}'
    ) == {"ALFA":(90,110),"BETA":(190,210)}
    with pytest.raises(ValueError, match="price band"):
        parse_symbol_bands('{"ALFA":{"reference_tick":100,"radius_ticks":2100}}')
    with pytest.raises(ValueError):
        parse_symbol_bands('{"ALFA":{"reference_tick":100,"radius_ticks":true}}')


def test_parse_valid_two_symbols():
    assert parse_symbol_bands('{"ALFA":[90,110],"BETA":[190,210]}')=={
        "ALFA":(90,110),"BETA":(190,210)}


def test_no_public_multisymbol_mode(tmp_path,monkeypatch):
    monkeypatch.setenv("TRADELOOP_PUBLIC_DEPLOYMENT","true")
    with pytest.raises(RuntimeError,match="public"):
        create_symbols_app(tmp_path,{"ALFA":(1,10)})


def test_multi_symbol_demo_token(tmp_path,monkeypatch):
    monkeypatch.setenv("TRADELOOP_DEMO_TOKEN","unit-test-not-production-shared-demo-key")
    app=create_symbols_app(tmp_path,{"ALFA":(95,105)})
    with TestClient(app) as api:
        assert api.get("/api/symbols").status_code==401
        assert api.get("/api/symbols",headers={
            "Authorization":"Bearer unit-test-not-production-shared-demo-key"
        }).status_code==200
