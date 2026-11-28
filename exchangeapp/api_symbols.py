"""Opt-in LOCAL multi-symbol API with separate matching/settlement per symbol.

Start via: uvicorn exchangeapp.api_symbols:make_app --factory
Requires TRADELOOP_SYMBOL_BANDS JSON and an existing private
TRADELOOP_MULTI_ROOT folder. It is not the public exchange or shared wallet.
"""
from __future__ import annotations

import hmac
import os
from pathlib import Path
from typing import Literal

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from .core import TradingError
from .symbol_sessions import IsolatedSymbolSessions, parse_symbol_bands


class Account(BaseModel):
    account: str = Field(pattern=r"^[A-Za-z0-9]{1,32}$")
    cash: int = Field(ge=0, lt=2**54)
    inventory: int = Field(ge=0, lt=2**54)


class Order(BaseModel):
    account: str
    request_key: str = Field(min_length=1,max_length=100)
    side: Literal["buy","sell"]
    price: int = Field(gt=0)
    quantity: int = Field(gt=0)


def create_symbols_app(root: str | Path, bands: dict[str,tuple[int,int]],
                       matcher: str | None = None):
    if os.getenv("TRADELOOP_PUBLIC_DEPLOYMENT","").lower() in ("1","true","yes","on"):
        raise RuntimeError("public deployment of multi-symbol simulator is prohibited")
    registry=IsolatedSymbolSessions(root, bands, matcher)
    app=FastAPI(title="TradeLoop — Isolated Fictional Symbol Sessions",
                version="0.1.0")
    app.state.symbol_sessions=registry
    key=os.getenv("TRADELOOP_DEMO_TOKEN","")

    @app.middleware("http")
    async def deny_external_and_check_key(request: Request, call_next):
        # A reverse proxy may rewrite Host. We cannot prove listener binding
        # from Host headers; run Uvicorn with --host 127.0.0.1 only.
        if key:
            if not hmac.compare_digest(request.headers.get("authorization",""),
                                       "Bearer "+key):
                return JSONResponse({"detail":"Demo token required"},status_code=401)
        return await call_next(request)

    def market(symbol):
        try:
            return registry.exchange(symbol)
        except (ValueError,KeyError) as exc:
            raise HTTPException(status_code=404,detail="unknown symbol") from exc

    def invoke(fn,*args):
        try:
            return fn(*args)
        except TradingError as exc:
            raise HTTPException(status_code=exc.status, detail=str(exc)) from exc

    @app.get("/api/symbols")
    def symbols():
        return registry.status()

    @app.post("/api/markets/{symbol}/accounts",status_code=201)
    def seed(symbol: str, body: Account):
        return invoke(market(symbol).seed,body.account,body.cash,body.inventory)

    @app.post("/api/markets/{symbol}/orders",status_code=201)
    def submit(symbol: str, body: Order):
        return invoke(market(symbol).place,body.account,body.request_key,
                      body.side,body.price,body.quantity)

    @app.post("/api/markets/{symbol}/orders/{order_id}/cancel")
    def cancel(symbol: str, order_id: int, account: str):
        return invoke(market(symbol).cancel,account,order_id)

    @app.get("/api/markets/{symbol}/invariant-audit")
    def audit(symbol: str):
        from .invariants import audit as check
        return check(market(symbol))

    @app.get("/api/markets/{symbol}/replay-audit")
    def replay(symbol: str):
        return invoke(market(symbol).replay_audit)

    return app


def make_app():
    raw=os.getenv("TRADELOOP_SYMBOL_BANDS","")
    root=os.getenv("TRADELOOP_MULTI_ROOT","")
    if not raw or not root:
        raise RuntimeError("local multi-symbol app requires symbol bands and root")
    return create_symbols_app(root,parse_symbol_bands(raw))
