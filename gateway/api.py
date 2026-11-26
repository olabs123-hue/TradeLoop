"""Local-only simulation gateway; not authenticated or connected to matching."""
from __future__ import annotations

import os
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
from typing import Literal

from .risk import RiskError, RiskStore

class DemoAccount(BaseModel):
    account: str = Field(min_length=1, max_length=60, pattern=r'^[A-Za-z0-9_-]+$')
    cash: int = Field(ge=0, lt=2**62)
    inventory: int = Field(ge=0, lt=2**62)

class PlaceLimit(BaseModel):
    account: str = Field(min_length=1)
    order_id: str = Field(min_length=1)
    request_id: str = Field(min_length=1)
    side: Literal['buy', 'sell']
    kind: Literal['limit'] = 'limit'
    price: int = Field(gt=0)
    quantity: int = Field(gt=0)


def create_app(db_path: str | None = None) -> FastAPI:
    store = RiskStore(db_path or os.environ.get('TRADELOOP_GATEWAY_DB', 'tradeloop-risk.sqlite3'))
    app = FastAPI(title='TradeLoop local simulation risk gateway', version='0.3.0')
    app.state.store = store

    def safe(call, *args, **kwargs):
        try:
            return call(*args, **kwargs)
        except RiskError as e:
            raise HTTPException(status_code=e.status, detail=str(e)) from e

    @app.get('/health')
    def health():
        return {'status': 'ok', 'simulation_only': True, 'matcher_connected': False}

    @app.post('/demo/accounts', status_code=201)
    def demo_account(body: DemoAccount):
        safe(store.seed_demo_account, body.account, body.cash, body.inventory)
        return safe(store.account, body.account)

    @app.get('/demo/accounts/{account}')
    def account(account: str):
        return safe(store.account, account)

    @app.post('/orders/reserve', status_code=201)
    def reserve(body: PlaceLimit):
        return safe(store.reserve, body.account, body.order_id, body.request_id,
                    body.side, body.price, body.quantity)

    @app.post('/orders/{order_id}/cancel')
    def cancel(order_id: str, account: str):
        return safe(store.cancel, account, order_id)

    return app

app = create_app()
