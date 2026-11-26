"""Live local-only TradeLoop API; deliberately unauthenticated simulation."""
import asyncio
import os
import time
from fastapi import FastAPI, HTTPException, WebSocket
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field
from typing import Literal
from .core import Exchange, TradingError
from prometheus_client import Counter, Histogram, Gauge, generate_latest, CONTENT_TYPE_LATEST
from fastapi.responses import Response

ORDERS = Counter("tradeloop_demo_orders_submitted_total", "Submitted demo orders")
REJECTED = Counter("tradeloop_demo_orders_rejected_total", "Rejected demo orders")
FILLS = Counter("tradeloop_demo_fills_settled_total", "Demo fills settled")
ORDER_LATENCY = Histogram("tradeloop_demo_order_processing_seconds", "Whole local simulation order request processing time", buckets=(.0005,.001,.002,.005,.01,.02,.05,.1,.25,.5,1,2,5,10))
OPEN_ORDERS = Gauge("tradeloop_demo_open_orders", "Currently resting demo orders")
OUTBOX_EVENTS = Gauge("tradeloop_demo_outbox_events", "Committed local outbox events")

class AccountCreate(BaseModel):
    account: str = Field(pattern=r'^[A-Za-z0-9]{1,32}$')
    cash: int = Field(ge=0,lt=2**54)
    inventory: int = Field(ge=0,lt=2**54)
class PlaceOrder(BaseModel):
    account: str
    request_key: str = Field(min_length=1,max_length=100)
    side: Literal['buy','sell']
    price: int = Field(gt=0)
    quantity: int = Field(gt=0)

def create_app(db_path=None, matcher=None):
    app=FastAPI(title='TradeLoop — Fictional Trading Demo',version='0.5.0')
    exchange=Exchange(db_path or os.getenv('TRADELOOP_DB','tradeloop-demo.sqlite3'),matcher)
    app.state.exchange=exchange
    def invoke(fn,*args):
        try: return fn(*args)
        except TradingError as exc: raise HTTPException(status_code=exc.status,detail=str(exc)) from exc

    @app.get('/api/health')
    def health(): return {'status':'ok','mode':'simulation-only','matching_engine':'C++17','settlement':'sqlite-demo','authenticated':False}
    @app.post('/api/accounts',status_code=201)
    def account(x:AccountCreate): return invoke(exchange.seed,x.account,x.cash,x.inventory)
    @app.post('/api/orders',status_code=201)
    def order(x:PlaceOrder):
        started=time.perf_counter()
        try:
            result=invoke(exchange.place,x.account,x.request_key,x.side,x.price,x.quantity)
            ORDERS.inc()
            FILLS.inc(len(result['fills']))
            return result
        except HTTPException:
            REJECTED.inc()
            raise
        finally:
            ORDER_LATENCY.observe(time.perf_counter()-started)
    @app.post('/api/orders/{order_id}/cancel')
    def cancel(order_id:int, account:str): return invoke(exchange.cancel,account,order_id)
    @app.post('/api/demo/chaos-audit')
    def chaos_audit():
        from .chaos_audit import run_isolated
        return run_isolated(exchange.binary,3)
    @app.get('/api/invariant-audit')
    def invariant_audit():
        from .invariants import audit
        return audit(exchange)

    @app.get('/api/replay-audit')
    def replay_audit(): return invoke(exchange.replay_audit)
    @app.get('/metrics')
    def metrics():
        snapshot=exchange.state()
        OPEN_ORDERS.set(sum(o['status']=='open' for o in snapshot['orders']))
        OUTBOX_EVENTS.set(len(snapshot['events']))
        return Response(generate_latest(),media_type=CONTENT_TYPE_LATEST)
    @app.get('/api/state')
    def state(): return invoke(exchange.state)
    @app.websocket('/ws/state')
    async def websocket(ws:WebSocket):
        await ws.accept()
        previous=None
        try:
            while True:
                current=exchange.state()
                if current['state_hash']!=previous:
                    await ws.send_json(current)
                    previous=current['state_hash']
                await asyncio.sleep(0.35)
        except Exception:
            await ws.close()
    @app.get('/')
    def index():
        from pathlib import Path
        index=Path(__file__).resolve().parent.parent/'frontend'/'dist'/'index.html'
        if index.exists(): return HTMLResponse(index.read_text())
        return {'message':'TradeLoop simulation API; build React frontend in frontend/, then see /docs'}
    from fastapi.staticfiles import StaticFiles
    from pathlib import Path
    dist=Path(__file__).resolve().parent.parent/'frontend'/'dist'
    if dist.exists(): app.mount('/assets',StaticFiles(directory=str(dist/'assets')),name='assets')
    return app

# Startup for local development: compiled matcher must exist.
app=create_app()
