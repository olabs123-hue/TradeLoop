"""Live local-only TradeLoop API; deliberately unauthenticated simulation."""
import asyncio
import os
import time
import hmac
import re
import secrets
from fastapi import FastAPI, HTTPException, WebSocket, Request
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field
from typing import Literal
from .core import Exchange, TradingError
from prometheus_client import Counter, Histogram, Gauge, generate_latest, CONTENT_TYPE_LATEST
from fastapi.responses import Response, JSONResponse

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
class RegisterUser(BaseModel):
    username: str
    password: str
class LoginUser(BaseModel):
    username: str
    password: str
class PlaceOrder(BaseModel):
    account: str
    request_key: str = Field(min_length=1,max_length=100)
    side: Literal['buy','sell']
    symbol: Literal['SIM'] = 'SIM'  # only configured order book in this simulator
    price: int = Field(gt=0)
    quantity: int = Field(gt=0)

def create_app(db_path=None, matcher=None, pg_dsn=None, fenced_matcher=False):
    if os.environ.get('TRADELOOP_PUBLIC_DEPLOYMENT','').lower() in ('1','true','yes','on'):
        raise RuntimeError('TradeLoop public deployment is not approved; local-only simulator')
    app=FastAPI(title='TradeLoop — Fictional Trading Demo',version='0.5.0')
    if pg_dsn and fenced_matcher:
        raise RuntimeError('Fenced SQLite matching cannot be combined with PostgreSQL primary')
    if pg_dsn:
        from .pg_core import PostgresExchange
        exchange=PostgresExchange(pg_dsn,matcher)
    elif fenced_matcher:
        from .fenced_sqlite import FencedSQLiteExchange
        exchange=FencedSQLiteExchange(db_path or os.getenv('TRADELOOP_DB','tradeloop-demo.sqlite3'),matcher)
    else:
        exchange=Exchange(db_path or os.getenv('TRADELOOP_DB','tradeloop-demo.sqlite3'),matcher)
    app.state.exchange=exchange
    auth_path=os.environ.get('TRADELOOP_AUTH_DB','')
    identity=None
    if auth_path:
        from .identity import Identity
        identity=Identity(auth_path)
    app.state.identity=identity
    demo_token=os.environ.get('TRADELOOP_DEMO_TOKEN','')
    if demo_token and identity:
        raise RuntimeError('Choose either shared-key mode or individual-user mode, not both')
    if demo_token and not re.fullmatch(r'[A-Za-z0-9_-]{24,128}',demo_token):
        raise RuntimeError('TRADELOOP_DEMO_TOKEN must be 24-128 URL-safe characters')
    # A shared demo access key is not individual user authentication.
    # Keeping the default open mode is intended strictly for loopback-only Docker Compose.
    @app.middleware('http')
    async def protect_simulation_routes(request,call_next):
        if demo_token and (request.url.path.startswith('/api/') or request.url.path=='/metrics'):
            candidate=request.headers.get('authorization','')
            if not hmac.compare_digest(candidate,'Bearer '+demo_token):
                return JSONResponse({'detail':'Demo access key required'},status_code=401,
                                    headers={'Cache-Control':'no-store'})
        if identity and (request.url.path.startswith('/api/') or request.url.path=='/metrics'):
            if request.url.path not in ('/api/auth/register','/api/auth/login','/api/health'):
                if request.url.path=='/metrics' or request.url.path in (
                        '/api/accounts','/api/replay-audit','/api/invariant-audit',
                        '/api/demo/chaos-audit'):
                    return JSONResponse({'detail':'Disabled in multi-user mode'},status_code=403)
                from .identity import AuthError
                bearer=request.headers.get('authorization','')
                token=bearer[7:] if bearer.startswith('Bearer ') else ''
                try:
                    request.state.identity=identity.resolve(token)
                    request.state.token=token
                except AuthError:
                    return JSONResponse({'detail':'Session required'},status_code=401)
        response=await call_next(request)
        if request.url.path.startswith('/api/'):
            response.headers['Cache-Control']='no-store'
        return response
    def invoke(fn,*args):
        try: return fn(*args)
        except TradingError as exc: raise HTTPException(status_code=exc.status,detail=str(exc)) from exc

    @app.post('/api/auth/register',status_code=201)
    def register_user(body:RegisterUser):
        if not identity:raise HTTPException(status_code=404,detail='Multi-user mode disabled')
        from .identity import AuthError
        try: return identity.register(body.username,body.password,exchange)
        except AuthError as exc: raise HTTPException(status_code=exc.status,detail=str(exc)) from exc

    @app.post('/api/auth/login')
    def login_user(body:LoginUser):
        if not identity:raise HTTPException(status_code=404,detail='Multi-user mode disabled')
        from .identity import AuthError
        try:return identity.login(body.username,body.password)
        except AuthError as exc:raise HTTPException(status_code=exc.status,detail=str(exc)) from exc

    @app.post('/api/auth/logout')
    def logout_user(request:Request):
        if not identity:raise HTTPException(status_code=404)
        identity.logout(request.state.token)
        return {'ok':True}

    @app.get('/api/auth/me')
    def current_user(request:Request):
        if not identity:raise HTTPException(status_code=404)
        return request.state.identity

    @app.get('/api/health')
    def health(): return {'status':'ok','mode':'simulation-only','matching_engine':'C++17','fenced_local_warm_matcher':fenced_matcher,'settlement':'postgres-simulation' if pg_dsn else 'sqlite-demo','authenticated':bool(demo_token or identity),'multi_user_mode':bool(identity),'security_scope':'opt-in identity with account isolation' if identity else 'shared demo key; not per-account isolation'}
    @app.post('/api/accounts',status_code=201)
    def account(x:AccountCreate): return invoke(exchange.seed,x.account,x.cash,x.inventory)
    @app.post('/api/orders',status_code=201)
    def order(x:PlaceOrder,request:Request):
        if identity and x.account!=request.state.identity['account']:
            raise HTTPException(status_code=403,detail='Wrong account owner')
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
    def cancel(order_id:int, account:str,request:Request):
        if identity and account!=request.state.identity['account']:
            raise HTTPException(status_code=403,detail='Wrong account owner')
        return invoke(exchange.cancel,account,order_id)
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
    def state(request:Request):
        snapshot=invoke(exchange.state)
        if not identity:return snapshot
        account=request.state.identity['account']
        snapshot['accounts']=[a for a in snapshot['accounts'] if a['id']==account]
        snapshot['orders']=[o for o in snapshot['orders'] if o['account']==account]
        snapshot['fills']=[dict(f,buyer=f['buyer'] if f['buyer']==account else 'external',
                                seller=f['seller'] if f['seller']==account else 'external')
                           for f in snapshot['fills'] if f['buyer']==account or f['seller']==account]
        snapshot['ledger']=[]
        snapshot['events']=[]
        # Do not expose global canonical state hashes to per-account users.
        snapshot['state_hash']=''
        return snapshot
    @app.websocket('/ws/state')
    async def websocket(ws:WebSocket):
        if identity:
            # WebSocket bearer token supplied using a *separate* subprotocol.
            # WebSocket access is rejected before the upgrade on invalid token.
            from .identity import AuthError
            headers=[x.strip() for x in ws.headers.get('sec-websocket-protocol','').split(',')]
            candidates=[x[len('tradeloop-user.'): ] for x in headers if x.startswith('tradeloop-user.')]
            session_token=candidates[0] if candidates else ''
            try: user=identity.resolve(session_token)
            except AuthError:
                await ws.close(code=1008)
                return
            await ws.accept(subprotocol='tradeloop')
            previous=None
            try:
                while True:
                    # A WebSocket is long-lived. Logout/expiry must revoke its
                    # ability to receive private account data without reconnect.
                    try:
                        user=identity.resolve(session_token)
                    except AuthError:
                        await ws.close(code=1008)
                        return
                    snapshot=exchange.state()
                    owner=user['account']
                    # Strictly suppress all other accounts, orders and raw events.
                    safe={'accounts':[a for a in snapshot['accounts'] if a['id']==owner],
                          'orders':[o for o in snapshot['orders'] if o['account']==owner],
                          'fills':[dict(f,buyer=f['buyer'] if f['buyer']==owner else 'external',
                                        seller=f['seller'] if f['seller']==owner else 'external')
                                   for f in snapshot['fills'] if f['buyer']==owner or f['seller']==owner],
                          'events':[], 'ledger':[], 'state_hash':'',
                          'reference_mark':snapshot['reference_mark']}
                    serialized=str(safe)
                    if serialized!=previous:
                        await ws.send_json(safe)
                        previous=serialized
                    await asyncio.sleep(.35)
            except Exception:
                await ws.close()
            return
        if demo_token:
            protocols=[x.strip() for x in ws.headers.get('sec-websocket-protocol','').split(',')]
            expected='tradeloop-auth.'+demo_token
            if not any(hmac.compare_digest(p,expected) for p in protocols):
                await ws.close(code=1008)
                return
            await ws.accept(subprotocol='tradeloop')
        else:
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
