"""Local-only integrated simulator with C++ matching, SQLite settlement and replay.

All balances represent fictional tokens. Not a production or real-money exchange.
The SQLite transaction serializes order admission and settlement, including a durable
command/event outbox. The C++ process is replayed from committed commands per request.
"""
from __future__ import annotations
import hashlib
import json
import os
import signal
import sqlite3
import subprocess
import tempfile
from contextlib import contextmanager
from pathlib import Path
from .price_bands import configured_band, is_bounded_binary, MAX_SESSION_UNIQUE_IDS, validate_band_pair

MAX = 2**54

class TradingError(ValueError):
    def __init__(self, reason, status=409):
        super().__init__(reason)
        self.status = status

class Exchange:
    def __init__(self, path, matching_binary=None, *, matcher_retries=0, price_band=None):
        if type(matcher_retries) is not int or matcher_retries not in (0, 1):
            raise ValueError('matcher_retries must be 0 or 1')
        # Explicitly opt-in: only the deterministic, side-effect-free matcher
        # child is restarted before any settlement/ledger mutation occurs.
        self.matcher_retries = matcher_retries
        self.path = str(path)
        self.binary = str(matching_binary or os.environ.get('TRADELOOP_MATCHER', './build/bounded_matching_session'))
        # Fail startup before any transaction if the single active SIM book collar is invalid.
        self.price_band = (configured_band() if price_band is None
                           else validate_band_pair(*price_band))
        self.bounded_default = is_bounded_binary(self.binary)
        if not Path(self.binary).is_file():
            raise RuntimeError(f'C++ matching session executable not found: {self.binary}')
        with self.tx() as db:
            db.executescript('''
                CREATE TABLE IF NOT EXISTS accounts(
                    id TEXT PRIMARY KEY, cash INTEGER NOT NULL CHECK(cash>=0),
                    inventory INTEGER NOT NULL CHECK(inventory>=0),
                    cash_locked INTEGER NOT NULL DEFAULT 0 CHECK(cash_locked>=0),
                    inventory_locked INTEGER NOT NULL DEFAULT 0 CHECK(inventory_locked>=0),
                    seed_cash INTEGER NOT NULL, seed_inventory INTEGER NOT NULL,
                    CHECK(cash_locked<=cash),CHECK(inventory_locked<=inventory));
                CREATE TABLE IF NOT EXISTS commands(
                    seq INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT NOT NULL CHECK(kind IN ('N','C')),
                    order_id INTEGER NOT NULL, side TEXT, price INTEGER, quantity INTEGER);
                CREATE TABLE IF NOT EXISTS orders(
                    id INTEGER PRIMARY KEY, account TEXT NOT NULL REFERENCES accounts(id),
                    request_key TEXT NOT NULL, fingerprint TEXT NOT NULL,
                    side TEXT NOT NULL, limit_price INTEGER NOT NULL, quantity INTEGER NOT NULL,
                    remaining INTEGER NOT NULL, status TEXT NOT NULL,
                    UNIQUE(account,request_key));
                CREATE TABLE IF NOT EXISTS fills(
                    id INTEGER PRIMARY KEY, maker INTEGER NOT NULL, taker INTEGER NOT NULL,
                    buyer TEXT NOT NULL, seller TEXT NOT NULL, price INTEGER NOT NULL, quantity INTEGER NOT NULL);
                CREATE TABLE IF NOT EXISTS ledger(
                    fill_id INTEGER NOT NULL REFERENCES fills(id), account TEXT NOT NULL REFERENCES accounts(id),
                    asset TEXT NOT NULL CHECK(asset IN ('CASH','ASSET')),
                    delta INTEGER NOT NULL CHECK(delta!=0),
                    UNIQUE(fill_id,account,asset));
                CREATE TABLE IF NOT EXISTS events(
                    id INTEGER PRIMARY KEY AUTOINCREMENT, stable_id TEXT NOT NULL UNIQUE,
                    kind TEXT NOT NULL, payload TEXT NOT NULL);
            ''')
            self._verify_matcher_session(db)

    def _verify_matcher_session(self, db):
        """Never reinterpret committed commands with another collar or engine."""
        if not getattr(self, 'bounded_default', False):
            # The one-release legacy fallback is for its own session only;
            # never allow it to mutate history already admitted under an
            # immutable bounded-collar contract.
            if isinstance(db, sqlite3.Connection):
                marker = db.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' "
                    "AND name='bounded_session_config'").fetchone()
            else:
                marker = db.execute(
                    "SELECT 1 FROM information_schema.tables "
                    "WHERE table_schema=current_schema() "
                    "AND table_name='bounded_session_config'").fetchone()
            if marker:
                raise RuntimeError(
                    'legacy matcher cannot reopen an existing bounded session')
            return
        low, high = self.price_band
        db.execute("""CREATE TABLE IF NOT EXISTS bounded_session_config(
            symbol TEXT PRIMARY KEY, low_tick BIGINT NOT NULL,
            high_tick BIGINT NOT NULL, max_unique_ids BIGINT NOT NULL)""")
        existing = db.execute(
            "SELECT low_tick,high_tick,max_unique_ids FROM bounded_session_config "
            "WHERE symbol='SIM'").fetchone()
        config = (low, high, MAX_SESSION_UNIQUE_IDS)
        if existing is not None:
            stored = tuple(existing[k] for k in (
                'low_tick', 'high_tick', 'max_unique_ids'))
            if stored != config:
                raise RuntimeError('existing SIM session price band or ID limit mismatch')
        else:
            # Safe migration of an older demo only if *all* committed limit
            # prices and order IDs fall inside the new bounded domain.
            bad = db.execute(
                "SELECT 1 FROM commands WHERE kind='N' "
                "AND (price < ? OR price > ?) LIMIT 1",
                (low, high)).fetchone()
            if bad is not None:
                raise RuntimeError('existing order history is outside bounded matcher domain')
            db.execute(
                "INSERT INTO bounded_session_config "
                "(symbol,low_tick,high_tick,max_unique_ids) VALUES('SIM',?,?,?)",
                config)

    @contextmanager
    def tx(self):
        db = sqlite3.connect(self.path, timeout=15, isolation_level=None)
        db.row_factory = sqlite3.Row
        try:
            db.execute('PRAGMA foreign_keys=ON')
            db.execute('PRAGMA busy_timeout=15000')
            db.execute('BEGIN IMMEDIATE')
            yield db
            if db.in_transaction: db.execute('COMMIT')
        except Exception:
            if db.in_transaction: db.execute('ROLLBACK')
            raise
        finally:
            db.close()

    @staticmethod
    def rows(db, sql, parameters=()):
        return [dict(r) for r in db.execute(sql,parameters)]

    def account(self, account):
        with self.tx() as db:
            row=db.execute('SELECT * FROM accounts WHERE id=?',(account,)).fetchone()
            if not row: raise TradingError('unknown demo account',404)
            return dict(row)

    def seed(self, account, cash, inventory):
        if not isinstance(account,str) or not account.isascii() or not account.isalnum() or len(account)>32:
            raise TradingError('invalid demo account name',422)
        if any(not isinstance(x,int) or isinstance(x,bool) or x<0 or x>=MAX for x in (cash,inventory)):
            raise TradingError('invalid demo balances',422)
        with self.tx() as db:
            try:
                db.execute('INSERT INTO accounts(id,cash,inventory,seed_cash,seed_inventory) VALUES(?,?,?,?,?)',
                           (account,cash,inventory,cash,inventory))
            except sqlite3.IntegrityError:
                raise TradingError('account already exists') from None
            self.emit(db,'account:'+account,'AccountSeeded',{'account':account,'cash':cash,'inventory':inventory})
        return self.account(account)

    @staticmethod
    def emit(db, key, kind, payload):
        db.execute('INSERT INTO events(stable_id,kind,payload) VALUES(?,?,?)',
                   (key,kind,json.dumps(payload,sort_keys=True,separators=(',',':'))))

    @staticmethod
    def validate_amount(price,quantity):
        if any(not isinstance(x,int) or isinstance(x,bool) or x<=0 for x in (price,quantity)) or price>=MAX or quantity>=MAX or price*quantity>=MAX:
            raise TradingError('invalid or overflowing price/quantity',422)

    def _matcher_environment(self):
        if not getattr(self, 'bounded_default', False):
            return os.environ.copy()
        env = os.environ.copy()
        low, high = self.price_band
        env['TRADELOOP_PRICE_LOW'] = str(low)
        env['TRADELOOP_PRICE_HIGH'] = str(high)
        return env

    def matcher(self, db, command):
        previous = self.rows(db,'SELECT * FROM commands ORDER BY seq')
        if command['kind']=='N' and previous and previous[-1]['order_id']==command['order_id'] and previous[-1]['kind']=='N':
            previous.pop()
        if len(previous)>3000: raise TradingError('demo journal limit reached',503)
        def cmd(x):
            if x['kind']=='C': return f"C {x['order_id']}"
            return f"N {x['order_id']} {x['side']} {x['price']} {x['quantity']}"
        script='\n'.join(map(cmd,previous+[command]))+'\n'
        # The subprocess only computes a deterministic answer from the
        # already-serialized command history; it does NOT write the ledger.
        # Re-invoking the same commands after a child crash is safe *here*,
        # inside the still-uncommitted database transaction. This is NOT a
        # generic retry of an order after an ambiguous database commit.
        attempts = getattr(self, 'matcher_retries', 0) + 1
        for attempt in range(attempts):
            try:
                result = subprocess.run(
                    [self.binary, '--skip-output', str(len(previous))],
                    input=script, text=True, capture_output=True, timeout=8,
                    check=True, env=self._matcher_environment(),
                )
            except (subprocess.TimeoutExpired, subprocess.CalledProcessError,
                    OSError) as exc:
                if attempt + 1 < attempts:
                    continue
                raise TradingError(
                    'matching engine unavailable; transaction rolled back', 503
                ) from exc
            try:
                output = [json.loads(line) for line in result.stdout.splitlines()
                          if line.strip()]
            except ValueError as exc:
                # Malformed success output is a protocol violation, not a crash.
                raise TradingError('invalid matching output; transaction rolled back', 503) from exc
            if len(output) != 1:
                raise TradingError('matching output size mismatch', 503)
            return output[-1]
        raise AssertionError('unreachable matching retry state')

    def place(self, account,request_key,side,price,quantity):
        if side not in ('buy','sell'): raise TradingError('unknown side',422)
        if not isinstance(request_key,str) or not request_key or len(request_key)>100:
            raise TradingError('invalid idempotency key',422)
        self.validate_amount(price,quantity)
        if getattr(self, 'bounded_default', False):
            low, high = self.price_band
            if not low <= price <= high:
                raise TradingError('price outside band',422)
        finger=hashlib.sha256(f'{account}|{request_key}|{side}|{price}|{quantity}'.encode()).hexdigest()
        with self.tx() as db:
            existing=db.execute('SELECT * FROM orders WHERE account=? AND request_key=?',(account,request_key)).fetchone()
            if existing:
                if existing['fingerprint']!=finger: raise TradingError('idempotency key reused with different order')
                return {'order':dict(existing),'replayed':True,'fills':[]}
            acct=db.execute('SELECT * FROM accounts WHERE id=?',(account,)).fetchone()
            if acct is None: raise TradingError('unknown demo account',404)
            required=price*quantity if side=='buy' else quantity
            if side=='buy' and required>acct['cash']-acct['cash_locked']:
                raise TradingError('insufficient available cash')
            if side=='sell' and required>acct['inventory']-acct['inventory_locked']:
                raise TradingError('insufficient available inventory')
            # No self-trade: a crossing order must not match another order owned by the same account.
            opposite='sell' if side=='buy' else 'buy'
            crosses='limit_price <= ?' if side=='buy' else 'limit_price >= ?'
            if db.execute(f"SELECT 1 FROM orders WHERE account=? AND side=? AND remaining>0 AND status='open' AND {crosses}",
                          (account,opposite,price)).fetchone():
                raise TradingError('self-trade prevention: crossing your own resting order')
            # SQLite command+reservations+settlement commit is atomic.
            row=db.execute("INSERT INTO commands(kind,order_id,side,price,quantity) VALUES('N',0,?,?,?)",('B' if side=='buy' else 'S',price,quantity))
            order_id=row.lastrowid
            db.execute('UPDATE commands SET order_id=? WHERE seq=?',(order_id,order_id))
            db.execute("INSERT INTO orders(id,account,request_key,fingerprint,side,limit_price,quantity,remaining,status) VALUES(?,?,?,?,?,?,?,?,'open')",
                       (order_id,account,request_key,finger,side,price,quantity,quantity))
            col='cash_locked' if side=='buy' else 'inventory_locked'
            db.execute(f'UPDATE accounts SET {col}={col}+? WHERE id=?',(required,account))
            event=self.matcher(db,{'kind':'N','order_id':order_id,'side':'B' if side=='buy' else 'S','price':price,'quantity':quantity})
            # New command already present in SQLite; matcher() included it once in previous.
            if not event.get('accepted'):
                reason = event.get('reason')
                if getattr(self, 'bounded_default', False) and reason in (
                    'resting capacity reached', 'trade buffer capacity too small',
                    'session unique ID capacity reached',
                    'order ID outside configured range', 'duplicate order ID',
                    'limit price outside configured grid',
                ):
                    raise TradingError(reason, 409)
                raise TradingError('matcher rejected admitted order',503)
            new_fills=[]
            for fill in event['trades']:
                new_fills.append(self.settle(db,fill))
            if getattr(self, 'inject_failure', None)=='before_commit':
                raise TradingError('injected crash before commit; transaction rolled back',503)
            if getattr(self, 'inject_failure', None)=='process_kill_before_commit':
                # Genuine abrupt process death: SQLite must roll back on next opener.
                os.kill(os.getpid(), signal.SIGKILL)
            self.emit(db,f'order:{order_id}','OrderPlaced',{'id':order_id,'account':account,'side':side,'price':price,'quantity':quantity})
            order=dict(db.execute('SELECT * FROM orders WHERE id=?',(order_id,)).fetchone())
            return {'order':order,'replayed':False,'fills':new_fills}

    @staticmethod
    def adjust(db,order,remaining):
        if remaining<0 or remaining>order['remaining']: raise TradingError('negative remaining quantity',500)
        old=order['remaining']*(order['limit_price'] if order['side']=='buy' else 1)
        new=remaining*(order['limit_price'] if order['side']=='buy' else 1)
        col='cash_locked' if order['side']=='buy' else 'inventory_locked'
        db.execute(f'UPDATE accounts SET {col}={col}-? WHERE id=?',(old-new,order['account']))
        db.execute('UPDATE orders SET remaining=?,status=? WHERE id=?',
                   (remaining,'open' if remaining else 'filled',order['id']))

    def settle(self,db,fill):
        maker=db.execute('SELECT * FROM orders WHERE id=?',(fill['maker'],)).fetchone()
        taker=db.execute('SELECT * FROM orders WHERE id=?',(fill['taker'],)).fetchone()
        if maker is None or taker is None or maker['side']==taker['side']:
            raise TradingError('invalid maker/taker pair',500)
        buyer=maker if maker['side']=='buy' else taker
        seller=taker if maker['side']=='buy' else maker
        if buyer['account']==seller['account']: raise TradingError('self-trade detected',500)
        qty=fill['quantity']; price=fill['price']; cost=qty*price
        if qty<=0 or cost>=MAX or qty>maker['remaining'] or qty>taker['remaining']:
            raise TradingError('invalid fill',500)
        b=db.execute('SELECT * FROM accounts WHERE id=?',(buyer['account'],)).fetchone()
        s=db.execute('SELECT * FROM accounts WHERE id=?',(seller['account'],)).fetchone()
        if b['cash']<cost or s['inventory']<qty: raise TradingError('unfunded settlement',500)
        # Release the executed slice of reservations before debiting inventory/cash.
        # This preserves CHECK(locked<=balance) at every SQL statement.
        for order in (maker,taker): self.adjust(db,order,order['remaining']-qty)
        db.execute('UPDATE accounts SET cash=cash-?,inventory=inventory+? WHERE id=?',(cost,qty,buyer['account']))
        db.execute('UPDATE accounts SET cash=cash+?,inventory=inventory-? WHERE id=?',(cost,qty,seller['account']))
        db.execute('INSERT INTO fills(id,maker,taker,buyer,seller,price,quantity) VALUES(?,?,?,?,?,?,?)',
                   (fill['id'],maker['id'],taker['id'],buyer['account'],seller['account'],price,qty))
        for account,asset,delta in [(buyer['account'],'CASH',-cost),(seller['account'],'CASH',cost),
                                    (buyer['account'],'ASSET',qty),(seller['account'],'ASSET',-qty)]:
            db.execute('INSERT INTO ledger(fill_id,account,asset,delta) VALUES(?,?,?,?)',(fill['id'],account,asset,delta))
        event=dict(fill,buyer=buyer['account'],seller=seller['account'])
        self.emit(db,f'fill:{fill["id"]}','FillSettled',event)
        return event

    def cancel(self,account,order_id):
        with self.tx() as db:
            order=db.execute('SELECT * FROM orders WHERE id=? AND account=?',(order_id,account)).fetchone()
            if not order: raise TradingError('order not found',404)
            if order['status']=='canceled': return {'canceled':True,'replayed':True}
            if order['status']=='filled': raise TradingError('cannot cancel completed order')
            result=self.matcher(db,{'kind':'C','order_id':order_id})
            if not result.get('canceled'): raise TradingError('matcher cancellation disagreement',503)
            db.execute("INSERT INTO commands(kind,order_id) VALUES('C',?)",(order_id,))
            self.adjust(db,order,0)
            db.execute("UPDATE orders SET status='canceled' WHERE id=?",(order_id,))
            self.emit(db,f'cancel:{order_id}','OrderCanceled',{'id':order_id,'account':account})
            return {'canceled':True,'replayed':False}

    def state(self):
        with self.tx() as db:
            accounts=self.rows(db,'SELECT * FROM accounts ORDER BY id')
            orders=self.rows(db,'SELECT id,account,side,limit_price,quantity,remaining,status FROM orders ORDER BY id')
            fills=self.rows(db,'SELECT * FROM fills ORDER BY id')
            ledger=self.rows(db,'SELECT * FROM ledger ORDER BY fill_id,asset,account')
            events=self.rows(db,'SELECT * FROM events ORDER BY id')
            mark=fills[-1]['price'] if fills else 100
            for row in accounts:
                row['available_cash']=row['cash']-row['cash_locked']
                row['available_inventory']=row['inventory']-row['inventory_locked']
                row['equity_at_mark']=row['cash']+mark*row['inventory']
                row['pnl_at_mark']=row['equity_at_mark']-(row['seed_cash']+100*row['seed_inventory'])
                # Mark-to-market is based on last simulated fill; seed inventory valued at 100 ticks.
            for fill in fills:
                for asset in ('CASH','ASSET'):
                    if sum(x['delta'] for x in ledger if x['fill_id']==fill['id'] and x['asset']==asset)!=0:
                        raise TradingError('ledger imbalance',500)
            if sum(x['cash'] for x in accounts)!=sum(x['seed_cash'] for x in accounts):
                raise TradingError('cash conservation violated',500)
            if sum(x['inventory'] for x in accounts)!=sum(x['seed_inventory'] for x in accounts):
                raise TradingError('inventory conservation violated',500)
            canonical={'accounts':accounts,'orders':orders,'fills':fills,'ledger':ledger}
            digest=hashlib.sha256(json.dumps(canonical,sort_keys=True,separators=(',',':')).encode()).hexdigest()
            return dict(canonical,events=events,state_hash=digest,reference_mark=mark)

    def replay_audit(self):
        """Rebuild a fresh DB from immutable admitted commands and compare canonical state.

        This is an offline regression audit. The DB is not destroyed/replaced.
        """
        with self.tx() as db:
            seeds=self.rows(db,'SELECT id,seed_cash,seed_inventory FROM accounts ORDER BY id')
            commands=self.rows(db,'SELECT * FROM commands ORDER BY seq')
            metadata={x['id']:dict(x) for x in self.rows(db,'SELECT * FROM orders')}
        original=self.state()['state_hash']
        with tempfile.TemporaryDirectory(prefix='tradeloop-replay-') as folder:
            restored=Exchange(str(Path(folder)/'restored.sqlite3'),self.binary)
            for account in seeds:
                restored.seed(account['id'],account['seed_cash'],account['seed_inventory'])
            for c in commands:
                if c['kind']=='N':
                    m=metadata[c['order_id']]
                    new=restored.place(m['account'],m['request_key'],m['side'],m['limit_price'],m['quantity'])
                    if new['order']['id']!=c['order_id']:
                        raise TradingError('replay order ID mismatch',500)
                else:
                    m=metadata[c['order_id']]
                    restored.cancel(m['account'],c['order_id'])
            actual=restored.state()['state_hash']
        if original!=actual: raise TradingError('replay state hash mismatch',500)
        return {'ok':True,'original_hash':original,'replay_hash':actual,'commands':len(commands)}
