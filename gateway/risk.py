"""SQLite-backed reservations for local-only fictional trading accounts.

No authentication, matching, real money, or settlement. Never expose publicly.
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Literal

MAX_VALUE = 2**62


class RiskError(ValueError):
    def __init__(self, detail: str, status: int = 409):
        self.status = status
        super().__init__(detail)


class RiskStore:
    def __init__(self, path: str):
        self.path = str(Path(path))
        with sqlite3.connect(self.path, timeout=10) as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS accounts (
                    id TEXT PRIMARY KEY, cash INTEGER NOT NULL CHECK(cash >= 0),
                    cash_reserved INTEGER NOT NULL DEFAULT 0 CHECK(cash_reserved >= 0),
                    inventory INTEGER NOT NULL CHECK(inventory >= 0),
                    inventory_reserved INTEGER NOT NULL DEFAULT 0 CHECK(inventory_reserved >= 0),
                    CHECK(cash_reserved <= cash),
                    CHECK(inventory_reserved <= inventory)
                );
                CREATE TABLE IF NOT EXISTS orders (
                    id TEXT PRIMARY KEY, account_id TEXT NOT NULL REFERENCES accounts(id),
                    request_id TEXT NOT NULL, request_hash TEXT NOT NULL,
                    side TEXT NOT NULL CHECK(side IN ('buy', 'sell')),
                    kind TEXT NOT NULL CHECK(kind = 'limit'),
                    price INTEGER NOT NULL CHECK(price > 0),
                    quantity INTEGER NOT NULL CHECK(quantity > 0),
                    reserved INTEGER NOT NULL CHECK(reserved > 0),
                    status TEXT NOT NULL CHECK(status IN ('reserved','canceled')),
                    UNIQUE(account_id, request_id)
                );
            """)

    @contextmanager
    def _tx(self):
        db = sqlite3.connect(self.path, isolation_level=None, timeout=10)
        db.row_factory = sqlite3.Row
        try:
            db.execute("PRAGMA foreign_keys=ON")
            db.execute("PRAGMA busy_timeout=10000")
            db.execute("BEGIN IMMEDIATE")
            yield db
            db.execute("COMMIT")
        except Exception:
            if db.in_transaction:
                db.execute("ROLLBACK")
            raise
        finally:
            db.close()

    def seed_demo_account(self, account: str, cash: int, inventory: int):
        if not account or not account.isascii() or len(account) > 60:
            raise RiskError("invalid demo account ID", 422)
        if cash < 0 or inventory < 0 or cash >= MAX_VALUE or inventory >= MAX_VALUE:
            raise RiskError("invalid demo balances", 422)
        with self._tx() as db:
            try:
                db.execute("INSERT INTO accounts(id,cash,inventory) VALUES(?,?,?)", (account, cash, inventory))
            except sqlite3.IntegrityError:
                raise RiskError("demo account already exists") from None

    def account(self, account: str):
        with self._tx() as db:
            x = db.execute("SELECT * FROM accounts WHERE id=?", (account,)).fetchone()
            if x is None:
                raise RiskError("unknown account", 404)
            return dict(x)

    def reserve(self, account: str, order_id: str, request_id: str,
                side: Literal['buy','sell'], price: int, quantity: int):
        if not order_id or not request_id or len(order_id) > 100 or len(request_id) > 100:
            raise RiskError("invalid IDs", 422)
        if side not in ('buy', 'sell') or price <= 0 or quantity <= 0:
            raise RiskError("invalid order", 422)
        notional = price * quantity
        if notional >= MAX_VALUE:
            raise RiskError("order notional exceeds safe limit", 422)
        payload = dict(account=account, id=order_id, request_id=request_id,
                       side=side, price=price, quantity=quantity)
        digest = hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
        with self._tx() as db:
            old = db.execute("SELECT * FROM orders WHERE account_id=? AND request_id=?", (account, request_id)).fetchone()
            if old:
                if old['request_hash'] != digest:
                    raise RiskError("idempotency key reused with different order")
                return dict(old) | {'replayed': True}
            if db.execute("SELECT 1 FROM orders WHERE id=?", (order_id,)).fetchone():
                raise RiskError("order ID already used")
            acct = db.execute("SELECT * FROM accounts WHERE id=?", (account,)).fetchone()
            if acct is None:
                raise RiskError("unknown account", 404)
            amount = notional if side == 'buy' else quantity
            if side == 'buy':
                if amount > acct['cash'] - acct['cash_reserved']:
                    raise RiskError("insufficient available cash")
                db.execute("UPDATE accounts SET cash_reserved=cash_reserved+? WHERE id=?", (amount, account))
            else:
                if amount > acct['inventory'] - acct['inventory_reserved']:
                    raise RiskError("insufficient available inventory")
                db.execute("UPDATE accounts SET inventory_reserved=inventory_reserved+? WHERE id=?", (amount, account))
            db.execute("""INSERT INTO orders(id,account_id,request_id,request_hash,side,kind,price,quantity,reserved,status)
                          VALUES(?,?,?,?,?,'limit',?,?,?,'reserved')""",
                       (order_id, account, request_id, digest, side, price, quantity, amount))
            return dict(db.execute("SELECT * FROM orders WHERE id=?", (order_id,)).fetchone()) | {'replayed': False}

    def cancel(self, account: str, order_id: str):
        with self._tx() as db:
            row = db.execute("SELECT * FROM orders WHERE id=? AND account_id=?", (order_id, account)).fetchone()
            if row is None:
                raise RiskError("unknown order", 404)
            if row['status'] == 'canceled':
                return {'order_id': order_id, 'status': 'canceled', 'replayed': True}
            col = 'cash_reserved' if row['side'] == 'buy' else 'inventory_reserved'
            db.execute(f"UPDATE accounts SET {col}={col}-? WHERE id=?", (row['reserved'], account))
            db.execute("UPDATE orders SET status='canceled' WHERE id=?", (order_id,))
            return {'order_id': order_id, 'status': 'canceled', 'replayed': False}
