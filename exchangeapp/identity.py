"""Opt-in local individual-user authentication for TradeLoop simulation.

Identity store is SQLite even when authoritative settlement is PostgreSQL.
This is a portfolio prototype, not a distributed identity provider.
"""
from __future__ import annotations
import hashlib
import hmac
import re
import secrets
import sqlite3
import time
from contextlib import contextmanager

USER_RE=re.compile(r'^[A-Za-z][A-Za-z0-9_]{2,31}$')
SESSION_SECONDS=60*60*8

class AuthError(ValueError):
    def __init__(self, message='Unauthorized', status=401):
        super().__init__(message)
        self.status=status

class Identity:
    def __init__(self, path):
        self.path=str(path)
        with self.tx() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS users(
                username TEXT PRIMARY KEY, salt BLOB NOT NULL, password_hash BLOB NOT NULL,
                account_id TEXT NOT NULL UNIQUE)""")
            db.execute("""CREATE TABLE IF NOT EXISTS sessions(
                token_hash TEXT PRIMARY KEY, username TEXT NOT NULL REFERENCES users(username),
                expires_at INTEGER NOT NULL)""")

    @contextmanager
    def tx(self):
        db=sqlite3.connect(self.path,timeout=10,isolation_level=None)
        db.row_factory=sqlite3.Row
        try:
            db.execute('PRAGMA foreign_keys=ON')
            db.execute('BEGIN IMMEDIATE')
            yield db
            db.execute('COMMIT')
        except Exception:
            if db.in_transaction: db.execute('ROLLBACK')
            raise
        finally: db.close()

    @staticmethod
    def hash_password(password, salt):
        return hashlib.scrypt(password.encode('utf-8'),salt=salt,n=2**14,r=8,p=1,dklen=32)

    def register(self, username, password, exchange):
        if not USER_RE.fullmatch(username or '') or not isinstance(password,str) or len(password)<12 or len(password)>128:
            raise AuthError('Invalid username or password policy',422)
        account='U'+hashlib.sha256(username.encode()).hexdigest()[:24]
        salt=secrets.token_bytes(16)
        digest=self.hash_password(password,salt)
        # Fixed fictional starting balances are intentionally demo-only.
        # Identity and exchange use separate DBs: failed identity inserts can
        # leave an unclaimed demo account (to be reconciled by an operator).
        with self.tx() as db:
            if db.execute('SELECT 1 FROM users WHERE username=?',(username,)).fetchone():
                raise AuthError('Username unavailable',409)
            # Simulator-only test funds; not deposited real money.
            try:
                exchange.seed(account,10000,20)
            except Exception as exc:
                raise AuthError('Account registration unavailable',503) from exc
            db.execute('INSERT INTO users VALUES(?,?,?,?)',(username,salt,digest,account))
        return {'username':username,'account':account}

    def login(self,username,password):
        with self.tx() as db:
            row=db.execute('SELECT * FROM users WHERE username=?',(username,)).fetchone()
            # Equalize work for unknown usernames.
            salt=row['salt'] if row else b'\0'*16
            candidate=self.hash_password(password,salt)
            if row is None or not hmac.compare_digest(candidate,row['password_hash']):
                raise AuthError('Invalid credentials')
            token=secrets.token_urlsafe(32)
            db.execute('INSERT INTO sessions VALUES(?,?,?)',
                       (hashlib.sha256(token.encode()).hexdigest(),username,int(time.time())+SESSION_SECONDS))
            return {'access_token':token,'token_type':'bearer','expires_in':SESSION_SECONDS,'account':row['account_id']}

    def resolve(self,token):
        if not token or len(token)>200:raise AuthError()
        key=hashlib.sha256(token.encode()).hexdigest()
        with self.tx() as db:
            row=db.execute("""SELECT u.username,u.account_id,s.expires_at
                    FROM sessions s JOIN users u ON u.username=s.username WHERE s.token_hash=?""",(key,)).fetchone()
            if row is None or row['expires_at']<=int(time.time()):raise AuthError('Expired or invalid session')
            return {'username':row['username'],'account':row['account_id']}

    def logout(self,token):
        with self.tx() as db:
            db.execute('DELETE FROM sessions WHERE token_hash=?',(hashlib.sha256(token.encode()).hexdigest(),))
