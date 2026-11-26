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
MAX_FAILURES=5
LOCK_SECONDS=60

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
            db.execute("""CREATE TABLE IF NOT EXISTS login_attempts(
                username TEXT PRIMARY KEY,
                failures INTEGER NOT NULL DEFAULT 0,
                locked_until INTEGER NOT NULL DEFAULT 0)""")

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
        if not isinstance(username,str) or not USER_RE.fullmatch(username) or not isinstance(password,str) or len(password)>128:
            raise AuthError('Invalid credentials')
        with self.tx() as db:
            now=int(time.time())
            attempts=db.execute('SELECT failures,locked_until FROM login_attempts WHERE username=?',
                                (username,)).fetchone()
            if attempts and attempts['locked_until']>now:
                raise AuthError('Login temporarily locked',429)
            row=db.execute('SELECT * FROM users WHERE username=?',(username,)).fetchone()
            # Equalize password-hash work for unknown usernames.
            salt=row['salt'] if row else b'\0'*16
            candidate=self.hash_password(password,salt)
            if row is None or not hmac.compare_digest(candidate,row['password_hash']):
                count=(attempts['failures'] if attempts else 0)+1
                locked=now+LOCK_SECONDS if count>=MAX_FAILURES else 0
                db.execute("""INSERT INTO login_attempts(username,failures,locked_until)
                           VALUES(?,?,?) ON CONFLICT(username) DO UPDATE
                           SET failures=excluded.failures, locked_until=excluded.locked_until""",
                           (username,count,locked))
                return_error=AuthError('Login temporarily locked' if locked else 'Invalid credentials',
                                       429 if locked else 401)
            else:
                db.execute('DELETE FROM login_attempts WHERE username=?',(username,))
                token=secrets.token_urlsafe(32)
                db.execute('INSERT INTO sessions VALUES(?,?,?)',
                           (hashlib.sha256(token.encode()).hexdigest(),username,now+SESSION_SECONDS))
                return {'access_token':token,'token_type':'bearer','expires_in':SESSION_SECONDS,'account':row['account_id']}
        raise return_error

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
