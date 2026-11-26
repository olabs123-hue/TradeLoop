"""Optional isolated PostgreSQL-authoritative demo app (loopback only).

Run after PostgreSQL is healthy. This does NOT imply production readiness.
"""
import os
from .api import create_app

dsn=os.environ.get('TRADELOOP_PRIMARY_DSN')
if not dsn:
    raise RuntimeError('TRADELOOP_PRIMARY_DSN must reference your local PostgreSQL')
app=create_app(pg_dsn=dsn)
