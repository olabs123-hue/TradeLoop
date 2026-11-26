"""Pooled PG connections retain market lock and explicit tx boundaries."""
from contextlib import contextmanager

import pytest

from exchangeapp import pg_core
from tests.test_pg_market_lock_timing import MockConn, make_exchange
from tests.pg_bot_latency import StageMetrics


class PoolStub:
    def __init__(self, failing_lock=False):
        self.conn = MockConn(failing_lock=failing_lock)
        self.checkouts = 0
        self.returns = 0

    @contextmanager
    def connection(self):
        self.checkouts += 1
        try:
            with self.conn as conn:
                yield conn
        finally:
            self.returns += 1


def test_pool_used_without_default_psycopg_connection(monkeypatch):
    def unexpected_connect(*args, **kwargs):
        raise AssertionError("direct connection bypassed opt-in pool")
    monkeypatch.setattr(pg_core.psycopg, "connect", unexpected_connect)
    pool = PoolStub()
    stats = StageMetrics()
    exchange = make_exchange(stats.record)
    exchange._connection_pool = pool
    with exchange.tx() as db:
        db.execute("SELECT 1")
    assert pool.checkouts == pool.returns == 1
    assert pool.conn.transaction_completed
    assert pool.conn.queries == [
        "SELECT pg_advisory_xact_lock(834729152)", "SELECT 1",
    ]
    assert stats.summary()["pg_primary_connection"]["operations"] == 1


def test_pool_returned_after_body_failure(monkeypatch):
    monkeypatch.setattr(
        pg_core.psycopg, "connect",
        lambda *a, **kw: (_ for _ in ()).throw(AssertionError("direct connect")),
    )
    pool = PoolStub()
    exchange = make_exchange(None)
    exchange._connection_pool = pool
    with pytest.raises(RuntimeError, match="rollback"):
        with exchange.tx():
            raise RuntimeError("rollback")
    assert pool.checkouts == pool.returns == 1
    assert pool.conn.transaction_completed


def test_failed_lock_does_not_leak_pool_checkout():
    pool = PoolStub(failing_lock=True)
    exchange = make_exchange(None)
    exchange._connection_pool = pool
    with pytest.raises(RuntimeError, match="lock failure"):
        with exchange.tx():
            pass
    assert pool.checkouts == pool.returns == 1
