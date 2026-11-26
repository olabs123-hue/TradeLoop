"""Optional PostgreSQL market transaction instrumentation is non-invasive."""
from contextlib import contextmanager
from unittest.mock import MagicMock
import pytest

from exchangeapp import pg_core
from exchangeapp.pg_core import PostgresExchange
from tests.pg_bot_latency import StageMetrics


class MockConn:
    def __init__(self, failing_lock=False):
        self.queries = []
        self.failing_lock = failing_lock
        self.transaction_completed = False

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    @contextmanager
    def transaction(self):
        try:
            yield
        finally:
            self.transaction_completed = True

    def execute(self, statement, args=()):
        self.queries.append(statement)
        if self.failing_lock and "pg_advisory_xact_lock" in statement:
            raise RuntimeError("lock failure")


def make_exchange(callback):
    # Avoid database setup in __init__; this test checks the tx context.
    exchange = object.__new__(PostgresExchange)
    exchange.dsn = "test-only"
    exchange._timing_callback = callback
    return exchange


def test_real_transaction_sequence_and_nonnegative_stage_samples(monkeypatch):
    conn = MockConn()
    monkeypatch.setattr(pg_core.psycopg, "connect", lambda *a, **kw: conn)
    stage = StageMetrics()
    exchange = make_exchange(stage.record)
    with exchange.tx() as db:
        assert db.conn is conn
        db.execute("SELECT 1")
    assert conn.queries == ["SELECT pg_advisory_xact_lock(834729152)", "SELECT 1"]
    assert conn.transaction_completed is True
    timing = stage.summary()
    for key in ("pg_primary_connection", "pg_primary_advisory_lock_wait",
                "pg_primary_locked_execution", "pg_primary_tx_total"):
        assert timing[key]["operations"] == 1
        assert timing[key]["p99_ms"] >= 0


def test_callback_optional_and_tx_remains_original_shape(monkeypatch):
    conn = MockConn()
    monkeypatch.setattr(pg_core.psycopg, "connect", lambda *a, **kw: conn)
    with make_exchange(None).tx() as db:
        db.execute("SELECT 1")
    assert conn.transaction_completed
    assert len(conn.queries) == 2


def test_lock_failure_still_propagates_and_records_total(monkeypatch):
    conn = MockConn(failing_lock=True)
    monkeypatch.setattr(pg_core.psycopg, "connect", lambda *a, **kw: conn)
    stage = StageMetrics()
    with pytest.raises(RuntimeError, match="lock failure"):
        with make_exchange(stage.record).tx():
            pass
    assert stage.summary()["pg_primary_tx_total"]["operations"] == 1
    assert stage.summary()["pg_primary_locked_execution"]["operations"] == 0


def test_body_failure_still_propagates_and_tx_closes(monkeypatch):
    conn = MockConn()
    monkeypatch.setattr(pg_core.psycopg, "connect", lambda *a, **kw: conn)
    stage = StageMetrics()
    with pytest.raises(RuntimeError, match="intentional"):
        with make_exchange(stage.record).tx():
            raise RuntimeError("intentional")
    assert conn.transaction_completed
    assert stage.summary()["pg_primary_locked_execution"]["operations"] == 1
    assert stage.summary()["pg_primary_tx_total"]["operations"] == 1
