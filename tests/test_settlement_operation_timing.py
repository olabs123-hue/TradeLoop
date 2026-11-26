"""Check stage timing instrumentation without publishing or opening databases."""
import threading
import time
from unittest.mock import Mock

import pytest

from exchangeapp.pg_outbox import PgOutbox
from tests.pg_bot_latency import ObservedProducer, StageMetrics, TimedOutbox


def test_thread_safe_samples_and_clean_baseline_reset():
    stage = StageMetrics()
    stage.record("producer_batch_flush", 2_000_000)
    stage.reset()
    threads = [
        threading.Thread(
            target=lambda: [stage.record("consumer_offset_commit", 1_250_000)
                            for _ in range(30)]
        )
        for _ in range(4)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    report = stage.summary()
    assert report["producer_batch_flush"]["operations"] == 0
    assert report["producer_batch_flush"]["p99_ms"] is None
    assert report["consumer_offset_commit"] == {
        "operations": 120, "p50_ms": 1.25,
        "p99_ms": 1.25, "max_ms": 1.25
    }


def test_missing_or_negative_samples_rejected():
    stage = StageMetrics()
    with pytest.raises(ValueError):
        stage.record("unknown", 100)
    with pytest.raises(ValueError):
        stage.record("outbox_pending_query", -1)


def test_timed_outbox_observes_real_method_calls(monkeypatch):
    monkeypatch.setattr(PgOutbox, "pending", lambda self, limit=100: [{"id": 1}])
    recorded = []
    monkeypatch.setattr(PgOutbox, "ack", lambda self, event_id: recorded.append(event_id))
    outbox = object.__new__(TimedOutbox)
    outbox.stages = StageMetrics()
    assert outbox.pending(20) == [{"id": 1}]
    outbox.ack(1)
    assert recorded == [1]
    summary = outbox.stages.summary()
    assert summary["outbox_pending_query"]["operations"] == 1
    assert summary["outbox_cursor_ack"]["operations"] == 1


def test_producer_flush_instruments_real_call_and_preserves_return():
    stage = StageMetrics()
    producer = Mock()
    producer.flush.return_value = 0
    observed = ObservedProducer(producer, {}, threading.Lock(), stage)
    assert observed.flush(7) == 0
    producer.flush.assert_called_once_with(7)
    assert stage.summary()["producer_batch_flush"]["operations"] == 1


def test_timing_remains_recorded_when_flush_raises():
    stage = StageMetrics()
    producer = Mock()
    producer.flush.side_effect = RuntimeError("broker down")
    observed = ObservedProducer(producer, {}, threading.Lock(), stage)
    with pytest.raises(RuntimeError, match="broker down"):
        observed.flush(7)
    assert stage.summary()["producer_batch_flush"]["operations"] == 1
