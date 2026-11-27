"""Local alert transitions must fire on 503/divergence and subsequently resolve."""
import pytest

from exchangeapp.pg_metrics import format_metrics
from monitoring.reconciliation_watchdog import (
    AlertTracker, assess, parse_exposition, poll_once
)


def healthy(**updates):
    report = {
        "ok": True, "primary_fills": 3, "projected_fills": 3,
        "pending_publisher_events": 0, "missing_event_ids": 0,
        "extra_event_ids": 0, "account_mismatches": 0,
        "missing_fill_ids": 0, "extra_fill_ids": 0,
        "invalid_ledger_fills": 0, "mismatched_fill_contents": 0,
    }
    report.update(updates)
    return format_metrics(report, kafka_lag=0)


def test_503_fires_after_two_bad_samples_and_resolves_after_two_good():
    monitor = AlertTracker(failures=2, recoveries=2)
    assert monitor.observe(200, healthy())["firing"] is False
    assert monitor.observe(503, "")["transition"] == "unchanged"
    assert monitor.observe(503, "")["transition"] == "firing"
    assert monitor.observe(200, healthy())["firing"] is True
    recovered = monitor.observe(200, healthy())
    assert recovered["transition"] == "resolved"
    assert recovered["firing"] is False
    assert recovered["notification_sent"] is False


def test_ledger_imbalance_fires_and_recovers():
    m = AlertTracker()
    bad = healthy(invalid_ledger_fills=1)
    assert assess(200, bad)["reason"] == "ledger_or_projection_divergence"
    m.observe(200, bad)
    assert m.observe(200, bad)["transition"] == "firing"
    m.observe(200, healthy())
    assert m.observe(200, healthy())["transition"] == "resolved"


def test_unknown_or_malformed_metrics_fail_closed():
    assert assess(200, "tradeloop_pg_reconcile_ok 1\n")["healthy"] is False
    assert assess(200, "tradeloop_pg_reconcile_ok NaN\n")["healthy"] is False
    assert assess(200, healthy() + "tradeloop_pg_reconcile_ok 1\n")["healthy"] is False


def test_optional_kafka_lag_limit_rejects_missing_and_high():
    assert assess(200, healthy(), max_kafka_lag=0)["healthy"] is True
    assert assess(200, format_metrics({
        "ok":True,"primary_fills":0,"projected_fills":0,"pending_publisher_events":0,
        "missing_event_ids":0,"extra_event_ids":0,"account_mismatches":0,
        "missing_fill_ids":0,"extra_fill_ids":0,"invalid_ledger_fills":0,
        "mismatched_fill_contents":0,
    }), max_kafka_lag=0)["reason"] == "missing_kafka_offset_lag"
    body = healthy().replace("tradeloop_kafka_projection_offset_lag 0",
                             "tradeloop_kafka_projection_offset_lag 12")
    assert assess(200, body, max_kafka_lag=5)["reason"] == "kafka_offset_lag_high"


@pytest.mark.parametrize("target", [
    "https://127.0.0.1:9108/metrics",
    "http://example.com:9108/metrics",
    "http://localhost:9108/metrics",
    "http://127.0.0.1:9108/api/orders",
    "http://127.0.0.1:9108/metrics?secret=x",
])
def test_watcher_forbids_external_and_non_metric_routes(target):
    with pytest.raises(ValueError, match="127.0.0.1"):
        poll_once(target, AlertTracker())


def test_watcher_uses_local_exporter(monkeypatch):
    import io
    from types import SimpleNamespace
    from monitoring import reconciliation_watchdog as watcher

    class Response:
        status=200
        def __enter__(self): return self
        def __exit__(self,*args): return False
        def read(self, n): return healthy().encode("utf-8")
    monkeypatch.setattr(watcher.urllib.request,"urlopen",lambda url,timeout: Response())
    assert poll_once("http://127.0.0.1:9108/metrics",AlertTracker())["reason"]=="reconciled"


@pytest.mark.parametrize("kwargs", [
    {"failures":0}, {"recoveries":0}, {"max_kafka_lag":-1},
    {"max_kafka_lag":True}
])
def test_invalid_policy_rejected(kwargs):
    with pytest.raises(ValueError):
        AlertTracker(**kwargs)
