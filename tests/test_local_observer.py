"""Exercise a real loopback HTTP server and local alert transitions."""
from __future__ import annotations

import json
import socket
import threading
from http.server import BaseHTTPRequestHandler

import pytest

from exchangeapp.pg_metrics import format_metrics
from monitoring import local_observer


def healthy():
    return format_metrics({
        "ok": True, "primary_fills": 1, "projected_fills": 1,
        "pending_publisher_events": 0, "missing_event_ids": 0,
        "extra_event_ids": 0, "account_mismatches": 0, "missing_fill_ids": 0,
        "extra_fill_ids": 0, "invalid_ledger_fills": 0,
        "mismatched_fill_contents": 0,
    })


def test_one_process_fires_and_resolves_on_real_local_http(monkeypatch):
    sequence = [200, 200, 503, 503, 200, 200]
    class SimulatedExporter(BaseHTTPRequestHandler):
        def do_GET(self):
            assert self.path == "/metrics"
            status = sequence.pop(0)
            body = healthy().encode() if status == 200 else b"unavailable"
            self.send_response(status)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        def log_message(self, *_args):
            return
    monkeypatch.setattr(local_observer, "handler", lambda *_args: SimulatedExporter)
    stop = threading.Event()
    states = []
    def record(state):
        states.append(state)
        if len(states) == 6:
            stop.set()
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    summary = local_observer.serve(
        "postgresql://fictional:test@127.0.0.1:5433/unused",
        "fake", port=port, interval=.2, stop=stop, on_sample=record
    )
    assert summary["samples"] == 6
    assert summary["transitions"] == ["firing", "resolved"]
    assert not states[-1]["firing"]
    assert summary["outbound_notifications_sent"] is False
    assert len(sequence) == 0


@pytest.mark.parametrize("interval", [0, .1, 61, "5", True, None])
def test_invalid_sampling_interval(interval):
    with pytest.raises(ValueError, match="interval"):
        local_observer.validate_interval(interval)


def test_no_database_dsn_rejected():
    with pytest.raises(ValueError, match="DSN required"):
        local_observer.serve("", "fake", port=9108)


def test_never_binds_public_ip_source():
    # Explicit contract enforced by code: the HTTP listener has no 'host'
    # argument and binds to numeric loopback only.
    import inspect
    source = inspect.getsource(local_observer.serve)
    assert '("127.0.0.1", port)' in source
    assert '"0.0.0.0"' not in source
