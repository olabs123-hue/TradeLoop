"""Exercise continuously sampled, local-only reconciliation Prometheus metrics.

Requires disposable PostgreSQL/Redpanda integration and fully caught-up
projection; this does not launch Grafana or expose any public endpoint.
"""
from __future__ import annotations

import json
import os
import threading
import time
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path

from exchangeapp.pg_metrics import handler
from monitoring.reconciliation_watchdog import AlertTracker

DSN = os.environ.get("TRADELOOP_PG_DSN")
SCHEMA = "tradeloop_bot_projection"
REQUIRED_ZERO = (
    "tradeloop_pg_reconcile_missing_fill_ids",
    "tradeloop_pg_reconcile_invalid_ledger_fills",
    "tradeloop_pg_reconcile_missing_event_ids",
    "tradeloop_pg_reconcile_account_mismatches",
    "tradeloop_pg_reconcile_pending_publisher_events",
)


def request(base: str, path: str = "/metrics"):
    with urllib.request.urlopen(base + path, timeout=4) as response:
        return response.status, response.read().decode("utf-8")


def scrape_round(schema: str, n: int) -> dict:
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler(DSN, schema))
    worker = threading.Thread(target=server.serve_forever, daemon=True)
    worker.start()
    try:
        endpoint = f"http://127.0.0.1:{server.server_port}"
        samples = []
        for _ in range(n):
            status, body = request(endpoint)
            if status != 200:
                raise AssertionError("metrics exporter did not return HTTP 200")
            measurements = {}
            for line in body.splitlines():
                if not line or line.startswith("#"):
                    continue
                name, value = line.split(" ", 1)
                measurements[name] = float(value) if name.endswith("_seconds") else int(value)
            if (measurements.get("tradeloop_pg_reconcile_up") != 1 or
                measurements.get("tradeloop_pg_reconcile_ok") != 1 or
                any(measurements.get(name) != 0 for name in REQUIRED_ZERO) or
                measurements.get("tradeloop_pg_metrics_scrape_errors_total") != 0 or
                measurements.get("tradeloop_pg_metrics_scrape_duration_seconds", -1) < 0):
                raise AssertionError("live reconciliation is not healthy: " + str(measurements))
            samples.append({
                "up": measurements["tradeloop_pg_reconcile_up"],
                "reconcile_ok": measurements["tradeloop_pg_reconcile_ok"],
                "missing_fills": measurements["tradeloop_pg_reconcile_missing_fill_ids"],
                "invalid_ledger_fills": measurements["tradeloop_pg_reconcile_invalid_ledger_fills"],
                "scrape_seconds": measurements["tradeloop_pg_metrics_scrape_duration_seconds"],
                "scrape_errors": measurements["tradeloop_pg_metrics_scrape_errors_total"],
            })
            time.sleep(.1)
        try:
            request(endpoint, "/api/orders")
        except urllib.error.HTTPError as error:
            if error.code != 404:
                raise
        else:
            raise AssertionError("unexpected public trading endpoint")
        return {"count": len(samples), "all_healthy": True, "samples": samples}
    finally:
        server.shutdown()
        server.server_close()
        worker.join(timeout=4)


def check_unhealthy_schema():
    server = ThreadingHTTPServer(("127.0.0.1", 0),
                                 handler(DSN, "intentionally_missing_projection"))
    worker = threading.Thread(target=server.serve_forever, daemon=True)
    worker.start()
    try:
        endpoint = f"http://127.0.0.1:{server.server_port}"
        try:
            request(endpoint)
        except urllib.error.HTTPError as error:
            body = error.read().decode()
            if (error.code != 503 or "tradeloop_pg_reconcile_up 0" not in body or
                    "tradeloop_pg_metrics_scrape_errors_total 1" not in body or
                    "tradeloop_pg_metrics_scrape_duration_seconds " not in body):
                raise
        else:
            raise AssertionError("unavailable projection incorrectly reported healthy")
    finally:
        server.shutdown()
        server.server_close()
        worker.join(timeout=4)



def verify_live_alert_fire_and_resolve():
    """Real loopback exporter: healthy -> broken projection (503) -> healthy."""
    tracker = AlertTracker(failures=2, recoveries=2)
    states = []
    for schema, count in ((SCHEMA, 2), ("intentionally_missing_projection", 2), (SCHEMA, 2)):
        server = ThreadingHTTPServer(("127.0.0.1", 0), handler(DSN, schema))
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            url = "http://127.0.0.1:" + str(server.server_port) + "/metrics"
            for _ in range(count):
                try:
                    status, body = request(url, "")
                except urllib.error.HTTPError as error:
                    status, body = error.code, error.read().decode()
                states.append(tracker.observe(status, body))
        finally:
            server.shutdown()
            server.server_close()
            worker.join(timeout=4)
    transitions = [state["transition"] for state in states]
    if transitions != ["unchanged", "unchanged", "unchanged",
                       "firing", "unchanged", "resolved"]:
        raise AssertionError("actual exporter alert did not fire and resolve: " + str(transitions))
    if states[-1]["firing"] or any(s["notification_sent"] for s in states):
        raise AssertionError("alert recovery state or notification claim invalid")
    return {
        "real_loopback_exporter": True,
        "healthy_then_503_then_healthy_transitions": transitions,
        "observations": len(states),
        "fired_then_resolved": True,
        "notification_delivery_proven": False,
    }


def main():
    if not DSN or os.environ.get("TRADELOOP_DISPOSABLE_INTEGRATION") != "1":
        raise RuntimeError("requires disposable PostgreSQL integration opt-in")
    healthy = scrape_round(SCHEMA, 3)
    check_unhealthy_schema()
    transitions = verify_live_alert_fire_and_resolve()
    report = {
        "scope": "loopback-only HTTP exporter with live disposable PG projection; not hosted Grafana or alert routing",
        "healthy_scrapes": healthy["count"],
        "all_accounting_samples_healthy": True,
        "missing_projection_returns_http_503_and_up_zero": True,
        "tested_firing_and_recovery_alert_state_machine": transitions,
        "no_trading_routes": True,
        "public_listener_enabled": False,
        "samples": healthy["samples"],
    }
    dest = Path("benchmark-results/pg-monitoring-smoke.json")
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    print(json.dumps(report, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
