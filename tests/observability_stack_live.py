"""End-to-end *local-only* Prometheus/Grafana acceptance against real containers.

Requires docker compose to have started demo, prometheus and grafana.
Uses the host loopback published ports only. Does not deploy to the internet.
"""
from __future__ import annotations
import base64
import json
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

PROMETHEUS = "http://127.0.0.1:9091"
GRAFANA = "http://127.0.0.1:3000"
DEMO = "http://127.0.0.1:8000"
USERNAME = "admin"
PASSWORD = "tradeloop-local-only"  # disposable local-only compose fixture

def get_json(url: str, auth: bool = False):
    headers = {"Accept": "application/json"}
    if auth:
        token = base64.b64encode(f"{USERNAME}:{PASSWORD}".encode()).decode()
        headers["Authorization"] = "Basic " + token
    with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=8) as response:
        if response.status != 200:
            raise AssertionError(f"HTTP {response.status}: {url}")
        return json.load(response)

def wait_for(check, description: str, timeout: float = 90):
    expires = time.monotonic() + timeout
    last_error = None
    while time.monotonic() < expires:
        try:
            result = check()
            if result:
                return result
        except (OSError, KeyError, ValueError, AssertionError) as error:
            last_error = error
        time.sleep(1)
    raise AssertionError(f"{description} unavailable: {last_error}")

def verify():
    # Do not accidentally accept a "healthy" but disconnected Prometheus.
    demo_status = wait_for(lambda: get_json(DEMO + "/api/health"), "local FastAPI health")
    if not isinstance(demo_status, dict):
        raise AssertionError("invalid demo API health response")
    def scrape():
        query = urllib.parse.urlencode({"query": 'up{job="tradeloop-demo"}'})
        result = get_json(PROMETHEUS + "/api/v1/query?" + query)
        series = result["data"]["result"]
        return series if len(series) == 1 and float(series[0]["value"][1]) == 1 else None
    scrape_result = wait_for(scrape, "Prometheus scraping fictional demo", timeout=120)
    def dashboard():
        result = get_json(GRAFANA + "/api/dashboards/uid/tradeloop-demo", auth=True)
        dashboard = result["dashboard"]
        panels = dashboard["panels"]
        required = {
            "Submitted orders / second",
            "End-to-end local order request latency p99 (s)",
            "Settled fills (current process)",
            "Open resting orders",
            "Persisted outbox events",
            "Kafka consumer committed-offset lag (PG lab; optional)",
            "PostgreSQL exporter scrape errors (PG lab; optional)",
        }
        if not required.issubset({panel["title"] for panel in panels}):
            raise AssertionError("Grafana dashboard missing live metric panels")
        return dashboard
    live_dashboard = wait_for(dashboard, "provisioned Grafana metrics dashboard", timeout=120)
    # The PG reconciliation dashboard exists as a separately provisioned view,
    # even though the standard demo-only stack DOES NOT scrape its PG exporter.
    pg = wait_for(
        lambda: get_json(GRAFANA + "/api/dashboards/uid/tradeloop-pg-reconcile",
                         auth=True)["dashboard"],
        "provisioned optional PostgreSQL reconciliation dashboard", timeout=120
    )
    pg_panels = {panel["title"]:panel for panel in pg["panels"]}
    for title, expr in (
        ("Kafka projection committed-offset lag", "tradeloop_kafka_projection_offset_lag"),
        ("Local exporter scrape errors (cumulative)", "tradeloop_pg_metrics_scrape_errors_total")
    ):
        if title not in pg_panels or not any(
            target.get("expr") == expr for target in pg_panels[title].get("targets", [])
        ):
            raise AssertionError("PG Grafana dashboard missing correct metric: " + title)
    demo_panels = {panel["title"]:panel for panel in live_dashboard["panels"]}
    for title, expr in (
        ("Kafka consumer committed-offset lag (PG lab; optional)", "tradeloop_kafka_projection_offset_lag"),
        ("PostgreSQL exporter scrape errors (PG lab; optional)", "tradeloop_pg_metrics_scrape_errors_total"),
    ):
        if not any(t.get("expr") == expr for t in demo_panels[title].get("targets", [])):
            raise AssertionError("demo dashboard missing correct optional expression: " + title)
    # Exercise actual exporter endpoint, not only a canned metric/dashboard JSON.
    with urllib.request.urlopen(DEMO + "/metrics", timeout=8) as response:
        metrics_text = response.read().decode()
    for series in ("tradeloop_demo_order_processing_seconds_bucket",
                   "tradeloop_demo_open_orders",
                   "tradeloop_demo_fills_settled_total",
                   "tradeloop_demo_outbox_events"):
        if series not in metrics_text:
            raise AssertionError("missing real demo metric " + series)
    return {
        "status": "pass",
        "scope": "locally published loopback Docker Compose, synthetic trading API only",
        "prometheus_scraping_demo": True,
        "grafana_dashboard_uid": live_dashboard["uid"],
        "grafana_panels_verified": len(live_dashboard["panels"]),
        "pg_reconciliation_dashboard_provisioned": True,
        "pg_reconciliation_dashboard_panels_verified": len(pg["panels"]),
        "optional_kafka_lag_and_error_panels_provisioned": True,
        "real_latency_histogram_present": True,
        "real_fill_and_order_gauges_present": True,
        "public_deployment": False,
        "broker_and_pg_projection_scrape_tested": False,
    }

def main():
    result = verify()
    dest = Path("benchmark-results/observability-live.json")
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    print(json.dumps(result, indent=2, sort_keys=True))

if __name__ == "__main__":
    main()
