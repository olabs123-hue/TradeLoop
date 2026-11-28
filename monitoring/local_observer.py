"""Long-running, local-only PostgreSQL metrics exporter and alert evaluator.

One foreground process owns both the loopback HTTP server and the watcher.
Docker may restart the whole process after a crash; failed PG reconciliation
returns 503 / alerts, without restarting or modifying PostgreSQL.
No notification delivery, public ports, or production uptime is implied.
"""
from __future__ import annotations

import argparse
import json
import os
import signal
import threading
from http.server import ThreadingHTTPServer

from exchangeapp.pg_metrics import handler
from monitoring.reconciliation_watchdog import AlertTracker, poll_once


def validate_interval(seconds: float) -> float:
    if type(seconds) not in (int, float) or not 0.2 <= seconds <= 60:
        raise ValueError("interval must be 0.2..60 seconds")
    return float(seconds)


def serve(dsn: str, schema: str, *, interval: float = 5.0,
          port: int = 9108, kafka_bootstrap: str = "",
          kafka_group: str = "tradeloop-pg-projection-v1",
          max_kafka_lag: int | None = None,
          stop: threading.Event | None = None,
          on_sample=None) -> dict:
    validate_interval(interval)
    if not dsn:
        raise ValueError("PostgreSQL DSN required")
    if not 1024 <= port <= 65535:
        raise ValueError("invalid local metrics port")
    if stop is None:
        stop = threading.Event()
    tracker = AlertTracker(max_kafka_lag=max_kafka_lag)
    server = ThreadingHTTPServer(
        ("127.0.0.1", port),
        handler(dsn, schema, kafka_bootstrap, kafka_group),
    )
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    samples = 0
    transitions = []
    try:
        while not stop.is_set():
            if not thread.is_alive():
                raise RuntimeError("local metrics HTTP thread exited unexpectedly")
            state = poll_once("http://127.0.0.1:" + str(server.server_port) + "/metrics", tracker)
            samples += 1
            if state["transition"] in ("firing", "resolved"):
                transitions.append(state["transition"])
            if on_sample is not None:
                on_sample(state)
            else:
                print(json.dumps(state, sort_keys=True), flush=True)
            stop.wait(interval)
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=4)
    return {
        "samples": samples,
        "transitions": transitions,
        "loopback_only": True,
        "outbound_notifications_sent": False,
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dsn", default=os.environ.get("TRADELOOP_PG_DSN"))
    parser.add_argument("--schema", default=os.environ.get("TRADELOOP_PROJECTION_SCHEMA", "tradeloop_primary_projection"))
    parser.add_argument("--port", type=int, default=9108)
    parser.add_argument("--interval", type=float, default=5.0)
    parser.add_argument("--kafka-bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", ""))
    parser.add_argument("--kafka-group", default="tradeloop-pg-projection-v1")
    parser.add_argument("--max-kafka-lag", type=int, default=None)
    args = parser.parse_args()
    stop = threading.Event()
    def request_stop(_signum, _frame):
        stop.set()
    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)
    serve(args.dsn, args.schema, interval=args.interval, port=args.port,
          kafka_bootstrap=args.kafka_bootstrap, kafka_group=args.kafka_group,
          max_kafka_lag=args.max_kafka_lag, stop=stop)


if __name__ == "__main__":
    main()
