"""Local-only reconciliation alert evaluation; no outbound notifications.

Alert transitions are evaluated from exact exporter metrics and HTTP status.
This is not a hosted scheduler, Grafana notification channel, or paging system.
"""
from __future__ import annotations

import argparse
import json
import math
import os
import time
from pathlib import Path
import urllib.error
import urllib.request


GAUGES_ZERO = (
    "tradeloop_pg_reconcile_missing_fill_ids",
    "tradeloop_pg_reconcile_invalid_ledger_fills",
    "tradeloop_pg_reconcile_missing_event_ids",
    "tradeloop_pg_reconcile_extra_event_ids",
    "tradeloop_pg_reconcile_account_mismatches",
    "tradeloop_pg_reconcile_mismatched_fill_contents",
)
GAUGES_ONE = ("tradeloop_pg_reconcile_up", "tradeloop_pg_reconcile_ok")


def parse_exposition(body: str) -> dict:
    metrics = {}
    for line in body.splitlines():
        if not line.strip() or line.startswith("#"):
            continue
        parts = line.split()
        if len(parts) != 2 or not parts[0].startswith("tradeloop_"):
            raise ValueError("invalid exporter metric line")
        key, raw = parts
        if key in metrics:
            raise ValueError("duplicate exporter metric")
        try:
            number = float(raw)
        except ValueError as exc:
            raise ValueError("non-numeric exporter metric") from exc
        if not math.isfinite(number):
            raise ValueError("nonfinite exporter metric")
        metrics[key] = number
    return metrics


def assess(status: int, body: str, *, max_kafka_lag: int | None = None) -> dict:
    """Fail-closed for unavailable exporter, missing fields and bad accounting."""
    if max_kafka_lag is not None and (
        type(max_kafka_lag) is not int or max_kafka_lag < 0
    ):
        raise ValueError("max_kafka_lag must be a nonnegative integer")
    if status != 200:
        return {"healthy": False, "reason": "exporter_http_failure", "status": status}
    try:
        metrics = parse_exposition(body)
        required = GAUGES_ONE + GAUGES_ZERO + (
            "tradeloop_pg_reconcile_pending_publisher_events",
        )
        if any(metric not in metrics for metric in required):
            return {"healthy": False, "reason": "missing_reconciliation_metric"}
        if any(metrics[metric] != 1 for metric in GAUGES_ONE):
            return {"healthy": False, "reason": "exporter_or_reconciliation_down"}
        if any(metrics[metric] != 0 for metric in GAUGES_ZERO):
            return {"healthy": False, "reason": "ledger_or_projection_divergence"}
        # A pending publisher event may be transient; do not page on a single
        # pending event, but track backlog separately via Prometheus.
        if max_kafka_lag is not None:
            lag = metrics.get("tradeloop_kafka_projection_offset_lag")
            if lag is None:
                return {"healthy": False, "reason": "missing_kafka_offset_lag"}
            if lag < 0 or int(lag) != lag:
                return {"healthy": False, "reason": "invalid_kafka_offset_lag"}
            if lag > max_kafka_lag:
                return {"healthy": False, "reason": "kafka_offset_lag_high"}
        return {"healthy": True, "reason": "reconciled"}
    except ValueError:
        return {"healthy": False, "reason": "invalid_exporter_metrics"}


class AlertTracker:
    """Require consecutive failed/healthy observations to fire and recover."""

    def __init__(self, failures=2, recoveries=2, max_kafka_lag=None):
        if type(failures) is not int or failures < 1:
            raise ValueError("failures must be positive integer")
        if type(recoveries) is not int or recoveries < 1:
            raise ValueError("recoveries must be positive integer")
        if max_kafka_lag is not None and (
            type(max_kafka_lag) is not int or max_kafka_lag < 0
        ):
            raise ValueError("invalid Kafka lag threshold")
        self.failures = failures
        self.recoveries = recoveries
        self.max_kafka_lag = max_kafka_lag
        self.bad = 0
        self.good = 0
        self.firing = False

    def observe(self, status, body) -> dict:
        observation = assess(status, body, max_kafka_lag=self.max_kafka_lag)
        transition = "unchanged"
        if observation["healthy"]:
            self.good += 1
            self.bad = 0
            if self.firing and self.good >= self.recoveries:
                self.firing = False
                transition = "resolved"
        else:
            self.bad += 1
            self.good = 0
            if not self.firing and self.bad >= self.failures:
                self.firing = True
                transition = "firing"
        return {
            "firing": self.firing,
            "transition": transition,
            "reason": observation["reason"],
            "consecutive_failures": self.bad,
            "consecutive_recoveries": self.good,
            "notification_sent": False,
        }


def poll_once(url: str, tracker: AlertTracker) -> dict:
    # Restrict HTTP scraping to numeric IPv4 loopback, never remote endpoints.
    from urllib.parse import urlsplit
    parsed = urlsplit(url)
    if (parsed.scheme != "http" or parsed.hostname != "127.0.0.1"
            or parsed.path != "/metrics" or parsed.username is not None
            or parsed.password is not None or parsed.query or parsed.fragment):
        raise ValueError("alert watcher only accepts 127.0.0.1 HTTP /metrics")
    try:
        with urllib.request.urlopen(url, timeout=3) as response:
            status, body = response.status, response.read(100_000).decode("utf-8")
    except urllib.error.HTTPError as exc:
        status, body = exc.code, ""
    except (urllib.error.URLError, TimeoutError, UnicodeError):
        status, body = 503, ""
    return tracker.observe(status, body)


def append_local_event(path: Path, event: dict) -> None:
    """Append transition with restrictive permissions and sync before return.

    This is local filesystem recording, NOT a notification to an operator.
    The containing directory must already exist; avoid silently changing
    network destinations or creating directories in privileged locations.
    """
    if not path.is_absolute() or not path.parent.is_dir():
        raise ValueError("alert event path must be absolute and parent must exist")
    payload = (json.dumps(event, sort_keys=True, separators=(",", ":")) + "\\n").encode("utf-8")
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "ab", closefd=False) as file:
            file.write(payload)
            file.flush()
            os.fsync(fd)
    finally:
        os.close(fd)


def main():
    parser = argparse.ArgumentParser(description="Local-only TradeLoop alert evaluator")
    parser.add_argument("--url", default="http://127.0.0.1:9108/metrics")
    parser.add_argument("--seconds", type=int, default=30)
    parser.add_argument("--interval", type=float, default=5.0)
    parser.add_argument("--max-kafka-lag", type=int)
    parser.add_argument("--events-path", type=Path, help="absolute local JSONL path for firing/resolved transitions only")
    args = parser.parse_args()
    if not 1 <= args.seconds <= 3600 or not 0.1 <= args.interval <= 60:
        parser.error("invalid bounded watcher duration or interval")
    tracker = AlertTracker(max_kafka_lag=args.max_kafka_lag)
    deadline = time.monotonic() + args.seconds
    while time.monotonic() < deadline:
        state = poll_once(args.url, tracker)
        print(json.dumps(state, sort_keys=True), flush=True)
        if args.events_path is not None and state["transition"] in ("firing", "resolved"):
            append_local_event(args.events_path, {
                "kind": "reconciliation_alert",
                "transition": state["transition"],
                "reason": state["reason"],
                "utc_epoch_seconds": round(time.time(), 3),
                "notification_sent": False,
            })
        time.sleep(args.interval)


if __name__ == "__main__":
    main()
