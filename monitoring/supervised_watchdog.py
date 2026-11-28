"""Single-host, local-only watchdog process supervisor.

Restart a failed Python reconciliation watcher with a finite crash budget.
A normal one-hour watcher rotation does not consume the crash budget. This
does not restart Kafka, PostgreSQL, Prometheus, or the operating system, and
does not deliver remote alerts. It runs only while the host supervisor runs.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

from .reconciliation_watchdog import append_local_event


def supervise(*, url: str, events_path: Path, pid_log: Path, duration: float = 0,
              interval: float = 5, max_crashes: int = 3, restart_delay: float = .2,
              max_kafka_lag: int | None = None):
    if (type(duration) not in (int, float) or duration < 0 or duration > 86400 or
            type(interval) not in (int, float) or not .1 <= interval <= 60 or
            type(max_crashes) is not int or not 0 <= max_crashes <= 100 or
            type(restart_delay) not in (int, float) or not .05 <= restart_delay <= 10):
        raise ValueError("invalid supervisor duration, interval or crash policy")
    if max_kafka_lag is not None and (
            type(max_kafka_lag) is not int or max_kafka_lag < 0):
        raise ValueError("invalid Kafka lag limit")
    if not events_path.is_absolute() or not pid_log.is_absolute():
        raise ValueError("local output file paths must be absolute")
    if not events_path.parent.is_dir() or not pid_log.parent.is_dir():
        raise ValueError("local output parents must already exist")
    from urllib.parse import urlsplit
    parsed = urlsplit(url)
    if (parsed.scheme != "http" or parsed.hostname != "127.0.0.1" or
            parsed.path != "/metrics" or parsed.query or parsed.fragment or
            parsed.username is not None or parsed.password is not None):
        raise ValueError("watcher endpoint must be loopback /metrics")

    deadline = time.monotonic() + duration if duration else None
    crashes = 0
    restarts = 0
    child = None
    try:
        while deadline is None or time.monotonic() < deadline:
            args = [
                sys.executable, "-m", "monitoring.reconciliation_watchdog",
                "--url", url, "--seconds", "3600", "--interval", str(interval),
                "--events-path", str(events_path),
            ]
            if max_kafka_lag is not None:
                args.extend(["--max-kafka-lag", str(max_kafka_lag)])
            # Fixed program and fixed module: never execute user-supplied commands.
            child = subprocess.Popen(args, stdout=subprocess.DEVNULL)
            append_local_event(pid_log, {
                "kind": "watchdog_started", "pid": child.pid, "restart_number": restarts,
            })
            while child.poll() is None and (deadline is None or time.monotonic() < deadline):
                time.sleep(.05)
            if deadline is not None and time.monotonic() >= deadline:
                break
            exit_code = child.wait()
            child = None
            if exit_code != 0:
                crashes += 1
                if crashes > max_crashes:
                    raise RuntimeError("local watchdog crash restart budget exceeded")
            restarts += 1
            append_local_event(pid_log, {
                "kind": "watchdog_restarting", "exit_code": exit_code,
                "crash_count": crashes, "restart_number": restarts,
            })
            time.sleep(restart_delay)
        return {"watchdog_restarts": restarts, "crash_restarts": crashes,
                "remote_notification_delivery_proven": False,
                "host_high_availability_proven": False}
    finally:
        if child is not None and child.poll() is None:
            child.terminate()
            try:
                child.wait(timeout=3)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait(timeout=3)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default="http://127.0.0.1:9108/metrics")
    parser.add_argument("--events-path", type=Path, required=True)
    parser.add_argument("--pid-log", type=Path, required=True)
    parser.add_argument("--duration", type=float, default=0,
                        help="0 keeps supervising until the host process is stopped")
    parser.add_argument("--interval", type=float, default=5.0)
    parser.add_argument("--max-crashes", type=int, default=3)
    parser.add_argument("--restart-delay", type=float, default=.2)
    parser.add_argument("--max-kafka-lag", type=int)
    args = parser.parse_args()
    report = supervise(
        url=args.url, events_path=args.events_path, pid_log=args.pid_log,
        duration=args.duration, interval=args.interval, max_crashes=args.max_crashes,
        restart_delay=args.restart_delay, max_kafka_lag=args.max_kafka_lag
    )
    print(json.dumps(report, sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
