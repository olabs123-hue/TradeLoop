"""Disposable-only PostgreSQL container restart controller and acceptance drill.

The controller runs in a separate TEST HARNESS process, observes an actual
unreachable local PostgreSQL database, and invokes the existing single-node
Docker Compose restart. No permanent service, production HA or failover.
"""
from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import psycopg
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from exchangeapp.pg_core import PostgresExchange
from exchangeapp.invariants import audit

ROOT = Path(__file__).resolve().parents[1]
MATCHER = ROOT / "build" / "bounded_matching_session"
COMPOSE = ["docker", "compose", "-f", str(ROOT / "compose.full.yml")]
DSN = os.environ.get("TRADELOOP_PG_DSN", "")


def require_disposable(dsn: str) -> None:
    if os.environ.get("TRADELOOP_DISPOSABLE_INTEGRATION") != "1":
        raise RuntimeError("explicit disposable integration flag required")
    # Docker restart is intentionally disabled on any other host or account.
    parts = conninfo_to_dict(dsn)
    if (parts.get("host") not in ("localhost", "127.0.0.1") or
            parts.get("port") != "5433" or
            parts.get("dbname") != "tradeloop" or
            parts.get("user") != "tradeloop"):
        raise RuntimeError("only disposable local TradeLoop PostgreSQL may be restarted")
    if not MATCHER.is_file():
        raise RuntimeError("compiled local C++ matching binary missing")


def available() -> bool:
    try:
        with psycopg.connect(DSN, connect_timeout=1) as conn:
            return conn.execute("SELECT 1").fetchone()[0] == 1
    except psycopg.Error:
        return False


def worker(ready: Path, report: Path, timeout: float = 65) -> None:
    require_disposable(DSN)
    if not available():
        raise RuntimeError("controller must observe healthy DB before arming")
    ready.write_text("armed\n", encoding="utf-8")
    deadline = time.monotonic() + timeout
    failures = 0
    while time.monotonic() < deadline:
        if available():
            failures = 0
        else:
            failures += 1
            if failures >= 2:
                detected = time.monotonic()
                subprocess.run(COMPOSE + ["up", "-d", "postgres"],
                               check=True, timeout=45)
                while time.monotonic() < deadline:
                    if available():
                        result = {
                            "controller_detected_database_failure": True,
                            "controller_started_existing_local_postgres": True,
                            "detection_to_sql_ready_seconds": round(time.monotonic() - detected, 6),
                            "production_high_availability_proven": False,
                        }
                        report.write_text(json.dumps(result, sort_keys=True) + "\n",
                                          encoding="utf-8")
                        return
                    time.sleep(.2)
                raise TimeoutError("disposable PostgreSQL did not become SQL-ready")
        time.sleep(.1)
    raise TimeoutError("did not observe a PostgreSQL outage")


def wait_for_file(path: Path, proc: subprocess.Popen, seconds: float) -> None:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if path.exists():
            return
        if proc.poll() is not None:
            raise AssertionError("controller exited without required state: " + str(proc.returncode))
        time.sleep(.1)
    raise TimeoutError("controller marker timed out")


def run(rounds: int = 3) -> dict:
    require_disposable(DSN)
    if type(rounds) is not int or rounds not in (3, 20):
        raise ValueError("require 3 baseline or 20 extended trials")
    # Only a fixed, disposable schema is reset.
    with psycopg.connect(DSN, autocommit=True) as pg:
        pg.execute("DROP SCHEMA IF EXISTS tradeloop_auto_restart_lab CASCADE")
        pg.execute("CREATE SCHEMA tradeloop_auto_restart_lab")
    isolated = make_conninfo(DSN, options="-csearch_path=tradeloop_auto_restart_lab")
    exchange = PostgresExchange(isolated, str(MATCHER))
    exchange.seed("AutoDbBuyer", 10000, 0)
    exchange.seed("AutoDbSeller", 0, max(8, rounds + 2))
    timings = []
    for idx in range(rounds):
        exchange.place("AutoDbSeller", "resting-" + str(idx), "sell", 100, 1)
        previous = exchange.state()
        with tempfile.TemporaryDirectory(prefix="tradeloop-pg-controller-") as directory:
            folder = Path(directory)
            ready, report = folder / "ready", folder / "report.json"
            controller = subprocess.Popen(
                [sys.executable, "-m", "tests.pg_auto_restart_lab", "worker",
                 "--ready", str(ready), "--report", str(report)],
                cwd=str(ROOT))
            killed = False
            try:
                wait_for_file(ready, controller, 15)
                started = time.monotonic()
                # Actual single-node PostgreSQL process exits. No manual up
                # call in the test parent: the controller detects/restarts it.
                subprocess.run(COMPOSE + ["kill", "-s", "SIGKILL", "postgres"],
                               check=True, timeout=40)
                killed = True
                wait_for_file(report, controller, 75)
                controller.wait(timeout=5)
                if controller.returncode:
                    raise AssertionError("controller did not exit successfully")
                evidence = json.loads(report.read_text(encoding="utf-8"))
                if not (evidence.get("controller_detected_database_failure") is True and
                        evidence.get("controller_started_existing_local_postgres") is True):
                    raise AssertionError("database restart was not verified")
                after = exchange.state()
                if after["state_hash"] != previous["state_hash"]:
                    raise AssertionError("committed PostgreSQL state changed across restart")
                if not audit(exchange)["ok"] or not exchange.replay_audit()["ok"]:
                    raise AssertionError("ledger/replay mismatch across local DB restart")
                executed = exchange.place("AutoDbBuyer", "taker-" + str(idx), "buy", 101, 1)
                if len(executed["fills"]) != 1:
                    raise AssertionError("post-recovery order did not settle exactly once")
                after_commit = exchange.state()["state_hash"]
                duplicate = exchange.place("AutoDbBuyer", "taker-" + str(idx), "buy", 101, 1)
                if duplicate["replayed"] is not True or duplicate["fills"]:
                    raise AssertionError("post-recovery request was not idempotent")
                if (exchange.state()["state_hash"] != after_commit or
                        not audit(exchange)["ok"] or not exchange.replay_audit()["ok"]):
                    raise AssertionError("post-recovery duplicate changed the ledger")
                timings.append({
                    "round": idx + 1,
                    "kill_command_start_to_verified_sql_and_ledger_seconds": round(
                        time.monotonic() - started, 6),
                    "fault_initiation_to_verified_recovery_seconds": round(time.monotonic() - started, 6),
                    "detection_to_sql_ready_seconds": evidence["detection_to_sql_ready_seconds"],
                    "committed_state_preserved": True,
                    "postrestart_fill_settled_once": True,
                    "idempotent_duplicate_no_effect": True,
                })
            finally:
                if controller.poll() is None:
                    controller.terminate()
                    try:
                        controller.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        controller.kill()
                        controller.wait(timeout=5)
                if killed and not available():
                    # CI teardown safety: revive disposable PostgreSQL even if
                    # the controller failed, but do not count this as recovery.
                    subprocess.run(COMPOSE + ["up", "-d", "postgres"],
                                   check=True, timeout=45)

    output = {
        "scope": "test-harness controller automatically restarts one disposable PostgreSQL Docker container after SIGKILL; no in-flight transaction during the new drill",
        "trials": rounds,
        "all_controller_restarts_verified": True,
        "all_committed_state_and_replay_verified": True,
        "zero_ledger_imbalance": True,
        "timings": timings,
        "fault_initiation_to_verified_recovery_seconds": [t["fault_initiation_to_verified_recovery_seconds"] for t in timings],
        "maximum_kill_command_start_to_verified_sql_and_ledger_seconds": max(
            x["kill_command_start_to_verified_sql_and_ledger_seconds"] for x in timings),
        "production_postgresql_failover_proven": False,
        "production_rto_proven": False,
    }
    destination = Path("benchmark-results/postgres-controller-restart.json")
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(json.dumps(output, indent=2, sort_keys=True) + "\n",
                           encoding="utf-8")
    print(json.dumps(output, indent=2, sort_keys=True))
    return output


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["worker", "run"])
    parser.add_argument("--ready", type=Path)
    parser.add_argument("--report", type=Path)
    parser.add_argument("--rounds", type=int, default=3, choices=(3,20))
    args = parser.parse_args()
    if args.mode == "worker":
        if args.ready is None or args.report is None:
            parser.error("worker requires --ready and --report")
        worker(args.ready, args.report)
    else:
        run(rounds=args.rounds)


if __name__ == "__main__":
    main()
