"""Dispose-only: SIGKILL the actual compiled C++ matcher child mid-request.

A wrapper starts the genuine C++ binary with stdin held open and kills its PID
before the command stream can complete. The PostgreSQL request must rollback,
and a deliberate new request using the healthy engine must settle exactly once.
Not an automatic engine supervisor, failover, uniform RTO or real trading.
"""
from __future__ import annotations

import json
import os
import tempfile
import time
from pathlib import Path

import psycopg
from psycopg.conninfo import make_conninfo

from exchangeapp.core import TradingError
from exchangeapp.invariants import audit
from exchangeapp.pg_core import PostgresExchange

DSN = os.environ.get("TRADELOOP_PG_DSN", "")
MATCHER = str(Path(__file__).resolve().parents[1] / "build" / "bounded_matching_session")


def run():
    if (os.environ.get("TRADELOOP_DISPOSABLE_INTEGRATION") != "1"
            or "localhost:5433" not in DSN):
        raise RuntimeError("only disposable localhost:5433 PostgreSQL tests allowed")
    if not Path(MATCHER).is_file():
        raise RuntimeError("actual compiled C++ matcher missing")

    # Isolate this drill from the shared Kafka/broker-outage market state.
    # Only the explicitly disposable localhost database permits schema reset.
    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute("DROP SCHEMA IF EXISTS tradeloop_matcher_crash CASCADE")
        conn.execute("CREATE SCHEMA tradeloop_matcher_crash")
    isolated_dsn = make_conninfo(
        DSN, options="-csearch_path=tradeloop_matcher_crash"
    )
    exchange = PostgresExchange(isolated_dsn, MATCHER)
    exchange.seed("KillMatcherBuyer", 1000, 0)
    exchange.seed("KillMatcherSeller", 0, 2)
    exchange.place("KillMatcherSeller", "resting-sell", "sell", 100, 1)
    original_hash = exchange.state()["state_hash"]
    before_fills = len(exchange.state()["fills"])

    with tempfile.TemporaryDirectory(prefix="tradeloop-matcher-crash-") as dirname:
        marker = Path(dirname) / "matcher_exit_code.txt"
        wrapper = Path(dirname) / "kill_child.py"
        wrapper.write_text(
            "#!/usr/bin/env python3\n"
            "import os, signal, subprocess, sys\n"
            f"engine = {MATCHER!r}\n"
            f"marker = {str(marker)!r}\n"
            "process = subprocess.Popen([engine, *sys.argv[1:]], stdin=subprocess.PIPE, "
            "stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)\n"
            "os.kill(process.pid, signal.SIGKILL)\n"
            "exit_code = process.wait(timeout=10)\n"
            "with open(marker, 'w', encoding='utf-8') as output:\n"
            "    output.write(str(exit_code))\n"
            "sys.exit(137 if exit_code == -signal.SIGKILL else 1)\n",
            encoding="utf-8",
        )
        wrapper.chmod(0o700)
        dying = PostgresExchange(isolated_dsn, str(wrapper), matcher_mode='bounded')
        # Common timing boundary: start of the failed request, not SIGKILL instant.
        failed_request_started = time.monotonic()
        try:
            dying.place("KillMatcherBuyer", "retry-after-engine-kill", "buy", 101, 1)
        except TradingError as exc:
            if getattr(exc, "status", 503) != 503:
                raise AssertionError("wrong matcher failure status") from exc
        else:
            raise AssertionError("matcher process death unexpectedly committed order")
        if not marker.is_file() or marker.read_text() != "-9":
            raise AssertionError("real C++ matcher child was not verified SIGKILLed")
    failed_state = exchange.state()
    if failed_state["state_hash"] != original_hash or len(failed_state["fills"]) != before_fills:
        raise AssertionError("partial settlement survived killed C++ child")
    if not audit(exchange)["ok"]:
        raise AssertionError("ledger invalid after matcher SIGKILL")

    recovery_start = time.monotonic()
    retry = exchange.place("KillMatcherBuyer", "retry-after-engine-kill", "buy", 101, 1)
    if len(retry["fills"]) != 1 or not audit(exchange)["ok"] or not exchange.replay_audit()["ok"]:
        raise AssertionError("healthy C++ matcher retry failed accounting/replay")
    if len(exchange.state()["fills"]) != before_fills + 1:
        raise AssertionError("duplicate settlement after matcher process death")
    request_to_verified_retry = round(time.monotonic() - failed_request_started, 3)
    return {
        "scope": "real compiled C++ matcher child SIGKILL before input completed; explicit local retry",
        "failed_request_start_to_verified_retry_seconds": request_to_verified_retry,
        "crash_detection_to_verified_recovery_proven": False,
        "matcher_child_sigkill_confirmed": True,
        "failure_transaction_rolled_back": True,
        "state_hash_unchanged_after_failure": True,
        "healthy_matcher_manual_retry_settled_once": True,
        "ledger_and_replay_ok": True,
        "restart_and_verified_retry_seconds": round(time.monotonic() - recovery_start, 3),
        "production_automatic_failover_proven": False,
    }


def main():
    result = run()
    output = Path("benchmark-results/matcher-child-kill.json")
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
