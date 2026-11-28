"""Disposable PostgreSQL acceptance for the real bounded C++ matcher and auto-retry.

Uses the compiled preallocated matching executable (not a mocked matcher).
A one-shot wrapper SIGKILLs that actual binary on the first invocation, then
execs the healthy binary on the second invocation of the *same* submitted
command history, inside one uncommitted PostgreSQL transaction.

This proves opt-in local automatic subprocess re-invocation for this failure
mode, not HA, persistent-worker supervision, or general production RTO.
"""
from __future__ import annotations

import json
import math
import os
import signal
import tempfile
import time
from pathlib import Path

import psycopg
from psycopg.conninfo import make_conninfo

from exchangeapp.core import TradingError
from exchangeapp.pg_core import PostgresExchange
from exchangeapp.invariants import audit

ROOT = Path(__file__).resolve().parents[1]
DSN = os.environ.get("TRADELOOP_PG_DSN", "")
BOUNDED = ROOT / "build" / "bounded_matching_session"


def schema_dsn(schema: str) -> str:
    with psycopg.connect(DSN, autocommit=True) as conn:
        # Fixed names (not arbitrary user input), disposable localhost DB only.
        conn.execute("DROP SCHEMA IF EXISTS " + schema + " CASCADE")
        conn.execute("CREATE SCHEMA " + schema)
    return make_conninfo(DSN, options="-csearch_path=" + schema)


def seeded(dsn: str, binary: str, *, retries: int = 0):
    exchange = PostgresExchange(dsn, binary, matcher_retries=retries)
    exchange.seed("AutoBuyer", 10000, 0)
    exchange.seed("AutoSeller", 0, 10)
    exchange.place("AutoSeller", "maker", "sell", 100, 4)
    return exchange


def one_shot_wrapper(folder: Path) -> tuple[str, Path, Path]:
    marker = folder / "killed_child.txt"
    restarted = folder / "second_attempt.txt"
    wrapper = folder / "restart-once.py"
    wrapper.write_text(
        "#!/usr/bin/env python3\n"
        "import os, signal, subprocess, sys\n"
        f"binary = {str(BOUNDED)!r}\n"
        f"marker = {str(marker)!r}\n"
        f"restarted = {str(restarted)!r}\n"
        "try:\n"
        "  fd = os.open(marker, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)\n"
        "except FileExistsError:\n"
        "  with open(restarted, 'w', encoding='utf-8') as f: f.write('1')\n"
        "  os.execv(binary, [binary, *sys.argv[1:]])\n"
        "else:\n"
        "  process = subprocess.Popen([binary, *sys.argv[1:]], "
        "stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)\n"
        "  os.kill(process.pid, signal.SIGKILL)\n"
        "  code = process.wait(timeout=10)\n"
        "  with os.fdopen(fd, 'w', encoding='utf-8') as f: f.write(str(code))\n"
        "  sys.exit(137 if code == -signal.SIGKILL else 1)\n",
        encoding="utf-8",
    )
    wrapper.chmod(0o700)
    return str(wrapper), marker, restarted


def run(rounds: int = 3) -> dict:
    if (os.environ.get("TRADELOOP_DISPOSABLE_INTEGRATION") != "1" or
            "localhost:5433" not in DSN):
        raise RuntimeError("requires explicit disposable localhost:5433 PostgreSQL")
    if not BOUNDED.is_file():
        raise RuntimeError("compiled bounded C++ matching executable required")
    if type(rounds) is not int or rounds not in (3, 20):
        raise ValueError("lab requires 3 baseline or 20 extended independent fault trials")

    reference = seeded(schema_dsn("tradeloop_bounded_baseline"), str(BOUNDED))
    expected = reference.place("AutoBuyer", "taker", "buy", 101, 2)
    if len(expected["fills"]) != 1 or not audit(reference)["ok"]:
        raise AssertionError("baseline bounded matcher did not settle exactly once")
    baseline = reference.state()
    times = []
    for index in range(rounds):
        dsn = schema_dsn("tradeloop_bounded_auto_" + str(index))
        with tempfile.TemporaryDirectory(prefix="tradeloop-bounded-automatic-") as temp:
            wrapper, killed, restarted = one_shot_wrapper(Path(temp))
            # Seed through real bounded executable: wrapper only handles the
            # one crossing request, so the initial book is committed and known.
            x = seeded(dsn, str(BOUNDED))
            auto = PostgresExchange(dsn, wrapper, matcher_retries=1, matcher_mode='bounded')
            before = x.state()
            started = time.monotonic()
            result = auto.place("AutoBuyer", "taker", "buy", 101, 2)
            if (not killed.exists() or killed.read_text() != str(-signal.SIGKILL)
                    or not restarted.exists() or restarted.read_text() != "1"):
                raise AssertionError("actual compiled child SIGKILL / automatic restart unverified")
            if len(result["fills"]) != 1 or result["replayed"]:
                raise AssertionError("automatic matcher retry did not settle exactly one fill")
            if not audit(x)["ok"] or not x.replay_audit()["ok"]:
                raise AssertionError("ledger or replay diverged after automatic child retry")
            after = x.state()
            if after["state_hash"] != baseline["state_hash"]:
                raise AssertionError("auto-restarted bounded matcher differs from independent baseline")
            if len(after["fills"]) != len(before["fills"]) + 1:
                raise AssertionError("duplicate or missing settled fill")
            repeat = x.place("AutoBuyer", "taker", "buy", 101, 2)
            if repeat["replayed"] is not True or repeat["fills"]:
                raise AssertionError("idempotency key did not prevent duplicate settlement")
            if x.state()["state_hash"] != after["state_hash"]:
                raise AssertionError("duplicate request changed committed state")
            # Clock includes SIGKILL, automatic re-invocation, committed trade,
            # idempotent repeat and final primary/replay verification.
            times.append(round(time.monotonic() - started, 6))
    if any(not math.isfinite(t) or t < 0 for t in times):
        raise AssertionError("invalid recovery durations")
    report = {
        "scope": "disposable opt-in bounded matcher SIGKILL and re-invocation inside uncommitted PG transaction; fault-request start to verified replay and idempotent repeat, not production service RTO",
        "fault_type": "compiled_bounded_matcher_child_sigkill_before_command_completion",
        "automatic_subprocess_restarts_verified": rounds,
        "reconciled_retries": rounds,
        "zero_ledger_imbalance": True,
        "same_state_hash_as_clean_reference": True,
        "times_seconds": times,
        "max_submit_with_child_restart_seconds": max(times),
        "fault_initiation_to_verified_recovery_seconds": times,
        "p99_submit_with_child_restart_seconds_nearest_rank": max(times),
        "matching_critical_path_allocation_evidence": "independent bounded_matching_session allocation profile; not sampled by this integration test",
        "production_rto_proven": False,
        "general_automatic_ha_proven": False,
    }
    dest = Path("benchmark-results/pg-bounded-auto-matcher-restarts.json")
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2, sort_keys=True))
    return report


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--rounds", type=int, default=3, choices=(3,20))
    run(rounds=parser.parse_args().rounds)
