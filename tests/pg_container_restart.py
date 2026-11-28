"""Disposable Docker-only PostgreSQL stop/restart persistence drill.

No writes are performed while PostgreSQL is offline, and this is NOT a test
of mid-COMMIT server crashes or production high availability.
"""
from __future__ import annotations
import json
import os
import subprocess
import time
from pathlib import Path

from exchangeapp.pg_core import PostgresExchange
from exchangeapp.invariants import audit

DSN = os.environ.get("TRADELOOP_PG_DSN", "")
MATCHER = str(Path(__file__).resolve().parents[1]/"build"/"bounded_matching_session")
COMPOSE = ["docker", "compose", "-f", "compose.full.yml"]


def run(rounds=3):
    if (os.environ.get("TRADELOOP_DISPOSABLE_INTEGRATION") != "1" or
        "localhost:5433" not in DSN):
        raise RuntimeError("refusing container stop outside explicit disposable local integration")
    x = PostgresExchange(DSN, MATCHER)
    x.seed("RestartBuyer", 1000, 0)
    x.seed("RestartSeller", 0, rounds + 2)
    timings = []
    for i in range(rounds):
        x.place("RestartSeller", "sell-"+str(i), "sell", 100, 1)
        settled = x.place("RestartBuyer", "buy-"+str(i), "buy", 101, 1)
        if len(settled["fills"]) != 1:
            raise AssertionError("expected one settled synthetic fill")
        before = x.state()["state_hash"]
        begin = time.monotonic()
        stopped = False
        try:
            subprocess.run(COMPOSE+["stop", "postgres"], check=True, timeout=45)
            stopped = True
            try:
                x.state()
            except Exception:
                pass
            else:
                raise AssertionError("PostgreSQL answered unexpectedly after stop")
        finally:
            if stopped:
                subprocess.run(COMPOSE+["up","-d","postgres"], check=True, timeout=60)
        deadline = time.monotonic()+45
        while True:
            try:
                current = x.state()
                break
            except Exception:
                if time.monotonic() >= deadline:
                    raise TimeoutError("PostgreSQL did not recover after local container restart")
                time.sleep(.3)
        if current["state_hash"] != before:
            raise AssertionError("committed ledger changed after PostgreSQL restart")
        if not audit(x)["ok"]:
            raise AssertionError("ledger invariant failed after database restart")
        timings.append({
            "round": i+1,
            "stop_to_verified_restore_seconds": round(time.monotonic()-begin,3),
            "unchanged_committed_state_hash": True,
            "ledger_balanced": True,
        })
    if not x.replay_audit()["ok"]:
        raise AssertionError("command replay failed after database restarts")
    return {
        "scope":"three intentional container stop/restart cycles in one disposable PostgreSQL node",
        "cycles":rounds,
        "timings":timings,
        "zero_committed_ledger_mutations":True,
        "deterministic_replay_verified":True,
        "not_proven":"crash during COMMIT, automatic failover, production RTO, PITR, power loss or multi-node HA",
    }


def main():
    result = run()
    dest=Path("benchmark-results/postgres-container-restart.json")
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text(json.dumps(result,indent=2,sort_keys=True)+"\n")
    print(json.dumps(result,indent=2,sort_keys=True))


if __name__ == "__main__":
    main()
