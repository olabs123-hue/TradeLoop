"""Disposable PostgreSQL precommit SIGKILL matrix.

Measures confirmation that a simulated incomplete order is rolled back.
This does NOT kill the database server or measure service RTO.
"""
import json
import os
import subprocess
import sys
import time
from pathlib import Path

from exchangeapp.pg_core import PostgresExchange
from exchangeapp.invariants import audit

DSN = os.environ.get("TRADELOOP_PG_DSN")
MATCHER = str(Path(__file__).resolve().parents[1] / "build" / "bounded_matching_session")


def run(rounds=3):
    if not DSN or os.environ.get("TRADELOOP_DISPOSABLE_INTEGRATION") != "1":
        raise RuntimeError("requires disposable CI PostgreSQL (explicit opt-in)")
    x = PostgresExchange(DSN, MATCHER)
    initial = x.state()["state_hash"]
    measurements = []
    for i in range(rounds):
        before = time.monotonic_ns()
        killed = subprocess.run(
            [sys.executable, "-m", "exchangeapp.pg_chaos_kill", DSN,
             MATCHER, "matrix-kill-" + str(i)],
            timeout=35, check=False,
        )
        if killed.returncode != -9:
            raise AssertionError("child must terminate by SIGKILL: " + str(killed.returncode))
        after_kill = time.monotonic_ns()
        current = x.state()["state_hash"]
        invariant = audit(x)
        validated = time.monotonic_ns()
        if current != initial or not invariant["ok"]:
            raise AssertionError("partial PG settlement after client SIGKILL")
        measurements.append({
            "run": i+1,
            "child_lifecycle_ms": round((after_kill-before)/1e6,3),
            "post_kill_read_and_invariant_check_ms": round((validated-after_kill)/1e6,3),
            "unchanged_state_hash": True,
            "invariant_ok": True,
        })
    assert x.replay_audit()["ok"]
    return {
        "scope": "simulated PostgreSQL transaction client-process SIGKILL before COMMIT, not PostgreSQL server or network failure",
        "rounds": rounds,
        "zero_partial_ledger_mutations": True,
        "deterministic_command_replay_ok": True,
        "measurements": measurements,
        "not_measured": "production recovery time, engine failover, consumer kill, PostgreSQL node failover, RTO/RPO",
    }


def main():
    output = Path("benchmark-results/pg-client-kills.json")
    output.parent.mkdir(parents=True,exist_ok=True)
    report = run()
    output.write_text(json.dumps(report,indent=2,sort_keys=True)+"\n")
    print(json.dumps(report,indent=2,sort_keys=True))

if __name__ == "__main__":
    main()
