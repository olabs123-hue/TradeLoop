"""Disposable CI: SIGKILL PostgreSQL server with a fictional fill uncommitted.

Child pauses within the SAME PostgresExchange place() transaction after settle()
has written fills, ledger and events but before commit. Parent kills the disposable
database container, verifies rollback on restart, retries and reconciles.
NOT production power-loss/PITR/HA testing.
"""
from __future__ import annotations
import json
import os
import select
import subprocess
import sys
import time
from pathlib import Path

from exchangeapp.pg_core import PostgresExchange
from exchangeapp.invariants import audit

DSN = os.environ.get("TRADELOOP_PG_DSN", "")
MATCHER = str(Path(__file__).resolve().parents[1]/"build"/"bounded_matching_session")
COMPOSE = ["docker","compose","-f","compose.full.yml"]


def require_disposable():
    if (os.environ.get("TRADELOOP_DISPOSABLE_INTEGRATION") != "1" or
        "localhost:5433" not in DSN):
        raise RuntimeError("requires disposable localhost PostgreSQL integration")


def child():
    require_disposable()
    x = PostgresExchange(DSN, MATCHER)
    original_settle = x.settle
    def pause_after_writes(db, fill):
        result = original_settle(db, fill)
        print("TRADELOOP_UNCOMMITTED_FILL_READY", flush=True)
        time.sleep(90)
        return result
    x.settle = pause_after_writes
    x.place("MidtxBuyer", "crash-buy", "buy", 101, 1)
    raise RuntimeError("database unexpectedly committed after injected pause")


def run():
    require_disposable()
    x = PostgresExchange(DSN, MATCHER)
    x.seed("MidtxBuyer", 1000, 0)
    x.seed("MidtxSeller", 0, 2)
    x.place("MidtxSeller", "sell", "sell", 100, 2)
    before = x.state()["state_hash"]
    baseline_fills = len(x.state()["fills"])
    proc = subprocess.Popen([sys.executable,"-m","tests.pg_midtx_server_kill","child"],
                            stdout=subprocess.PIPE, stderr=None, text=True, bufsize=1)
    kill_attempted = False
    started = None
    try:
        ready, _, _ = select.select([proc.stdout], [], [], 30)
        if not ready:
            raise TimeoutError("child did not produce pre-commit fill marker")
        marker = proc.stdout.readline().strip()
        if marker != "TRADELOOP_UNCOMMITTED_FILL_READY":
            raise AssertionError("unexpected child marker: " + marker)
        started = time.monotonic()
        # Unlike graceful stop, SIGKILL interrupts the DB with a write transaction open.
        kill_attempted = True
        subprocess.run(COMPOSE+["kill","-s","SIGKILL","postgres"], check=True, timeout=40)
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.wait(timeout=10)
        if kill_attempted:
            subprocess.run(COMPOSE+["up","-d","postgres"], check=True, timeout=60)
    deadline = time.monotonic() + 45
    while True:
        try:
            state = x.state()
            break
        except Exception:
            if time.monotonic() > deadline:
                raise TimeoutError("PostgreSQL WAL restart not usable")
            time.sleep(.3)
    if state["state_hash"] != before or len(state["fills"]) != baseline_fills:
        raise AssertionError("uncommitted fill survived PostgreSQL SIGKILL")
    if not audit(x)["ok"]:
        raise AssertionError("ledger imbalanced after PostgreSQL server crash")
    recovered = time.monotonic()
    retried = x.place("MidtxBuyer", "crash-buy", "buy", 101, 1)
    if len(retried["fills"]) != 1:
        raise AssertionError("order retry did not settle exactly one fill")
    if not audit(x)["ok"] or not x.replay_audit()["ok"]:
        raise AssertionError("post-crash retry or replay invariant failed")
    report = {
        "scope":"disposable Docker PG SIGKILL after fictional ledger writes before COMMIT",
        "server_killed_mid_transaction":True,
        "uncommitted_fill_rolled_back":True,
        "unchanged_precrash_hash":True,
        "postrestart_retry_settled_once":True,
        "postrestart_ledger_and_replay_ok":True,
        "kill_to_verified_old_state_seconds":round(recovered-started,3),
        "not_proven":"real host power loss, shared storage, automatic multi-node HA, production RTO/RPO or secure public deployment",
    }
    return report


def main():
    if len(sys.argv)>1 and sys.argv[1]=="child":
        child()
        return
    result=run()
    output=Path("benchmark-results/pg-midtransaction-crash.json")
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(result,indent=2,sort_keys=True)+"\n")
    print(json.dumps(result,indent=2,sort_keys=True))


if __name__ == "__main__":
    main()
