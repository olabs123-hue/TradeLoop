"""Verify repeated independent reconstructions from committed PostgreSQL events.

Each trial independently deserializes and shuffles a *complete* committed event
snapshot before reconstructing canonical account, order, fill and ledger state.
This does not recreate Kafka offsets, rebuild a PostgreSQL server, or prove RTO.
"""
from __future__ import annotations

import argparse
import copy
import json
import os
import random
import time
from pathlib import Path

from exchangeapp.event_replay import rebuild
from exchangeapp.pg_core import PostgresExchange

DSN = os.environ.get("TRADELOOP_PG_DSN")
MATCHER = str(Path(__file__).resolve().parents[1] / "build" / "bounded_matching_session")


def run(trials: int = 25):
    if os.environ.get("TRADELOOP_DISPOSABLE_INTEGRATION") != "1" or not DSN:
        raise RuntimeError("requires an explicit disposable integration database")
    if not 1 <= trials <= 100:
        raise ValueError("trials must be in 1..100")
    primary = PostgresExchange(DSN, MATCHER)
    snapshot = primary.state()
    if not snapshot["events"] or not snapshot["fills"]:
        raise AssertionError("must test a committed event stream with settled fills")
    expected = snapshot["state_hash"]
    canonical = {name:snapshot[name] for name in ("accounts","orders","fills","ledger")}
    reports = []
    for seed in range(trials):
        start = time.perf_counter_ns()
        # Independent object graphs / decoder state on every trial.
        serialized = json.dumps(copy.deepcopy(snapshot["events"]))
        events = json.loads(serialized)
        random.Random(20261126 + seed).shuffle(events)
        replay = rebuild(events)
        elapsed = round((time.perf_counter_ns() - start) / 1e6, 3)
        if replay["state_hash"] != expected or replay["canonical"] != canonical:
            raise AssertionError("replay diverged at trial " + str(seed))
        reports.append({
            "trial": seed + 1, "state_hash_equal": True,
            "accounts_equal": True, "orders_equal": True,
            "fills_equal": True, "ledger_equal": True,
            "replay_ms": elapsed,
        })
    return {
        "scope": "complete committed event snapshot independently parsed and shuffled, no Kafka offset or database-server rebuild",
        "trials": trials,
        "events_per_trial": len(snapshot["events"]),
        "fills_per_trial": len(snapshot["fills"]),
        "expected_state_hash": expected,
        "matching_state_hashes": len(reports),
        "all_balances_positions_and_ledger_equal": True,
        "details": reports,
        "not_proven": "full Kafka topic history recovery in a new cluster, recovery time, broker partitioning, production HA",
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--trials", type=int, default=25)
    parser.add_argument("--output", type=Path, default=Path("benchmark-results/pg-event-replays.json"))
    args = parser.parse_args()
    report = run(args.trials)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    print(json.dumps({
        key: value for key, value in report.items() if key != "details"
    }, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
