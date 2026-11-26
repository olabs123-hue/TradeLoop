"""Paired, local SQLite settlement correctness and performance comparison.

No network, Kafka or PostgreSQL is involved. CI enforces correctness only,
not a noisy hosted-runner latency target.
"""
from __future__ import annotations

import argparse
import json
import os
import platform
import statistics
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

from exchangeapp.core import Exchange
from exchangeapp.fenced_sqlite import FencedSQLiteExchange
from exchangeapp.invariants import audit


def trial(mode: str, matcher: str, trades: int) -> dict:
    cls = FencedSQLiteExchange if mode == "fenced" else Exchange
    with tempfile.TemporaryDirectory(prefix="tradeloop-paired-") as tmp:
        ex = cls(str(Path(tmp) / "exchange.sqlite3"), matcher)
        try:
            ex.seed("Buyer", trades * 200, 0)
            ex.seed("Seller", 0, trades)
            durations = []
            start = time.perf_counter_ns()
            for i in range(trades):
                tick = time.perf_counter_ns()
                ex.place("Seller", f"s-{i}", "sell", 100, 1)
                outcome = ex.place("Buyer", f"b-{i}", "buy", 102, 1)
                assert len(outcome["fills"]) == 1, (mode, i, outcome)
                durations.append((time.perf_counter_ns() - tick) / 1_000_000)
            elapsed_ms = (time.perf_counter_ns() - start) / 1_000_000
            state = ex.state()
            invariant = audit(ex)
            replay = ex.replay_audit()
            assert invariant["ok"], (mode, invariant)
            assert replay["ok"], (mode, replay)
            assert len(state["fills"]) == trades
            assert len(state["ledger"]) == 4 * trades
            return {
                "mode": mode,
                "trades": trades,
                "elapsed_ms": round(elapsed_ms, 3),
                "trades_per_second": round(1000 * trades / elapsed_ms, 3),
                "pair_p50_ms": round(statistics.median(durations), 3),
                "state_hash": state["state_hash"],
                "fills": len(state["fills"]),
                "ledger_entries": len(state["ledger"]),
                "invariant_ok": True,
                "replay_ok": True,
            }
        finally:
            if isinstance(ex, FencedSQLiteExchange):
                ex.close()


def run(matcher: str, trades: int, repeats: int) -> dict:
    if not 1 <= trades <= 1000 or not 1 <= repeats <= 10:
        raise ValueError("trades must be 1..1000 and repeats 1..10")
    pairs = []
    for i in range(repeats):
        # Alternate order to reduce systematic first-run bias.
        modes = ("default", "fenced") if i % 2 == 0 else ("fenced", "default")
        results = {mode: trial(mode, matcher, trades) for mode in modes}
        cold, warm = results["default"], results["fenced"]
        assert cold["state_hash"] == warm["state_hash"], (
            f"settlement divergence in pair {i + 1}", cold, warm
        )
        assert (cold["fills"], cold["ledger_entries"]) == (
            warm["fills"], warm["ledger_entries"]
        )
        pairs.append({
            "pair": i + 1,
            "run_order": list(modes),
            "default": cold,
            "fenced": warm,
            "elapsed_ratio_default_over_fenced": round(
                cold["elapsed_ms"] / warm["elapsed_ms"], 4
            ),
        })
    return {
        "schema_version": 1,
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "source_commit": os.environ.get("GITHUB_SHA", "unrecorded-local"),
        "platform": platform.platform(),
        "python": platform.python_version(),
        "cpu_logical_count": os.cpu_count(),
        "scope": "single-host sequential SQLite fictional trades; matching + local ledger; excludes REST, Kafka, PostgreSQL and network",
        "unit": "one trade = one resting sell and one crossing buy",
        "trades_per_pair": trades,
        "paired_trials": repeats,
        "correctness": "each mode passes ledger/replay checks; exact final state hashes agree",
        "speedup_is_a_ci_gate": False,
        "median_elapsed_ratio": round(
            statistics.median(p["elapsed_ratio_default_over_fenced"] for p in pairs), 4
        ),
        "pairs": pairs,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--matcher", default="./build/matching_session")
    parser.add_argument("--trades", type=int, default=40)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--output", default="")
    args = parser.parse_args()
    if not Path(args.matcher).is_file():
        parser.error("compiled matching_session executable not found")
    try:
        report = run(args.matcher, args.trades, args.repeats)
    except ValueError as exc:
        parser.error(str(exc))
    if args.output:
        path = Path(args.output)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    print(json.dumps({
        "scope": report["scope"],
        "paired_trials": report["paired_trials"],
        "median_elapsed_ratio": report["median_elapsed_ratio"],
        "correctness": report["correctness"],
    }, indent=2))


if __name__ == "__main__":
    main()
