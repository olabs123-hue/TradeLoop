"""Repeat real PG-primary -> Redpanda -> PG-projection bot-load experiments.

Each round uses fresh fictional accounts, an independent projection and consumer
group, and a complete reconciliation. No threshold is cherry-picked: every
individual p99 and the range across rounds are exported. This deliberately does
NOT claim steady-state or production p99.
"""
from __future__ import annotations

import argparse
import json
import math
import statistics
from pathlib import Path

from tests.pg_bot_latency import run


def summarize(reports: list[dict], rounds: int, trades_per_bot: int) -> dict:
    if rounds < 2:
        raise ValueError("at least two independent rounds required")
    cohorts = []
    for bots in (4, 8):
        subset = [r for r in reports if r.get("bots") == bots]
        if len(subset) != rounds:
            raise AssertionError(f"expected {rounds} repetitions for {bots} bots")
        if len({r.get("bot_prefix") for r in subset}) != rounds:
            raise AssertionError("rounds must use distinct fictional accounts")
        for r in subset:
            if (r.get("trades_per_bot") != trades_per_bot or
                r.get("fills_observed") != bots * trades_per_bot or
                r.get("full_reconciliation_passed") is not True or
                r.get("clamped_negative_samples") != 0 or
                r.get("valid_nonnegative_lag_samples", 0) < 1 or
                r.get("baseline_reconciliation_passed") is not True or
                r.get("baseline_primary_events") != r.get("baseline_projected_events") or
                type(r.get("baseline_replay_seconds")) not in (int, float) or
                not math.isfinite(r["baseline_replay_seconds"]) or
                r["baseline_replay_seconds"] < 0):
                raise AssertionError("invalid or incomplete individual bot-load experiment")
        p99s = [r.get("p99_ms") for r in subset]
        if any(type(p) not in (int, float) or not math.isfinite(p) or p < 0 for p in p99s):
            raise AssertionError("invalid p99 samples")
        cohorts.append({
            "bots": bots,
            "rounds": rounds,
            "fills_each_round": bots * trades_per_bot,
            "fills_total": bots * trades_per_bot * rounds,
            "individual_p99_ms": p99s,
            "median_round_p99_ms": round(statistics.median(p99s), 3),
            "worst_round_p99_ms": max(p99s),
            "best_round_p99_ms": min(p99s),
            "range_ms": round(max(p99s) - min(p99s), 3),
            "all_reconciled": True,
            "historical_replay_completed_before_timing": True,
            "per_round_baseline_seconds": [
                r["baseline_replay_seconds"] for r in subset
            ],
            "preexisting_primary_events_each_round": [
                r["baseline_primary_events"] for r in subset
            ],
        })
    return {
        "schema_version": 1,
        "scope": "repeated short synthetic workloads; one disposable PG/Redpanda host; reset projection per round",
        "total_rounds": rounds * len(cohorts),
        "all_accounts_and_ledger_reconciled": True,
        "cohorts": cohorts,
        "sample_method": "per-fill order-return-to-projection, nearest-rank p99 for nonnegative observed samples",
        "production_slo_proven": False,
        "limitations": (
            "round-to-round p99 varies with CI scheduling and replay backlog; "
            "no controlled steady-state arrival rate, service SLA, scale-out or online deployment"
        ),
    }


def execute(rounds: int = 3, trades_per_bot: int = 8) -> dict:
    if not 2 <= rounds <= 5:
        raise ValueError("rounds must be 2..5")
    if not 1 <= trades_per_bot <= 20:
        raise ValueError("trades per bot must be 1..20")
    reports = []
    for bots in (4, 8):
        for sequence in range(rounds):
            prefix = f"Rep{bots}R{sequence}X"
            result = run(
                bots=bots, trades_per_bot=trades_per_bot, timeout=120,
                bot_prefix=prefix,
            )
            reports.append(result)
            print(json.dumps({
                "bots": bots, "round": sequence + 1,
                "fills": result["fills_observed"],
                "p99_ms": result["p99_ms"],
                "operation_p99_ms": {
                    key: item["p99_ms"]
                    for key, item in result["stage_operation_timings_ms"].items()
                },
                "reconciled": result["full_reconciliation_passed"],
            }), flush=True)
    summary = summarize(reports, rounds, trades_per_bot)
    summary["individual_runs"] = reports
    return summary


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--trades-per-bot", type=int, default=8)
    parser.add_argument("--output", type=Path,
                        default=Path("benchmark-results/pg-bot-repeatability.json"))
    args = parser.parse_args()
    result = execute(args.rounds, args.trades_per_bot)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    print(json.dumps({
        key: value for key, value in result.items() if key != "individual_runs"
    }, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
