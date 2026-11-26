"""Repeated rate-paced fictional trading through real PG/Kafka/PG.

Distinct from the existing burst/ABBA tests. The 200 ms per-bot target
paces *closed-loop* order starts; it is not an open-loop sustained load SLO.
"""
from __future__ import annotations

import argparse
import json
import math
import statistics
from pathlib import Path
from tests.pg_bot_latency import run


def summarize(reports, *, trades_per_bot=20, pace_ms=200):
    if len(reports) != 6:
        raise AssertionError("requires six paced independent cohorts")
    cohorts = []
    for bots in (4, 8):
        subset = [r for r in reports if r.get("bots") == bots]
        if len(subset) != 3 or len({r.get("bot_prefix") for r in subset}) != 3:
            raise AssertionError("missing or repeated paced bot cohort")
        values = []
        for r in subset:
            v = r.get("p99_ms")
            duration = r.get("order_submission_completed_seconds")
            if (r.get("trades_per_bot") != trades_per_bot or
                r.get("paced_workload_interval_ms_per_bot") != pace_ms or
                r.get("fills_observed") != bots * trades_per_bot or
                r.get("full_reconciliation_passed") is not True or
                r.get("baseline_reconciliation_passed") is not True or
                r.get("baseline_primary_events") != r.get("baseline_projected_events") or
                r.get("clamped_negative_samples") != 0 or
                type(v) not in (int, float) or not math.isfinite(v) or v < 0 or
                type(duration) not in (int, float) or not math.isfinite(duration) or duration < 0):
                raise AssertionError("incomplete or invalid paced experimental evidence")
            values.append(v)
        cohorts.append({
            "bots": bots,
            "trades_per_bot": trades_per_bot,
            "rounds": 3,
            "reconciled_fills": bots * trades_per_bot * 3,
            "individual_settlement_p99_ms": values,
            "worst_round_p99_ms": max(values),
            "median_round_p99_ms": round(statistics.median(values), 3),
            "all_rounds_under_2500ms_lab_budget": all(v <= 2500 for v in values),
        })
    return {
        "scope": "6 independent rate-paced closed-loop synthetic cohorts on one CI host",
        "requested_per_bot_trade_start_interval_ms": pace_ms,
        "total_fills_reconciled": 3 * trades_per_bot * (4 + 8),
        "cohorts": cohorts,
        "all_paced_lab_budgets_met": all(c["all_rounds_under_2500ms_lab_budget"] for c in cohorts),
        "production_slo_proven": False,
        "sustained_open_loop_traffic_proven": False,
        "limitations": "closed-loop paced starts; 20 trades per bot; no continuously loaded production service",
    }


def execute(*, trades_per_bot=20, pace_ms=200):
    reports = []
    for bots in (4, 8):
        for seq in range(3):
            report = run(
                bots=bots, trades_per_bot=trades_per_bot, timeout=120,
                bot_prefix=f"Pace{bots}R{seq}", pace_ms=pace_ms,
                use_pool=True,
            )
            reports.append(report)
            print(json.dumps({
                "bots": bots, "round": seq + 1, "p99_ms": report["p99_ms"],
                "fills": report["fills_observed"], "reconciled": report["full_reconciliation_passed"],
            }), flush=True)
    output = summarize(reports, trades_per_bot=trades_per_bot, pace_ms=pace_ms)
    output["individual_runs"] = reports
    return output


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--output", type=Path, required=True)
    args = p.parse_args()
    report = execute()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    print(json.dumps({k:v for k,v in report.items() if k!="individual_runs"}, indent=2))
    if not report["all_paced_lab_budgets_met"]:
        raise SystemExit("experimental paced load p99 budget not satisfied")


if __name__ == "__main__":
    main()
