"""Conservative, explicit CI-only TradeLoop settlement acceptance.

A passing *single* run of this gate is NOT a production SLO, and any missed
experimental target is retained rather than silently dropped.
"""
from __future__ import annotations

import argparse
import json
import math
from pathlib import Path


class AcceptanceError(ValueError):
    pass


def evaluate(report: dict, *, p99_budget_ms: float = 2500.0) -> dict:
    if not math.isfinite(p99_budget_ms) or p99_budget_ms <= 0:
        raise AcceptanceError("invalid synthetic p99 budget")
    cohorts = report.get("cohorts")
    runs = report.get("individual_runs")
    if (report.get("total_rounds") != 6 or
        report.get("all_accounts_and_ledger_reconciled") is not True or
        report.get("production_slo_proven") is not False or
        not isinstance(cohorts, list) or len(cohorts) != 2 or
        not isinstance(runs, list) or len(runs) != 6):
        raise AcceptanceError("missing complete six-cohort evidence")
    checks = []
    for bots in (4, 8):
        cohort = next((c for c in cohorts if c.get("bots") == bots), None)
        matching = [r for r in runs if r.get("bots") == bots]
        if (cohort is None or cohort.get("rounds") != 3 or
            cohort.get("fills_total") != 3 * bots * 8 or
            cohort.get("all_reconciled") is not True or
            cohort.get("historical_replay_completed_before_timing") is not True or
            len(matching) != 3 or
            len({r.get("bot_prefix") for r in matching}) != 3):
            raise AcceptanceError("incomplete %s bot cohort" % bots)
        p99_values = []
        for r in matching:
            v = r.get("p99_ms")
            if (type(v) not in (int, float) or not math.isfinite(v) or v < 0 or
                r.get("fills_observed") != bots * 8 or
                r.get("full_reconciliation_passed") is not True or
                r.get("baseline_reconciliation_passed") is not True or
                r.get("baseline_primary_events") != r.get("baseline_projected_events") or
                r.get("clamped_negative_samples") != 0):
                raise AcceptanceError("invalid %s bot individual run" % bots)
            p99_values.append(v)
        if p99_values != cohort.get("individual_p99_ms"):
            raise AcceptanceError("reported cohort p99 does not match raw runs")
        checks.append({
            "bots": bots,
            "rounds": 3,
            "settled_fills": bots * 8 * 3,
            "individual_p99_ms": p99_values,
            "worst_observed_round_p99_ms": max(p99_values),
            "all_rounds_within_experimental_budget": all(
                value <= p99_budget_ms for value in p99_values
            ),
        })
    return {
        "scope": "synthetic one-host CI, 3 short 4-bot and 3 short 8-bot workloads",
        "experimental_p99_budget_ms": p99_budget_ms,
        "settled_fills_verified": 288,
        "cohorts": checks,
        "experimental_budget_met_in_this_run": all(
            c["all_rounds_within_experimental_budget"] for c in checks
        ),
        "production_slo_proven": False,
        "caveat": "One CI run is not sustained steady-state performance. Scheduled CI may fail as environment varies.",
    }


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--input", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--budget-ms", type=float, default=2500.0)
    p.add_argument("--enforce", action="store_true")
    args = p.parse_args()
    report = evaluate(json.loads(args.input.read_text()), p99_budget_ms=args.budget_ms)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    print(json.dumps(report, indent=2, sort_keys=True))
    if args.enforce and not report["experimental_budget_met_in_this_run"]:
        raise SystemExit("FAIL one or more synthetic cohorts exceed the experiment budget")


if __name__ == "__main__":
    main()
