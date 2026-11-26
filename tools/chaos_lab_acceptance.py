"""Validate all eight lab recovery-verification intervals by their OWN clocks.

This is deliberately not one unified outage/RTO: client, consumer and server
experiments observe different fault and verification boundaries.
"""
from __future__ import annotations

import argparse
import json
import math
from pathlib import Path

BUDGETS_SECONDS = {
    "client_postkill_read_and_accounting_check": 5.0,
    "consumer_restart_and_reconciliation": 20.0,
    "postgres_midtransaction_rollback_verification": 30.0,
    "postgres_controlled_stop_restart_and_verification": 30.0,
}
COUNTS = {
    "client_postkill_read_and_accounting_check": 3,
    "consumer_restart_and_reconciliation": 1,
    "postgres_midtransaction_rollback_verification": 1,
    "postgres_controlled_stop_restart_and_verification": 3,
}


def evaluate(acceptance_report):
    fault = acceptance_report.get("fault_injection")
    if not isinstance(fault, dict) or fault.get("total_verified_disposable_runs") != 8:
        raise ValueError("missing verified eight-fault matrix")
    matrix = fault.get("test_verification_timing_matrix")
    if not isinstance(matrix, dict) or matrix.get("count") != 8 or matrix.get("production_rto_proven") is not False:
        raise ValueError("missing bounded fault evidence or invalid RTO claim")
    groups = matrix.get("seconds_by_fault_type")
    if not isinstance(groups, dict) or set(groups) != set(COUNTS):
        raise ValueError("missing required failure modes")
    results = []
    for name, expected_count in COUNTS.items():
        values = groups[name]
        if not isinstance(values, list) or len(values) != expected_count:
            raise ValueError("missing fault runs for " + name)
        if any(type(x) not in (float, int) or not math.isfinite(x) or x < 0 for x in values):
            raise ValueError("invalid fault recovery observations in " + name)
        results.append({
            "failure_mode": name,
            "verified_trials": expected_count,
            "measured_verification_seconds": values,
            "lab_budget_seconds": BUDGETS_SECONDS[name],
            "all_trials_within_mode_budget": all(x <= BUDGETS_SECONDS[name] for x in values),
        })
    return {
        "scope": "eight disposable lab faults with differing timing boundaries",
        "mode_specific_results": results,
        "all_eight_lab_verification_targets_met": all(
            r["all_trials_within_mode_budget"] for r in results
        ),
        "production_rto_proven": False,
        "caveat": "Per-mode verification intervals are not equivalent outage clocks or production recovery SLAs",
    }


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--input", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--enforce", action="store_true")
    args = p.parse_args()
    result = evaluate(json.loads(args.input.read_text()))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    print(json.dumps(result, indent=2, sort_keys=True))
    if args.enforce and not result["all_eight_lab_verification_targets_met"]:
        raise SystemExit("FAIL one or more mode-specific lab verification budgets")


if __name__ == "__main__":
    main()
