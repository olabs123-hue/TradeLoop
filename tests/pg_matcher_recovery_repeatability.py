"""Repeat a single, well-defined matcher crash/explicit-retry experiment.

Clock starts before the failed submit request and ends after verifying an
explicit healthy retry and accounting/replay. NOT automatic recovery or RTO,
and not comparable to PostgreSQL/container/consumer crash boundaries.
"""
from __future__ import annotations

import argparse
import json
import math
from pathlib import Path

from tests.pg_matcher_child_sigkill import run


def summarize(reports):
    if not isinstance(reports, list) or len(reports) < 3:
        raise AssertionError("at least three independent matcher crash trials required")
    times = []
    for report in reports:
        flags = (
            "matcher_child_sigkill_confirmed",
            "failure_transaction_rolled_back",
            "state_hash_unchanged_after_failure",
            "healthy_matcher_manual_retry_settled_once",
            "ledger_and_replay_ok",
        )
        if not all(report.get(name) is True for name in flags):
            raise AssertionError("matcher recovery evidence missing")
        if (report.get("production_automatic_failover_proven") is not False or
                report.get("crash_detection_to_verified_recovery_proven") is not False):
            raise AssertionError("unexpected automatic RTO proof")
        v = report.get("failed_request_start_to_verified_retry_seconds")
        if type(v) not in (int, float) or not math.isfinite(v) or v < 0:
            raise AssertionError("invalid common-boundary recovery interval")
        times.append(v)
    ordered = sorted(times)
    return {
        "scope": "failed matcher request start to manually retried ledger/replay verification, isolated disposable PostgreSQL schema; not a production or automatic RTO",
        "trials": len(times),
        "matching_child_kills": len(times),
        "all_ledger_checks_passed": True,
        "seconds_each_trial": times,
        "p99_seconds_nearest_rank": ordered[math.ceil(.99 * len(ordered)) - 1],
        "min_seconds": ordered[0],
        "max_seconds": ordered[-1],
        "common_failure_mode_only": True,
        "production_automatic_recovery_time_proven": False,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--output", type=Path, default=Path("benchmark-results/pg-matcher-recovery-repeatability.json"))
    args = parser.parse_args()
    if not 3 <= args.rounds <= 10:
        parser.error("rounds must be 3..10")
    results = [run() for _ in range(args.rounds)]
    outcome = summarize(results)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(outcome, indent=2, sort_keys=True) + "\n")
    print(json.dumps(outcome, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
