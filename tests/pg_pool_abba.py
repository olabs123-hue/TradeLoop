"""Same-run ABBA comparison of opt-in pooled vs default PG market connections.

This is a controlled *lab comparison*, not a claim of production performance.
Four 4-bot cohorts trade fictional assets, with a reconciled historical baseline
before each and a separate projection/consumer group. ABBA reduces linear
runner-warmup drift but cannot eliminate environmental or order effects.
"""
from __future__ import annotations

import argparse
import json
import math
import statistics
from pathlib import Path

from tests.pg_bot_latency import run

ORDER = (False, True, True, False)
METRICS = (
    "pg_primary_connection", "pg_primary_advisory_lock_wait",
    "pg_primary_locked_execution", "pg_primary_tx_total",
)


def _stat(report, metric, key="p50_ms"):
    stats = report.get("stage_operation_timings_ms", {}).get(metric, {})
    result = stats.get(key)
    if (stats.get("operations", 0) < 1 or
        type(result) not in (int, float) or not math.isfinite(result) or
        result < 0):
        raise AssertionError("missing/nonfinite stage timing for " + metric)
    return result


def summarize(reports, *, bots=4, trades_per_bot=8):
    if len(reports) != len(ORDER) or not 1 <= trades_per_bot <= 20:
        raise AssertionError("requires complete four-run ABBA comparison")
    if [r.get("market_connection_pool_enabled") for r in reports] != list(ORDER):
        raise AssertionError("must preserve ABBA order: default, pool, pool, default")
    if len({r.get("bot_prefix") for r in reports}) != 4:
        raise AssertionError("each run needs fresh fictional accounts")
    grouped = {"unpooled": [], "pooled": []}
    for report in reports:
        if (report.get("bots") != bots or report.get("trades_per_bot") != trades_per_bot or
            report.get("fills_observed") != bots * trades_per_bot or
            report.get("full_reconciliation_passed") is not True or
            report.get("baseline_reconciliation_passed") is not True or
            report.get("baseline_primary_events") != report.get("baseline_projected_events") or
            report.get("clamped_negative_samples") != 0 or
            report.get("valid_nonnegative_lag_samples", 0) < 1):
            raise AssertionError("incomplete or unreconciled ABBA cohort")
        p99 = report.get("p99_ms")
        if type(p99) not in (int, float) or not math.isfinite(p99) or p99 < 0:
            raise AssertionError("invalid end-to-end p99")
        for metric in METRICS:
            _stat(report, metric)
            _stat(report, metric, "p99_ms")
        label = "pooled" if report["market_connection_pool_enabled"] else "unpooled"
        grouped[label].append(report)
    data = {}
    for label, cohort in grouped.items():
        data[label] = {
            "runs": len(cohort),
            "fills": bots * trades_per_bot * len(cohort),
            "settlement_p99_ms_each": [r["p99_ms"] for r in cohort],
            "settlement_p99_ms_median_of_runs": round(
                statistics.median(r["p99_ms"] for r in cohort), 3),
            "transaction_stages": {
                metric: {
                    "p50_ms_each": [_stat(r, metric) for r in cohort],
                    "p99_ms_each": [_stat(r, metric, "p99_ms") for r in cohort],
                    "median_p50_ms": round(
                        statistics.median(_stat(r, metric) for r in cohort), 3),
                }
                for metric in METRICS
            },
        }
    pooled_p50 = data["pooled"]["transaction_stages"]["pg_primary_connection"]["median_p50_ms"]
    default_p50 = data["unpooled"]["transaction_stages"]["pg_primary_connection"]["median_p50_ms"]
    return {
        "schema_version": 1,
        "scope": "one disposable single-host ABBA 4-bot comparison; 2 short runs per mode",
        "sequence": ["unpooled", "pooled", "pooled", "unpooled"],
        "total_reconciled_fills": 4 * bots * trades_per_bot,
        "both_modes_reconciled": True,
        "modes": data,
        "observed_connection_median_p50_difference_ms": round(
            default_p50 - pooled_p50, 3),
        "statistically_significant_improvement_proven": False,
        "production_slo_proven": False,
        "limitations": (
            "ABBA reduces but does not eliminate CI warmup/order effects; "
            "two measurements per mode, no sustained workload, "
            "settlement and primary transaction p99 are different distributions"
        ),
    }


def execute(*, bots=4, trades_per_bot=8):
    reports = []
    for sequence, use_pool in enumerate(ORDER):
        prefix = "ABBA" + str(sequence) + ("Pool" if use_pool else "Base")
        report = run(
            bots=bots, trades_per_bot=trades_per_bot,
            bot_prefix=prefix, timeout=120, use_pool=use_pool,
        )
        reports.append(report)
        print(json.dumps({
            "run": sequence + 1,
            "pooled": use_pool,
            "settlement_p99_ms": report["p99_ms"],
            "primary_connection_p50_ms": _stat(report, "pg_primary_connection"),
            "reconciled": report["full_reconciliation_passed"],
        }), flush=True)
    summary = summarize(reports, bots=bots, trades_per_bot=trades_per_bot)
    summary["individual_runs"] = reports
    return summary


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path,
                        default=Path("benchmark-results/pg-pool-abba.json"))
    parser.add_argument("--bots", type=int, default=4)
    parser.add_argument("--trades-per-bot", type=int, default=8)
    args = parser.parse_args()
    if args.bots != 4:
        parser.error("only the 4-bot cohort is accepted for current ABBA evidence")
    result = execute(bots=args.bots, trades_per_bot=args.trades_per_bot)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    print(json.dumps({k: v for k, v in result.items() if k != "individual_runs"},
                     indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
