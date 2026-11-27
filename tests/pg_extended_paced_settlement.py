"""Extended paced fictional settlement experiment on disposable PG/Kafka.

Two non-overlapping cohorts (4 bots and 8 bots), 20 fills per bot and
500-ms intended per-bot order spacing. Full independent projection/ledger
reconciliation is mandatory; every observed p99 is reported. This is ~10
seconds per cohort, NOT continuous production load or a service SLA.
"""
from __future__ import annotations
import argparse
import json
import math
from pathlib import Path
from tests.pg_bot_latency import run

BOTS = (4, 8)
TRADES_PER_BOT = 20
PACE_MS = 500


def validate(reports):
    if not isinstance(reports, list) or len(reports) != len(BOTS):
        raise AssertionError("exactly two independent paced cohorts required")
    prefixes = set()
    normalized = []
    for r, bots in zip(reports, BOTS):
        prefix = r.get("bot_prefix")
        p99 = r.get("p99_ms")
        active = r.get("order_submission_completed_seconds")
        if (r.get("bots") != bots or r.get("trades_per_bot") != TRADES_PER_BOT or
                r.get("paced_workload_interval_ms_per_bot") != PACE_MS or
                r.get("fills_observed") != bots * TRADES_PER_BOT or
                r.get("full_reconciliation_passed") is not True or
                r.get("baseline_reconciliation_passed") is not True or
                r.get("clamped_negative_samples") != 0 or
                type(r.get("valid_nonnegative_lag_samples")) is not int or
                r["valid_nonnegative_lag_samples"] < 1 or
                not isinstance(prefix, str) or not prefix or prefix in prefixes or
                type(p99) not in (float, int) or not math.isfinite(p99) or p99 < 0 or
                type(active) not in (float, int) or not math.isfinite(active) or
                active < 7.0):
            raise AssertionError("invalid or incomplete extended paced cohort")
        timeline = r.get("slow_fill_timeline_diagnostics")
        stages = r.get("ranked_stage_diagnostics")
        if (not isinstance(timeline, dict) or
                timeline.get("sample_count") != bots * TRADES_PER_BOT or
                timeline.get("nonnegative_response_to_projection_samples") !=
                    r["valid_nonnegative_lag_samples"] or
                timeline.get("root_cause_proven") is not False or
                not isinstance(timeline.get("slowest_fills"), list) or
                not timeline["slowest_fills"] or
                not isinstance(stages, dict) or
                stages.get("root_cause_proven") is not False or
                not isinstance(stages.get("ranked_stage_p99s"), list)):
            raise AssertionError("missing or misleading latency tail diagnostics")
        prefixes.add(prefix)
        normalized.append({
            "bots": bots,
            "fills": bots * TRADES_PER_BOT,
            "per_bot_target_spacing_ms": PACE_MS,
            "order_submission_completed_seconds": active,
            "p99_order_response_to_projection_ms": p99,
            "nonnegative_latency_samples": r["valid_nonnegative_lag_samples"],
            "fully_reconciled": True,
            "slowest_projected_fills": timeline["slowest_fills"],
            "callback_observed_after_projection_count":
                timeline["ack_callbacks_after_projection_count"],
            "largest_observed_stage_p99s": stages["ranked_stage_p99s"][:5],
            "performance_root_cause_proven": False,
        })
    return {
        "scope": "two ~10-second paced PG-primary -> Kafka -> independent PG-projection experiments on one disposable runner",
        "cohorts": normalized,
        "total_reconciled_synthetic_fills": sum(r["fills"] for r in normalized),
        "maximum_observed_cohort_p99_ms": max(r["p99_order_response_to_projection_ms"] for r in normalized),
        "all_account_and_double_entry_reconciliations_passed": True,
        "steady_state_sustained_load_proven": False,
        "production_slo_proven": False,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, default=Path("benchmark-results/pg-extended-paced.json"))
    args = parser.parse_args()
    reports = []
    for bots in BOTS:
        report = run(
            bots=bots, trades_per_bot=TRADES_PER_BOT, timeout=150,
            bot_prefix="Extended" + str(bots), pace_ms=PACE_MS
        )
        reports.append(report)
        print(json.dumps({"bots": bots, "p99_ms": report["p99_ms"],
                          "fills": report["fills_observed"],
                          "reconciled": report["full_reconciliation_passed"]}),
              flush=True)
    outcome = validate(reports)
    outcome["individual_reports"] = reports
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(outcome, indent=2, sort_keys=True) + "\n")
    print(json.dumps({k:v for k,v in outcome.items() if k!="individual_reports"}, indent=2))


if __name__ == "__main__":
    main()
