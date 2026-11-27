"""One disposable 4-bot cold-versus-metadata-warmed settlement A/B run.

No SLA, causal proof or tuning decision is inferred from one ordered pair.
Both cohorts are fully reconciled against the independent Kafka/PG projection.
"""
from __future__ import annotations
import json
import math
from pathlib import Path

from tests.pg_bot_latency import run


def summarize(cold, warm):
    if not isinstance(cold, dict) or not isinstance(warm, dict):
        raise AssertionError("missing A/B reports")
    for label, r, warmed in (("cold",cold,False),("warm",warm,True)):
        if (r.get("bots") != 4 or r.get("trades_per_bot") != 20 or
                r.get("paced_workload_interval_ms_per_bot") != 500 or
                r.get("producer_metadata_warmed_before_timing") is not warmed or
                r.get("fills_observed") != 80 or
                r.get("full_reconciliation_passed") is not True or
                r.get("baseline_reconciliation_passed") is not True or
                r.get("clamped_negative_samples") != 0 or
                type(r.get("valid_nonnegative_lag_samples")) is not int or
                r["valid_nonnegative_lag_samples"] < 1 or
                type(r.get("p99_ms")) not in (int,float) or
                not math.isfinite(r["p99_ms"]) or r["p99_ms"] < 0 or
                type(r.get("order_submission_completed_seconds")) not in (int,float) or
                r["order_submission_completed_seconds"] < 7):
            raise AssertionError("invalid or incomplete "+label+" benchmark")
        seconds = r.get("producer_metadata_warmup_seconds")
        if warmed and (type(seconds) not in (int,float) or not math.isfinite(seconds) or seconds < 0):
            raise AssertionError("warmed benchmark did not establish producer metadata")
        if not warmed and seconds is not None:
            raise AssertionError("cold benchmark unexpectedly warmed metadata")
        timeline = r.get("slow_fill_timeline_diagnostics")
        if (not isinstance(timeline,dict) or timeline.get("sample_count") != 80 or
                timeline.get("root_cause_proven") is not False or
                not timeline.get("slowest_fills")):
            raise AssertionError("missing per-fill tail evidence")
    if cold.get("bot_prefix") == warm.get("bot_prefix"):
        raise AssertionError("A/B test requires separate fictional accounts")
    return {
        "scope": "single ordered cold-then-metadata-warm 4-bot comparison on one disposable PostgreSQL/Redpanda host",
        "trial_count": 2,
        "total_reconciled_fills": 160,
        "cold_p99_ms": cold["p99_ms"],
        "warm_p99_ms": warm["p99_ms"],
        "observed_warm_minus_cold_p99_ms": round(warm["p99_ms"]-cold["p99_ms"],3),
        "metadata_warmup_seconds": warm["producer_metadata_warmup_seconds"],
        "cold_slowest_fills": cold["slow_fill_timeline_diagnostics"]["slowest_fills"],
        "warm_slowest_fills": warm["slow_fill_timeline_diagnostics"]["slowest_fills"],
        "cold_producer_batch_flush_p99_ms":
            cold.get("stage_operation_timings_ms",{}).get("producer_batch_flush",{}).get("p99_ms"),
        "warm_producer_batch_flush_p99_ms":
            warm.get("stage_operation_timings_ms",{}).get("producer_batch_flush",{}).get("p99_ms"),
        "full_reconciliation": True,
        "causal_improvement_proven": False,
        "production_slo_proven": False,
        "limitations": "ordered A/B cohorts not randomized; startup and CI scheduling confound comparison. Kafka metadata prewarm is not broker ACK warmup.",
    }


def main():
    cold = run(bots=4, trades_per_bot=20, timeout=150, bot_prefix="Cold4", pace_ms=500,
               warm_metadata=False)
    warm = run(bots=4, trades_per_bot=20, timeout=150, bot_prefix="Warm4", pace_ms=500,
               warm_metadata=True)
    report = summarize(cold,warm)
    report["individual_reports"] = {"cold":cold,"warm":warm}
    output=Path("benchmark-results/pg-metadata-warmup-comparison.json")
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report,indent=2,sort_keys=True)+"\n")
    print(json.dumps({k:v for k,v in report.items() if k!="individual_reports"},indent=2,sort_keys=True))


if __name__ == "__main__":
    main()
