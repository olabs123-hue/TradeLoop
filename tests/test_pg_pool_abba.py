"""Reject incomplete or cherry-picked pooled-vs-unpooled evidence."""
from copy import deepcopy

import pytest

from tests.pg_pool_abba import METRICS, ORDER, summarize


def sample(index, *, bots=4):
    mode = ORDER[index]
    return {
        "market_connection_pool_enabled": mode,
        "bot_prefix": "Cohort" + str(index),
        "bots": bots, "trades_per_bot": 8,
        "fills_observed": bots * 8,
        "full_reconciliation_passed": True,
        "baseline_reconciliation_passed": True,
        "baseline_primary_events": 100 * index,
        "baseline_projected_events": 100 * index,
        "clamped_negative_samples": 0,
        "valid_nonnegative_lag_samples": bots * 8,
        "p99_ms": float(70 + 10 * index),
        "stage_operation_timings_ms": {
            name: {"operations": 70, "p50_ms": 8.0 if mode else 12.0,
                   "p99_ms": 100.0} for name in METRICS
        },
    }


def reports():
    return [sample(i) for i in range(4)]


def test_abba_keeps_every_round_and_no_causal_claim():
    result = summarize(reports())
    assert result["sequence"] == ["unpooled", "pooled", "pooled", "unpooled"]
    assert result["total_reconciled_fills"] == 128
    assert result["modes"]["unpooled"]["settlement_p99_ms_each"] == [70., 100.]
    assert result["modes"]["pooled"]["settlement_p99_ms_each"] == [80., 90.]
    assert result["observed_connection_median_p50_difference_ms"] == 4.
    assert result["statistically_significant_improvement_proven"] is False
    assert result["production_slo_proven"] is False


def test_reordering_or_missing_round_is_rejected():
    with pytest.raises(AssertionError, match="four-run"):
        summarize(reports()[:-1])
    samples = reports()
    samples[0], samples[1] = samples[1], samples[0]
    with pytest.raises(AssertionError, match="ABBA"):
        summarize(samples)


def test_duplicate_accounts_or_accounting_failure_rejected():
    samples = reports()
    samples[1]["bot_prefix"] = samples[0]["bot_prefix"]
    with pytest.raises(AssertionError, match="fresh"):
        summarize(samples)
    samples = reports()
    samples[2]["full_reconciliation_passed"] = False
    with pytest.raises(AssertionError, match="incomplete"):
        summarize(samples)


def test_missing_or_nonfinite_timing_rejected():
    samples = reports()
    samples[1]["p99_ms"] = float("nan")
    with pytest.raises(AssertionError, match="invalid end-to-end"):
        summarize(samples)
    samples = reports()
    samples[2]["stage_operation_timings_ms"]["pg_primary_connection"]["p50_ms"] = None
    with pytest.raises(AssertionError, match="missing/nonfinite"):
        summarize(samples)
