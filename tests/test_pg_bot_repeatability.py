"""Ensure settlement-repeatability reporting cannot hide slow or failed rounds."""
import pytest

from tests.pg_bot_repeatability import summarize


def sample(bots, number, p99=100.0):
    return {
        "bots": bots, "bot_prefix": f"Rep{bots}R{number}X",
        "trades_per_bot": 8, "fills_observed": bots * 8,
        "full_reconciliation_passed": True,
        "clamped_negative_samples": 0,
        "valid_nonnegative_lag_samples": bots * 8,
        "p99_ms": p99,
        "baseline_reconciliation_passed": True,
        "baseline_primary_events": 100,
        "baseline_projected_events": 100,
        "baseline_replay_seconds": 1.2,
    }


def test_all_rounds_and_worst_case_recorded():
    reports = [sample(4, i, p) for i, p in enumerate((40.0, 1000.0, 120.0))]
    reports += [sample(8, i, p) for i, p in enumerate((400.0, 8000.0, 200.0))]
    result = summarize(reports, rounds=3, trades_per_bot=8)
    assert result["production_slo_proven"] is False
    assert result["total_rounds"] == 6
    assert result["cohorts"][0]["worst_round_p99_ms"] == 1000.0
    assert result["cohorts"][0]["individual_p99_ms"] == [40.0, 1000.0, 120.0]
    assert result["cohorts"][1]["worst_round_p99_ms"] == 8000.0
    assert result["cohorts"][1]["fills_total"] == 192


def test_missing_round_or_reconciliation_fails_closed():
    reports = [sample(bots, i) for bots in (4, 8) for i in range(3)]
    with pytest.raises(AssertionError, match="expected"):
        summarize(reports[:-1], 3, 8)
    reports[2]["full_reconciliation_passed"] = False
    with pytest.raises(AssertionError, match="incomplete"):
        summarize(reports, 3, 8)


def test_bad_latency_and_duplicate_cohorts_rejected():
    reports = [sample(bots, i) for bots in (4, 8) for i in range(3)]
    reports[0]["p99_ms"] = float("nan")
    with pytest.raises(AssertionError, match="invalid p99"):
        summarize(reports, 3, 8)
    reports[0]["p99_ms"] = 10.0
    reports[1]["bot_prefix"] = reports[0]["bot_prefix"]
    with pytest.raises(AssertionError, match="distinct"):
        summarize(reports, 3, 8)


def test_missing_clean_baseline_rejects_p99_as_contaminated():
    reports = [sample(bots, i) for bots in (4, 8) for i in range(3)]
    reports[0]["baseline_reconciliation_passed"] = False
    with pytest.raises(AssertionError, match="incomplete"):
        summarize(reports, 3, 8)
    reports[0]["baseline_reconciliation_passed"] = True
    reports[0]["baseline_projected_events"] = 99
    with pytest.raises(AssertionError, match="incomplete"):
        summarize(reports, 3, 8)
