"""Do not accept shortened, divergent or mislabelled settlement experiments."""
import pytest
from tests.pg_extended_paced_settlement import validate


def cohort(bots):
    return {
        "bots": bots,
        "bot_prefix": "Long" + str(bots),
        "trades_per_bot": 20,
        "paced_workload_interval_ms_per_bot": 500,
        "fills_observed": bots * 20,
        "full_reconciliation_passed": True,
        "baseline_reconciliation_passed": True,
        "clamped_negative_samples": 0,
        "valid_nonnegative_lag_samples": bots * 20,
        "p99_ms": 25.5,
        "order_submission_completed_seconds": 9.8,
        "slow_fill_timeline_diagnostics": {
            "sample_count": bots * 20,
            "nonnegative_response_to_projection_samples": bots * 20,
            "ack_callbacks_after_projection_count": 0,
            "root_cause_proven": False,
            "slowest_fills": [{"synthetic_event_id": "fill:1", "response_to_projection_ms": 25.5}],
        },
        "ranked_stage_diagnostics": {
            "root_cause_proven": False,
            "ranked_stage_p99s": [{"stage": "projection_apply_event", "p99_ms": 1.0}],
        },
    }


def test_two_long_cohorts():
    summary = validate([cohort(4), cohort(8)])
    assert summary["total_reconciled_synthetic_fills"] == 240
    assert summary["production_slo_proven"] is False
    assert summary["steady_state_sustained_load_proven"] is False


@pytest.mark.parametrize("field,value", [
    ("fills_observed", 1),
    ("full_reconciliation_passed", False),
    ("baseline_reconciliation_passed", False),
    ("paced_workload_interval_ms_per_bot", 0),
    ("p99_ms", float("nan")),
    ("order_submission_completed_seconds", 2.0),
    ("clamped_negative_samples", 2),
])
def test_missing_or_corrupt_evidence(field, value):
    rows = [cohort(4), cohort(8)]
    rows[0][field] = value
    with pytest.raises(AssertionError, match="incomplete"):
        validate(rows)


def test_nonindependent_cohorts():
    rows = [cohort(4), cohort(8)]
    rows[1]["bot_prefix"] = rows[0]["bot_prefix"]
    with pytest.raises(AssertionError, match="incomplete"):
        validate(rows)


def test_missing_tail_diagnostics_rejected():
    rows = [cohort(4), cohort(8)]
    del rows[0]["slow_fill_timeline_diagnostics"]
    with pytest.raises(AssertionError, match="diagnostics"):
        validate(rows)


def test_misleading_root_cause_claim_rejected():
    rows = [cohort(4), cohort(8)]
    rows[1]["ranked_stage_diagnostics"]["root_cause_proven"] = True
    with pytest.raises(AssertionError, match="diagnostics"):
        validate(rows)
