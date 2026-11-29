"""A recovery-time project summary figure must have complete, finite lab evidence."""
import copy
import pytest
from tools.claims_acceptance_report import (
    EvidenceError, summarize_fault_verification_times,
)


def reports():
    client = {"measurements": [
        {"post_kill_read_and_invariant_check_ms": 12},
        {"post_kill_read_and_invariant_check_ms": 30},
        {"post_kill_read_and_invariant_check_ms": 20},
    ]}
    consumer = {"consumer_restart_reconciliation_ms": 6100}
    midtx = {"kill_to_verified_old_state_seconds": 0.7}
    restarts = {"timings": [
        {"stop_to_verified_restore_seconds": 1.1},
        {"stop_to_verified_restore_seconds": 1.2},
        {"stop_to_verified_restore_seconds": 1.0},
    ]}
    return client, consumer, midtx, restarts


def test_complete_eight_fault_verification_intervals():
    report = summarize_fault_verification_times(*reports())
    assert report["count"] == 8
    assert report["maximum_observed_test_verification_seconds"] == 6.1
    assert report["production_rto_proven"] is False
    assert sum(len(v) for v in report["seconds_by_fault_type"].values()) == 8


def test_missing_one_trial_fails_closed():
    inputs = list(reports())
    inputs[0]["measurements"].pop()
    with pytest.raises(EvidenceError, match="incomplete"):
        summarize_fault_verification_times(*inputs)


@pytest.mark.parametrize("bad", [float("nan"), float("inf"), -1])
def test_invalid_or_unmeasured_times_not_reported(bad):
    inputs = list(reports())
    inputs[3]["timings"][0]["stop_to_verified_restore_seconds"] = bad
    with pytest.raises(EvidenceError, match="invalid fault timing"):
        summarize_fault_verification_times(*inputs)
