"""Recovery timing summary rejects fake automatic RTO and missing trials."""
import pytest
from tests.pg_matcher_recovery_repeatability import summarize


def sample(t=0.12):
    return {
        "matcher_child_sigkill_confirmed": True,
        "failure_transaction_rolled_back": True,
        "state_hash_unchanged_after_failure": True,
        "healthy_matcher_manual_retry_settled_once": True,
        "ledger_and_replay_ok": True,
        "production_automatic_failover_proven": False,
        "crash_detection_to_verified_recovery_proven": False,
        "failed_request_start_to_verified_retry_seconds": t,
    }


def test_repeated_same_boundary_report():
    result = summarize([sample(.11), sample(.13), sample(.15)])
    assert result["trials"] == 3
    assert result["p99_seconds_nearest_rank"] == .15
    assert result["production_automatic_recovery_time_proven"] is False


def test_insufficient_trials_fail():
    with pytest.raises(AssertionError, match="at least three"):
        summarize([sample(), sample()])


@pytest.mark.parametrize("wrong", [float("nan"), float("inf"), -1, "0.1", True])
def test_invalid_interval_fails(wrong):
    rows = [sample() for _ in range(3)]
    rows[1]["failed_request_start_to_verified_retry_seconds"] = wrong
    with pytest.raises(AssertionError, match="interval"):
        summarize(rows)


def test_unverified_kill_fails():
    rows = [sample() for _ in range(3)]
    rows[1]["matcher_child_sigkill_confirmed"] = False
    with pytest.raises(AssertionError, match="evidence missing"):
        summarize(rows)


def test_automatic_claim_fails():
    rows = [sample() for _ in range(3)]
    rows[1]["production_automatic_failover_proven"] = True
    with pytest.raises(AssertionError, match="automatic"):
        summarize(rows)
