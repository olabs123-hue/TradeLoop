"""Check matcher SIGKILL recovery evidence is complete and conservative."""
import pytest
from tools.integration_evidence_report import EvidenceError, validate_matcher_child_crash


def proof():
    return {
        "matcher_child_sigkill_confirmed": True,
        "failure_transaction_rolled_back": True,
        "state_hash_unchanged_after_failure": True,
        "healthy_matcher_manual_retry_settled_once": True,
        "ledger_and_replay_ok": True,
        "restart_and_verified_retry_seconds": 0.3,
        "production_automatic_failover_proven": False,
    }


def test_compiled_matcher_rollback_and_retry_requires_all_checks():
    assert validate_matcher_child_crash(proof()) == .3
    for key in (
        "matcher_child_sigkill_confirmed",
        "failure_transaction_rolled_back",
        "state_hash_unchanged_after_failure",
        "healthy_matcher_manual_retry_settled_once",
        "ledger_and_replay_ok",
    ):
        data=proof()
        data[key]=False
        with pytest.raises(EvidenceError, match="matcher SIGKILL"):
            validate_matcher_child_crash(data)


@pytest.mark.parametrize("invalid", [float("nan"), float("inf"), -1, "0.3"])
def test_bad_recovery_time_never_accepted(invalid):
    data=proof()
    data["restart_and_verified_retry_seconds"]=invalid
    with pytest.raises(EvidenceError, match="invalid matcher"):
        validate_matcher_child_crash(data)


def test_automatic_recovery_is_not_inferred_from_manual_retry():
    data=proof()
    data["production_automatic_failover_proven"]=True
    with pytest.raises(EvidenceError, match="unexpected"):
        validate_matcher_child_crash(data)
