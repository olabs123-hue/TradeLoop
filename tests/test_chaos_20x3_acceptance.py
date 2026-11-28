"""The chaos PR may not declare success with fewer than 20 faults per class."""
from copy import deepcopy
import pytest
from tools.chaos_20x3_acceptance import evaluate


def valid():
    base={"fault_initiation_to_verified_recovery_seconds":[1.25]*20}
    return {
      "matcher_subprocess_sigkill":{**base,
          "automatic_subprocess_restarts_verified":20,
          "zero_ledger_imbalance":True,"same_state_hash_as_clean_reference":True},
      "consumer_after_db_commit_sigkill":{**base,"real_consumer_sigkills":20,
          "full_reconciliation_each_trial":True,"no_duplicated_ledger_effects":True},
      "postgres_container_sigkill":{**base,"trials":20,
          "all_controller_restarts_verified":True,
          "all_committed_state_and_replay_verified":True,"zero_ledger_imbalance":True},
    }


def test_full_60_fault_matrix():
    r=evaluate(valid())
    assert r["verified_actual_faults"]==60
    assert not r["production_ha_proven"]
    assert len(r["measurements"])==3


def test_missing_one_recovery_is_rejected():
    r=deepcopy(valid())
    r["consumer_after_db_commit_sigkill"]["fault_initiation_to_verified_recovery_seconds"].pop()
    with pytest.raises(AssertionError,match="20 measured"):
        evaluate(r)


def test_missing_accounting_rejected():
    r=deepcopy(valid())
    r["matcher_subprocess_sigkill"]["zero_ledger_imbalance"]=False
    with pytest.raises(AssertionError,match="accounting"):
        evaluate(r)


def test_nonfinite_recovery_rejected():
    r=deepcopy(valid())
    r["postgres_container_sigkill"]["fault_initiation_to_verified_recovery_seconds"][0]=float("nan")
    with pytest.raises(AssertionError,match="measured"):
        evaluate(r)
