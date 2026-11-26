"""Fail closed for missing synthetic settlement or eight-mode chaos evidence."""
from copy import deepcopy

import pytest

from tools.settlement_lab_acceptance import evaluate as settlement, AcceptanceError
from tools.chaos_lab_acceptance import evaluate as chaos


def settlement_fixture():
    runs = []
    cohorts = []
    for bots in (4, 8):
        values = [110.0, 220.0, 300.0]
        for i, p99 in enumerate(values):
            runs.append({
                "bots": bots, "bot_prefix": f"Group{bots}R{i}",
                "p99_ms": p99, "fills_observed": bots * 8,
                "full_reconciliation_passed": True,
                "baseline_reconciliation_passed": True,
                "baseline_primary_events": 7,
                "baseline_projected_events": 7,
                "clamped_negative_samples": 0,
            })
        cohorts.append({
            "bots": bots, "rounds": 3, "fills_total": bots * 8 * 3,
            "all_reconciled": True,
            "historical_replay_completed_before_timing": True,
            "individual_p99_ms": values,
        })
    return {
        "total_rounds": 6,
        "all_accounts_and_ledger_reconciled": True,
        "production_slo_proven": False,
        "individual_runs": runs,
        "cohorts": cohorts,
    }


def chaos_fixture():
    return {"fault_injection": {
        "total_verified_disposable_runs": 8,
        "test_verification_timing_matrix": {
            "count": 8, "production_rto_proven": False,
            "seconds_by_fault_type": {
                "client_postkill_read_and_accounting_check": [.04, .02, .01],
                "consumer_restart_and_reconciliation": [6.1],
                "postgres_midtransaction_rollback_verification": [.8],
                "postgres_controlled_stop_restart_and_verification": [1.0, 1.5, 2.0],
            },
        },
    }}


def test_lab_settlement_budget_uses_every_run():
    result = settlement(settlement_fixture())
    assert result["settled_fills_verified"] == 288
    assert result["experimental_budget_met_in_this_run"] is True
    assert result["production_slo_proven"] is False
    source = settlement_fixture()
    source["individual_runs"][5]["p99_ms"] = 3000.0
    source["cohorts"][1]["individual_p99_ms"][2] = 3000.0
    failed = settlement(source)
    assert failed["experimental_budget_met_in_this_run"] is False
    assert failed["cohorts"][1]["worst_observed_round_p99_ms"] == 3000.0


def test_lab_settlement_rejects_cherrypicked_and_unreconciled():
    source = settlement_fixture()
    source["individual_runs"].pop()
    with pytest.raises(AcceptanceError):
        settlement(source)
    source = settlement_fixture()
    source["individual_runs"][1]["full_reconciliation_passed"] = False
    with pytest.raises(AcceptanceError):
        settlement(source)
    source = settlement_fixture()
    source["individual_runs"][0]["p99_ms"] = float("nan")
    with pytest.raises(AcceptanceError):
        settlement(source)


def test_eight_faults_and_separate_clock_budgets():
    result = chaos(chaos_fixture())
    assert result["all_eight_lab_verification_targets_met"] is True
    assert result["production_rto_proven"] is False
    assert sum(x["verified_trials"] for x in result["mode_specific_results"]) == 8
    source = chaos_fixture()
    source["fault_injection"]["test_verification_timing_matrix"]["seconds_by_fault_type"]["consumer_restart_and_reconciliation"] = [27.0]
    assert chaos(source)["all_eight_lab_verification_targets_met"] is False


def test_fault_budget_refuses_missing_or_invalid_trials():
    source = chaos_fixture()
    source["fault_injection"]["test_verification_timing_matrix"]["seconds_by_fault_type"]["client_postkill_read_and_accounting_check"].pop()
    with pytest.raises(ValueError):
        chaos(source)
    source = chaos_fixture()
    source["fault_injection"]["test_verification_timing_matrix"]["seconds_by_fault_type"]["postgres_midtransaction_rollback_verification"] = [float("inf")]
    with pytest.raises(ValueError):
        chaos(source)
