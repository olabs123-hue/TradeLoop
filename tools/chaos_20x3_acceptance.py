"""Fail-closed scope-preserving acceptance for 20 faults per disposable failure mode."""
from __future__ import annotations

import json
import math
from pathlib import Path

FILES = {
    "matcher_subprocess_sigkill": Path("benchmark-results/pg-bounded-auto-matcher-restarts.json"),
    "consumer_after_db_commit_sigkill": Path("benchmark-results/pg-consumer-recovery-repeatability.json"),
    "postgres_container_sigkill": Path("benchmark-results/postgres-controller-restart.json"),
}


def evaluate(reports):
    if not isinstance(reports, dict) or set(reports) != set(FILES):
        raise AssertionError("missing one or more required failure types")
    result = []
    for name in FILES:
        report = reports[name]
        expected = (
            report.get("automatic_subprocess_restarts_verified")
            if name == "matcher_subprocess_sigkill"
            else report.get("real_consumer_sigkills")
            if name == "consumer_after_db_commit_sigkill"
            else report.get("trials")
        )
        times = report.get("fault_initiation_to_verified_recovery_seconds")
        if type(expected) is not int or expected != 20:
            raise AssertionError("missing 20 actual injected failures: " + name)
        if (not isinstance(times, list) or len(times) != 20 or
                any(type(t) not in (float,int) or not math.isfinite(t) or t <= 0 for t in times)):
            raise AssertionError("missing 20 measured recovery intervals: " + name)
        required = {
            "matcher_subprocess_sigkill": ("zero_ledger_imbalance", "same_state_hash_as_clean_reference"),
            "consumer_after_db_commit_sigkill": ("full_reconciliation_each_trial", "no_duplicated_ledger_effects"),
            "postgres_container_sigkill": ("all_controller_restarts_verified",
                                           "all_committed_state_and_replay_verified",
                                           "zero_ledger_imbalance"),
        }[name]
        if any(report.get(k) is not True for k in required):
            raise AssertionError("accounting or replay integrity evidence missing: " + name)
        result.append({
            "fault_type":name,
            "verified_trials":20,
            "fault_initiation_to_verified_recovery_seconds":times,
            "maximum_observed_seconds":max(times),
            "minimum_observed_seconds":min(times),
            "production_rto_proven":False,
        })
    return {
        "lab": "disposable, fault-type-specific 20-run recovery verification",
        "distinct_fault_modes":3,
        "verified_actual_faults":60,
        "no_ledger_imbalance_or_duplicate_effects":True,
        "all_trials_accounting_and_replay_verified":True,
        "measurements":result,
        "no_common_production_rto":True,
        "limitations": "All start clocks begin just before injecting the fault, and stop after mode-specific ledger/replay verification; consumer restart is test-harness initiated, PostgreSQL container restart is a disposable controller, matcher is one opt-in subprocess retry inside an uncommitted DB transaction.",
        "production_ha_proven":False,
    }


def main():
    reports={name:json.loads(path.read_text(encoding="utf-8"))
             for name,path in FILES.items()}
    report=evaluate(reports)
    output=Path("benchmark-results/chaos-20x3-acceptance.json")
    output.write_text(json.dumps(report,indent=2,sort_keys=True)+"\n",encoding="utf-8")
    print(json.dumps(report,indent=2,sort_keys=True))


if __name__=="__main__":
    main()
