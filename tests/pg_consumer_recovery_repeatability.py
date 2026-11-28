"""Three isolated genuine Kafka-consumer SIGKILL/rejoin lab trials.

Every child dies AFTER the fictional PG projection commits a fill but BEFORE
its Kafka offset is committed. A new same-group consumer resumes from the
broker and must reject duplicate ledger effects and fully reconcile.
This is a test-harness-initiated recovery, not a production supervisor/RTO.
"""
from __future__ import annotations

import json
import math
from pathlib import Path

from tests.pg_consumer_crash import run


def summarize(reports, expected_trials=3):
    if type(expected_trials) is not int or expected_trials not in (3, 20):
        raise ValueError("expected 3 baseline or 20 extended trials")
    if not isinstance(reports, list) or len(reports) != expected_trials:
        raise AssertionError("missing required independent consumer crash trials")
    times = []
    unified_times = []
    groups, schemas = set(), set()
    for r in reports:
        if (r.get("actual_sigkill") is not True or
                r.get("same_group_fill_redelivered") is not True or
                r.get("full_primary_projection_reconciliation") is not True or
                r.get("ledger_postings_per_fill") != 4 or
                type(r.get("duplicate_events_skipped")) is not int or
                r["duplicate_events_skipped"] < 1):
            raise AssertionError("incomplete crash/deduplication evidence")
        elapsed = r.get("fault_initiation_to_verified_recovery_seconds")
        if type(elapsed) not in (float, int) or not math.isfinite(elapsed) or elapsed < 0:
            raise AssertionError("missing common consumer fault-inception clock")
        seconds = r.get("child_kill_to_full_reconciliation_seconds")
        if type(seconds) not in (float, int) or not math.isfinite(seconds) or seconds < 0:
            raise AssertionError("invalid measured consumer recovery interval")
        group, schema = r.get("consumer_group"), r.get("projection_schema")
        if not group or not schema or group in groups or schema in schemas:
            raise AssertionError("non-independent consumer group/schema")
        groups.add(group)
        schemas.add(schema)
        times.append(seconds)
        unified_times.append(elapsed)
    return {
        "scope": "disposable single-host Kafka consumer SIGKILL after PostgreSQL projection commit and before offset ACK; test harness restarts fresh same-group consumer",
        "trials": len(times),
        "real_consumer_sigkills": len(times),
        "full_reconciliation_each_trial": True,
        "no_duplicated_ledger_effects": True,
        "seconds_each_trial_from_child_exit_to_reconciliation": times,
        "maximum_seconds": max(times),
        "fault_initiation_to_verified_recovery_seconds": unified_times,
        "p99_nearest_rank_seconds": max(times),
        "automatic_production_consumer_supervision_proven": False,
        "production_recovery_time_slo_proven": False,
    }


def main():
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--rounds", type=int, default=3, choices=(3,20))
    rounds = parser.parse_args().rounds
    results = [run("R" + str(i)) for i in range(rounds)]
    result = summarize(results, expected_trials=rounds)
    output = Path("benchmark-results/pg-consumer-recovery-repeatability.json")
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(result, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, sort_keys=True, indent=2))


if __name__ == "__main__":
    main()
