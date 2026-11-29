"""Fail-closed project summary evidence aggregator for disposable integration artifacts.

Reports experiment-specific values; never collapses unlike failure modes into a
fake service recovery SLO, or prototype C++ timings into end-to-end performance.
"""
from __future__ import annotations

import argparse
import json
import math
from pathlib import Path


class EvidenceError(RuntimeError):
    pass


def read(folder: Path, filename: str) -> dict:
    try:
        report = json.loads((folder / filename).read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise EvidenceError("missing or invalid evidence " + filename) from exc
    if not isinstance(report, dict):
        raise EvidenceError("invalid report shape " + filename)
    return report


def summarize_fault_verification_times(clients, consumer, db_midtx, restarts):
    """Eight successful *test-verification* intervals, not comparable RTO SLAs.

    A client kill measures post-kill query/invariant verification, consumer
    crash measures restart/replay/reconcile, server SIGKILL measures rollback
    and DB restart measures deliberate stop/start plus final check.
    """
    groups = {
        "client_postkill_read_and_accounting_check": [
            x["post_kill_read_and_invariant_check_ms"] / 1000
            for x in clients["measurements"]
        ],
        "consumer_restart_and_reconciliation": [
            consumer["consumer_restart_reconciliation_ms"] / 1000
        ],
        "postgres_midtransaction_rollback_verification": [
            db_midtx["kill_to_verified_old_state_seconds"]
        ],
        "postgres_controlled_stop_restart_and_verification": [
            x["stop_to_verified_restore_seconds"] for x in restarts["timings"]
        ],
    }
    if [len(v) for v in groups.values()] != [3, 1, 1, 3]:
        raise EvidenceError("incomplete eight-fault timing matrix")
    for name, values in groups.items():
        if any(type(v) not in (int, float) or
               not math.isfinite(v) or v < 0 for v in values):
            raise EvidenceError("invalid fault timing: " + name)
    return {
        "count": 8,
        "seconds_by_fault_type": groups,
        "maximum_observed_test_verification_seconds": round(
            max(max(values) for values in groups.values()), 3
        ),
        "metric_meaning": (
            "maximum of non-equivalent fault-specific test verification "
            "intervals from one disposable CI run; NOT a uniform service "
            "recovery time, guaranteed RTO, or production availability SLA"
        ),
        "production_rto_proven": False,
    }


def validate_matcher_child_crash(report: dict) -> float:
    required = (
        "matcher_child_sigkill_confirmed",
        "failure_transaction_rolled_back",
        "state_hash_unchanged_after_failure",
        "healthy_matcher_manual_retry_settled_once",
        "ledger_and_replay_ok",
    )
    if not all(report.get(key) is True for key in required):
        raise EvidenceError("compiled C++ matcher SIGKILL or retry verification missing")
    if report.get("production_automatic_failover_proven") is not False:
        raise EvidenceError("unexpected automatic failover claim")
    elapsed = report.get("restart_and_verified_retry_seconds")
    if type(elapsed) not in (int, float) or not math.isfinite(elapsed) or elapsed < 0:
        raise EvidenceError("invalid matcher child recovery timing")
    return elapsed


def summarize(folder: Path) -> dict:
    bots = [read(folder, "pg-bot-lag.json"), read(folder, "pg-bot-lag-8bots.json")]
    for expected_bots, data in zip((4, 8), bots):
        if (data.get("bots") != expected_bots or
            data.get("trades_per_bot") != 8 or
            data.get("fills_observed") != expected_bots * 8 or
            data.get("full_reconciliation_passed") is not True or
            data.get("valid_nonnegative_lag_samples", 0) < 1 or
            data.get("clamped_negative_samples") != 0):
            raise EvidenceError("incomplete or biased PG/Kafka bot evidence")
        for name in ("p50_ms", "p95_ms", "p99_ms", "max_ms"):
            if not isinstance(data.get(name), (float, int)) or data[name] < 0:
                raise EvidenceError("missing timing statistic " + name)
    monitoring = read(folder, "pg-monitoring-smoke.json")
    if (monitoring.get("healthy_scrapes") != 3 or
        monitoring.get("all_accounting_samples_healthy") is not True or
        monitoring.get("missing_projection_returns_http_503_and_up_zero") is not True or
        monitoring.get("public_listener_enabled") is not False):
        raise EvidenceError("live loopback observability verification failed")
    replays = read(folder, "pg-event-replays.json")
    if (replays.get("trials") != 25 or replays.get("matching_state_hashes") != 25 or
        replays.get("all_balances_positions_and_ledger_equal") is not True or
        len(replays.get("details", [])) != 25 or
        not all(record.get("state_hash_equal") is True for record in replays["details"])):
        raise EvidenceError("not all 25 state hash replays passed")

    matcher_crash = read(folder, "matcher-child-kill.json")
    matcher_retry_s = validate_matcher_child_crash(matcher_crash)
    clients = read(folder, "pg-client-kills.json")
    consumer = read(folder, "consumer-kill.json")
    db_midtx = read(folder, "pg-midtransaction-crash.json")
    restarts = read(folder, "postgres-container-restart.json")
    if (clients.get("rounds") != 3 or not clients.get("zero_partial_ledger_mutations") or
        not clients.get("deterministic_command_replay_ok") or
        len(clients.get("measurements", [])) != 3):
        raise EvidenceError("client SIGKILLs not fully verified")
    if not all(v.get("unchanged_state_hash") and v.get("invariant_ok")
               for v in clients["measurements"]):
        raise EvidenceError("one client kill modified ledger")
    if not (consumer.get("actual_sigkill") is True and
            consumer.get("same_group_fill_redelivered") is True and
            consumer.get("full_primary_projection_reconciliation") is True and
            consumer.get("ledger_postings_per_fill") == 4):
        raise EvidenceError("consumer crash deduplication not proven")
    if not all(db_midtx.get(flag) is True for flag in (
        "server_killed_mid_transaction", "uncommitted_fill_rolled_back",
        "unchanged_precrash_hash", "postrestart_retry_settled_once",
        "postrestart_ledger_and_replay_ok"
    )):
        raise EvidenceError("mid-transaction PG server kill not verified")
    if (restarts.get("cycles") != 3 or
        len(restarts.get("timings", [])) != 3 or
        not restarts.get("zero_committed_ledger_mutations") or
        not restarts.get("deterministic_replay_verified") or
        not all(v.get("unchanged_committed_state_hash") and v.get("ledger_balanced")
                for v in restarts["timings"])):
        raise EvidenceError("PG container restarts did not preserve state")
    return {
        "schema_version": 1,
        "scope": "disposable CI lab only; artifacts on same runner; no public deployment",
        "settlement": [{
            "bots": r["bots"], "fills": r["fills_observed"],
            "p99_ms": r["p99_ms"],
            "nonnegative_samples": r["valid_nonnegative_lag_samples"],
            "projected_before_response": r["pre_response_projected_samples"],
            "reconciled": True,
        } for r in bots],
        "replay": {
            "committed_event_snapshot_trials": 25,
            "matching_state_hashes": 25,
            "complete_positions_and_ledger_equal": True,
        },
        "observability": {
            "repeated_live_loopback_prometheus_scrapes": 3,
            "correctly_detected_missing_projection": True,
            "publicly_hosted": False,
        },
        "fault_injection": {
            "total_verified_disposable_runs": 8,
            "client_precommit_sigkills": 3,
            "additional_compiled_cpp_matcher_child_sigkills": 1,
            "total_verified_including_matcher_child": 9,
            "matcher_manual_retry_reconciliation_seconds": matcher_retry_s,
            "consumer_postcommit_preoffset_sigkills": 1,
            "postgres_server_midtx_sigkills": 1,
            "postgres_intentional_stop_restarts": 3,
            "ledger_preservation_verified_in_all": True,
            "recovery_measurements_are_mode_specific": True,
            "test_verification_timing_matrix": summarize_fault_verification_times(
                clients, consumer, db_midtx, restarts
            ),
            "consumer_reconciliation_seconds": consumer["consumer_restart_reconciliation_ms"] / 1000,
            "server_midtx_rollback_verification_seconds": db_midtx["kill_to_verified_old_state_seconds"],
            "postgres_restarts_seconds": [
                value["stop_to_verified_restore_seconds"] for value in restarts["timings"]],
        },
        "forbidden_cv_inferences": [
            "single full-platform p99 SLA",
            "zero allocations on default C++ matcher",
            "single recovery time for all failure modes",
            "public Render service verified",
            "exactly-once Kafka transport",
        ],
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--folder", type=Path, default=Path("benchmark-results"))
    parser.add_argument("--output", type=Path, default=Path("benchmark-results/cv-acceptance.json"))
    args = parser.parse_args()
    report = summarize(args.folder)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
