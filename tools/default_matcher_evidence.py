"""Validate six directly comparable default-engine allocation benchmarks.

These are MatchingEngine::submit experiments, not the FastAPI/PG/Kafka pipeline.
Do not infer zero allocation from a separate bounded matcher or opt-in flags.
"""
from __future__ import annotations

import argparse
import json
import math
from pathlib import Path

INPUTS = (
    ("default", "engine-profile.json", (False, False, False, False, False)),
    ("reserved", "engine-profile-reserved.json", (True, False, False, False, False)),
    ("reused_result", "engine-profile-reused-result.json", (True, True, False, False, False)),
    ("recycled_nodes", "engine-profile-recycled-nodes.json", (True, True, True, False, False)),
    ("recycled_levels", "engine-profile-recycled-levels.json", (True, True, True, True, False)),
    ("recycled_index", "engine-profile-recycled-index.json", (True, True, True, True, True)),
)
METRICS = ("p50_us", "p95_us", "p99_us", "max_us", "orders_per_sec")
FLAGS = ("reserved_order_capacity", "reuse_trade_result", "recycle_order_nodes", "recycle_price_levels", "recycle_order_index")


class EvidenceError(ValueError):
    pass


def report(folder: Path) -> dict:
    results = {}
    expected_identity = None
    for name, filename, expected_flags in INPUTS:
        try:
            data = json.loads((folder / filename).read_text(encoding="utf-8"))
        except (ValueError, OSError) as exc:
            raise EvidenceError("missing/invalid: " + filename) from exc
        if not isinstance(data, dict) or data.get("schema_version") != 1:
            raise EvidenceError("invalid benchmark schema: " + name)
        if tuple(data.get(flag) for flag in FLAGS) != expected_flags:
            raise EvidenceError("unexpected optimization configuration: " + name)
        if data.get("scope") != "single-process C++17 MatchingEngine::submit; not end-to-end":
            raise EvidenceError("misleading benchmark scope: " + name)
        identity = (data.get("orders"), data.get("seed"))
        if (type(identity[0]) is not int or identity[0] < 1 or
                type(identity[1]) is not int or identity[1] < 0):
            raise EvidenceError("invalid workload identity: " + name)
        if expected_identity is None:
            expected_identity = identity
        elif identity != expected_identity:
            raise EvidenceError("different workload used: " + name)
        for field in METRICS:
            val = data.get(field)
            if type(val) not in (int, float) or not math.isfinite(val) or val <= 0:
                raise EvidenceError("invalid timing/throughput: " + name + "/" + field)
        for field in ("operator_new_calls", "orders_with_operator_new_calls"):
            val = data.get(field)
            if type(val) is not int or val < 0:
                raise EvidenceError("invalid allocation count: " + name + "/" + field)
        if data["orders_with_operator_new_calls"] > identity[0] or (
                data["operator_new_calls"] < data["orders_with_operator_new_calls"]):
            raise EvidenceError("impossible allocation counters: " + name)
        results[name] = {
            "p99_us": data["p99_us"],
            "orders_per_sec": data["orders_per_sec"],
            "operator_new_calls": data["operator_new_calls"],
            "orders_with_operator_new_calls": data["orders_with_operator_new_calls"],
            "measured_zero_intercepted_allocations": data["operator_new_calls"] == 0,
        }
    return {
        "workload_orders": expected_identity[0],
        "workload_seed": expected_identity[1],
        "scope": "default C++17 MatchingEngine submit and five opt-in variants, engine-only",
        "default_engine_zero_intercepted_allocations_proven_in_this_run":
            results["default"]["measured_zero_intercepted_allocations"],
        "production_zero_allocations_proven": False,
        "results": results,
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--folder", type=Path, default=Path("artifacts"))
    parser.add_argument("--output", type=Path, default=Path("artifacts/default-matcher-evidence.json"))
    args = parser.parse_args()
    outcome = report(args.folder)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(outcome, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps(outcome, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
