"""Five independent processes profiling the simulator's default bounded engine.

Per run: 20,000 matching submissions and 5,000 cancels on fixed 512-slot
preallocated SIM book. Exactly zero intercepted C++ new/new[] during all
submit_into/cancel operations; not a whole-system allocation guarantee.
"""
from __future__ import annotations

import argparse
import json
import math
import os
import statistics
from pathlib import Path

from benchmarks.bounded_session_profile import run


def summarize(reports):
    if not isinstance(reports, list) or len(reports) != 5:
        raise AssertionError("five independent timed profiles required")
    fields = ("submit_p50_us","submit_p99_us","matching_only_submit_calls_per_sec")
    for r in reports:
        if (r.get("instrumented_matching_submit_calls") != 20000 or
                r.get("instrumented_cancel_calls") != 5000 or
                r.get("intercepted_global_cpp_new_calls") != 0):
            raise AssertionError("default hot-path allocation or workload acceptance failure")
        for field in fields:
            v=r.get(field)
            if type(v) not in (int,float) or not math.isfinite(v) or v <= 0:
                raise AssertionError("invalid matching profile timing: "+field)
        if r["submit_p50_us"] > r["submit_p99_us"]:
            raise AssertionError("p50 exceeds p99")
    def distribution(field):
        a = [r[field] for r in reports]
        return {"median": round(statistics.median(a), 3),
                "minimum": round(min(a), 3),
                "maximum": round(max(a), 3),
                "each_run": a}
    return {
        "engine": "default local fictional SIM matcher: bounded_matching_session",
        "runs": 5,
        "matching_submissions_per_run": 20000,
        "cancels_per_run": 5000,
        "total_matching_submissions": 100000,
        "total_cancels": 25000,
        "intercepted_cpp_new_calls": 0,
        "submit_p50_microseconds": distribution("submit_p50_us"),
        "submit_p99_microseconds": distribution("submit_p99_us"),
        "matching_only_submissions_per_second": distribution("matching_only_submit_calls_per_sec"),
        "warmup_scope": "preallocated book, seen IDs and output buffer before measured loop; each process starts with empty book and its own 25K-command synthetic workload",
        "limitations": "single-host synthetic engine-only timing, 512 resting slots / 100000 distinct sparse 64-bit IDs / one 4096-tick collar; excludes parsing, gateway, DB, Kafka, network and production sustained load",
        "production_slo_proven": False,
    }


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--binary",type=Path,default=Path("build/bounded_matching_session"))
    p.add_argument("--output",type=Path,default=Path("artifacts/default-bounded-5run.json"))
    args=p.parse_args()
    if args.binary.name != "bounded_matching_session":
        p.error("cannot benchmark legacy executable as bounded default")
    results=[run(args.binary.resolve()) for _ in range(5)]
    summary=summarize(results)
    args.output.parent.mkdir(parents=True,exist_ok=True)
    args.output.write_text(json.dumps(summary,indent=2,sort_keys=True)+"\n")
    print(json.dumps(summary,indent=2,sort_keys=True))


if __name__=="__main__":
    main()
