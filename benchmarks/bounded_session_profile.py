"""Reproducible same-engine matching p99/throughput/allocation evidence.

Creates 20,000 accepted fictional limit orders + 5,000 cancellations;
the profile measures *only* timed C++ matching submissions, not API, Kafka,
PostgreSQL, parsing or full-process wall throughput.
"""
from __future__ import annotations
import argparse
import json
import subprocess
from pathlib import Path


def run(binary: Path) -> dict:
    commands = []
    for i in range(5000):
        base = i * 4 + 1
        commands.extend([
            f"N {base} S 100 1",
            f"N {base+1} S 100 1",
            f"N {base+2} S 102 1",
            f"C {base+2}",
            f"N {base+3} B 100 2",
        ])
    child = subprocess.run(
        [str(binary), "--profile-matching"], input="\n".join(commands) + "\n",
        text=True, capture_output=True, check=True, timeout=30,
    )
    if child.stdout or not child.stderr.startswith("MATCH_PROFILE "):
        raise AssertionError("unexpected profiler output: " + child.stderr)
    values = dict(part.split("=", 1) for part in
                  child.stderr.split("MATCH_PROFILE ", 1)[1].strip().split())
    if (int(values["submitted"]) != 20000 or int(values["canceled"]) != 5000 or
        int(values["rejected"]) != 0 or int(values["intercepted_new_calls"]) != 0):
        raise AssertionError("invalid bounded session benchmark counters: " + str(values))
    p50 = float(values["submit_p50_us"])
    p99 = float(values["submit_p99_us"])
    throughput = float(values["submit_calls_per_sec"])
    if not 0 < p50 <= p99 < float("inf") or not 0 < throughput < float("inf"):
        raise AssertionError("invalid benchmark timing")
    return {
        "scope": "one fixed-grid 512-resting-slot C++ command-session matcher; 20K submits + 5K cancellations; not end-to-end platform",
        "instrumented_matching_submit_calls": 20000,
        "instrumented_cancel_calls": 5000,
        "intercepted_global_cpp_new_calls": 0,
        "submit_p50_us": p50,
        "submit_p99_us": p99,
        "matching_only_submit_calls_per_sec": throughput,
        "method": "steady_clock timed submit_into calls, nearest-rank p99; process input/output and cancellation time excluded from throughput",
        "not_proven": "no allocations in Python/SQL/Kafka, unrestricted-size engine, or end-to-end full-platform p99/throughput",
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=Path, default=Path("build/bounded_matching_session"))
    parser.add_argument("--output", type=Path, default=Path("artifacts/bounded-session-profile.json"))
    args = parser.parse_args()
    report = run(args.binary.resolve())
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    print(json.dumps(report, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
