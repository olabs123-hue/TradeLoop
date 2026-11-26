"""Paired, same-run evaluation of C++ matching JSON response overhead.

Not the full exchange and not a trading throughput benchmark: identical command
history, exactly equal final matching result, alternating invocation order.
"""
from __future__ import annotations
import argparse
import json
import statistics
import subprocess
import time
from pathlib import Path


def history(count: int) -> str:
    if not 1 <= count <= 3000:
        raise ValueError("invalid command count")
    # Alternate price-compatible orders; avoid dependence on random state.
    return "".join(
        f"N {i} {'S' if i%2 else 'B'} {100+(i%7)} 1\n"
        for i in range(1,count+1)
    )


def invoke(binary: str, script: str, skip: int | None):
    args=[binary] if skip is None else [binary,"--skip-output",str(skip)]
    start=time.perf_counter_ns()
    completed=subprocess.run(args,input=script,text=True,
                             capture_output=True,check=True,timeout=15)
    elapsed=(time.perf_counter_ns()-start)/1e6
    lines=completed.stdout.splitlines()
    return elapsed,len(completed.stdout.encode()),json.loads(lines[-1]),len(lines)


def evaluate(binary: str, command_count: int, pairs: int) -> dict:
    if not 2<=command_count<=3000 or not 1<=pairs<=20:
        raise ValueError("count must be 2..3000 and pairs 1..20")
    stream=history(command_count)
    timing={"full":[],"last_only":[]}
    bytes_per_mode={}
    # Warmup both modes so cold process/disk initialization does not bias one.
    invoke(binary,stream,None)
    invoke(binary,stream,command_count-1)
    for trial in range(pairs):
        mode_order=("full","last_only") if trial%2==0 else ("last_only","full")
        outcomes={}
        for mode in mode_order:
            skip=None if mode=="full" else command_count-1
            duration,bytes_sent,last,line_count=invoke(binary,stream,skip)
            timing[mode].append(duration)
            bytes_per_mode[mode]=bytes_sent
            outcomes[mode]=last
            assert line_count==(command_count if mode=="full" else 1)
        assert outcomes["full"]==outcomes["last_only"], "matcher changed final result"
    full=statistics.median(timing["full"])
    compact=statistics.median(timing["last_only"])
    return {
        "history_commands":command_count,
        "paired_trials":pairs,
        "full_stdout_bytes":bytes_per_mode["full"],
        "last_only_stdout_bytes":bytes_per_mode["last_only"],
        "bytes_saved_pct":round(
            100*(1-bytes_per_mode["last_only"]/bytes_per_mode["full"]),2),
        "full_median_subprocess_ms":round(full,3),
        "last_only_median_subprocess_ms":round(compact,3),
        "measured_latency_ratio_full_over_last":round(full/compact,3),
        "final_trade_result_identical":True,
        "scope":"C++ process launch, historical replay and stdout JSON only; excludes SQLite ledger, network, Kafka and PostgreSQL",
        "interpretation":"single-run paired experiment; timing not guaranteed and not full trading latency",
    }


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--matcher",default="./build/matching_session")
    p.add_argument("--commands",type=int,default=500)
    p.add_argument("--pairs",type=int,default=7)
    p.add_argument("--output",default="")
    args=p.parse_args()
    result=evaluate(args.matcher,args.commands,args.pairs)
    print(json.dumps(result,indent=2,sort_keys=True))
    if args.output:
        target=Path(args.output)
        target.parent.mkdir(parents=True,exist_ok=True)
        target.write_text(json.dumps(result,indent=2,sort_keys=True)+"\n")


if __name__=="__main__":
    main()
