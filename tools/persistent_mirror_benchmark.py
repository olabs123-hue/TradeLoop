"""Paired measurement: persistent committed-command mirror vs restart/replay.

Only matches and replays synthetic C++ commands. No HTTP, settlement, Kafka,
PostgreSQL or trading through the API. Compares identical final JSON replies.
"""
from __future__ import annotations
import argparse
import json
import os
from pathlib import Path
import sqlite3
import statistics
import subprocess
import tempfile
import time

from exchangeapp.matcher_mirror import CommittedMatcherMirror


def build_commands(count: int) -> list[tuple]:
    if not 10 <= count <= 1000:
        raise ValueError("count must be 10..1000")
    out=[]
    for seq in range(1,count+1):
        if seq > 10 and seq%13==0:
            out.append((seq,"C",seq-7,None,None,None))
        else:
            out.append((seq,"N",seq,"S" if seq%2 else "B",100+seq%4,1+seq%3))
    return out


def serial(row):
    _,kind,oid,side,price,qty=row
    return f"C {oid}" if kind=="C" else f"N {oid} {side} {price} {qty}"


def trial(count: int, binary: str) -> dict:
    commands=build_commands(count)
    all_lines=[]
    mirror_ns=[]
    baseline_ns=[]
    with tempfile.TemporaryDirectory(prefix="tradeloop-mirror-bench-") as folder:
        dbpath=str(Path(folder)/"journal.sqlite3")
        with sqlite3.connect(dbpath) as db:
            db.execute("""CREATE TABLE commands(
                seq INTEGER PRIMARY KEY, kind TEXT NOT NULL,
                order_id INTEGER NOT NULL, side TEXT, price INTEGER, quantity INTEGER)""")
        with CommittedMatcherMirror(dbpath,binary) as mirror:
            mirror.sync()
            for command in commands:
                with sqlite3.connect(dbpath) as db:
                    db.execute("INSERT INTO commands VALUES(?,?,?,?,?,?)",command)
                all_lines.append(serial(command))
                # In both cases, the command is already durable before matching.
                # Alternate order to reduce transient bias between methods.
                def persistent():
                    begin=time.perf_counter_ns()
                    result=mirror.sync()
                    return time.perf_counter_ns()-begin,result["last_result"]
                def fresh():
                    begin=time.perf_counter_ns()
                    result=subprocess.run(
                        [binary,"--skip-output",str(len(all_lines)-1)],
                        input="\n".join(all_lines)+"\n",
                        capture_output=True,text=True,check=True,timeout=15,
                    )
                    elapsed=time.perf_counter_ns()-begin
                    output=result.stdout.splitlines()
                    assert len(output)==1
                    return elapsed,json.loads(output[0])
                if command[0]%2:
                    a,p=persistent()
                    b,f=fresh()
                else:
                    b,f=fresh()
                    a,p=persistent()
                assert p==f, f"matching results diverged at sequence {command[0]}"
                mirror_ns.append(a)
                baseline_ns.append(b)
            assert mirror.sync()["committed_commands"]==count
    return {
        "commands":count,
        "total_persistent_ms":round(sum(mirror_ns)/1e6,3),
        "total_fresh_replay_ms":round(sum(baseline_ns)/1e6,3),
        "median_persistent_command_ms":round(statistics.median(mirror_ns)/1e6,4),
        "median_fresh_command_ms":round(statistics.median(baseline_ns)/1e6,4),
        "all_matching_results_equal":True,
    }


def run(count: int, repeats: int, binary: str) -> dict:
    if not 1 <= repeats <= 10:
        raise ValueError("repeats must be 1..10")
    rows=[trial(count,binary) for _ in range(repeats)]
    p=statistics.median(row["total_persistent_ms"] for row in rows)
    f=statistics.median(row["total_fresh_replay_ms"] for row in rows)
    return {
        "scope":"SQLite committed command journal mirror versus fresh C++ subprocess replay for each command; excludes trading settlement, API, network and Kafka/PostgreSQL",
        "source_commit":os.environ.get("GITHUB_SHA","unrecorded-local"),
        "commands_per_trial":count,
        "independent_trials":repeats,
        "median_total_persistent_ms":round(p,3),
        "median_total_fresh_replay_ms":round(f,3),
        "paired_total_speedup_ratio":round(f/p,3),
        "all_matching_results_equal":all(r["all_matching_results_equal"] for r in rows),
        "trials":rows,
    }


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--count",type=int,default=120)
    parser.add_argument("--repeats",type=int,default=3)
    parser.add_argument("--matcher",default="./build/matching_session")
    parser.add_argument("--output",default="")
    args=parser.parse_args()
    result=run(args.count,args.repeats,args.matcher)
    print(json.dumps(result,indent=2,sort_keys=True))
    if args.output:
        path=Path(args.output)
        path.parent.mkdir(parents=True,exist_ok=True)
        path.write_text(json.dumps(result,indent=2,sort_keys=True)+"\n")


if __name__=="__main__":
    main()
