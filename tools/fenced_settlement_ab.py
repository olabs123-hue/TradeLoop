"""Same-run paired *local SQLite settlement* benchmark: cold vs fenced warm C++.

This is full synchronous Python local order admission, matching, SQLite ledger
and event transaction. Not Kafka, PG primary, HTTP, concurrency or production.
"""
from __future__ import annotations
import argparse
import json
import os
from pathlib import Path
import statistics
import tempfile
import time

from exchangeapp.core import Exchange
from exchangeapp.fenced_sqlite import FencedSQLiteExchange
from exchangeapp.invariants import audit


def scenario(factory, count: int, binary: str):
    with tempfile.TemporaryDirectory(prefix="tradeloop-fenced-ab-") as directory:
        x=factory(str(Path(directory)/"trade.sqlite3"),binary)
        try:
            x.seed("Buyer",count*200,0)
            x.seed("Seller",0,count)
            start=time.perf_counter_ns()
            for i in range(count):
                x.place("Seller",f"s{i}","sell",100,1)
                result=x.place("Buyer",f"b{i}","buy",102,1)
                if len(result["fills"])!=1:
                    raise AssertionError("missing expected matching fill")
            elapsed_ms=(time.perf_counter_ns()-start)/1e6
            state=x.state()
            report=audit(x)
            replay=x.replay_audit()
            assert report["ok"] and replay["ok"]
            assert len(state["fills"])==count
            assert len(state["ledger"])==count*4
            return elapsed_ms,state["state_hash"]
        finally:
            if hasattr(x,"close"):
                x.close()


def compare(count: int, repeats: int, binary: str) -> dict:
    if not 5<=count<=500 or not 1<=repeats<=10:
        raise ValueError("count must be 5..500 and repeats 1..10")
    trials=[]
    for i in range(repeats):
        first=[("fresh",Exchange),("fenced_warm",FencedSQLiteExchange)]
        if i%2:
            first.reverse()
        results={name:scenario(factory,count,binary) for name,factory in first}
        if results["fresh"][1]!=results["fenced_warm"][1]:
            raise AssertionError("ledger state hashes diverged")
        trials.append({
            "fresh_settlement_ms":round(results["fresh"][0],3),
            "fenced_warm_settlement_ms":round(results["fenced_warm"][0],3),
            "equal_final_state_hash":True,
            "ledger_and_replay_verified":True,
        })
    fresh=statistics.median(t["fresh_settlement_ms"] for t in trials)
    warm=statistics.median(t["fenced_warm_settlement_ms"] for t in trials)
    return {
        "scope":"local sequential SQLite transactional order matching and settlement; no REST, Kafka, PostgreSQL or concurrent users",
        "source_commit":os.environ.get("GITHUB_SHA","unrecorded-local"),
        "trades_per_trial":count,
        "independent_paired_trials":repeats,
        "median_fresh_settlement_ms":round(fresh,3),
        "median_fenced_warm_settlement_ms":round(warm,3),
        "ratio_fresh_to_warm":round(fresh/warm,3),
        "all_final_states_equal":True,
        "trials":trials,
    }


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--trades",type=int,default=40)
    parser.add_argument("--repeats",type=int,default=3)
    parser.add_argument("--matcher",default="./build/matching_session")
    parser.add_argument("--output",default="")
    args=parser.parse_args()
    report=compare(args.trades,args.repeats,args.matcher)
    print(json.dumps(report,indent=2,sort_keys=True))
    if args.output:
        path=Path(args.output)
        path.parent.mkdir(parents=True,exist_ok=True)
        path.write_text(json.dumps(report,indent=2,sort_keys=True)+"\n")


if __name__=="__main__":
    main()
