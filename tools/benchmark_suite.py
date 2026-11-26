"""Repeatable synthetic TradeLoop *sequential demo* benchmark.

Measures a two-order matched trade including SQLite transaction(s), subprocess
startup and full C++ command replay. NOT network, Kafka, PG-primary, concurrency,
high-frequency latency, or an exchange production workload.
"""
from __future__ import annotations

import argparse
import json
import os
import platform
import statistics
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

from exchangeapp.core import Exchange
from exchangeapp.invariants import audit


def percentile(values: list[float], percent: float) -> float:
    if not values:
        raise ValueError("empty measurement")
    if percent < 0 or percent > 100:
        raise ValueError("invalid percentile")
    ordered = sorted(values)
    index = (len(ordered)-1)*percent/100
    lower = int(index)
    upper = min(lower+1,len(ordered)-1)
    return ordered[lower]+(ordered[upper]-ordered[lower])*(index-lower)


def run_trial(count: int, matcher: str) -> dict:
    if not 1<=count<=1000:
        raise ValueError("1..1000 trades only")
    with tempfile.TemporaryDirectory(prefix="tradeloop-bench-") as root:
        exchange=Exchange(str(Path(root)/"benchmark.sqlite3"),matcher)
        exchange.seed("BenchBuyer",count*200,0)
        exchange.seed("BenchSeller",0,count)
        pair_durations=[]
        start=time.perf_counter_ns()
        for i in range(count):
            started=time.perf_counter_ns()
            exchange.place("BenchSeller",f"seller-{i}","sell",100,1)
            exchange.place("BenchBuyer",f"buyer-{i}","buy",102,1)
            pair_durations.append((time.perf_counter_ns()-started)/1e6)
        elapsed_seconds=(time.perf_counter_ns()-start)/1e9
        state=exchange.state()
        replay=exchange.replay_audit()
        invariant=audit(exchange)
        assert len(state["fills"])==count, "missing fills"
        assert len(state["ledger"])==count*4, "missing ledger postings"
        assert invariant["ok"], invariant
        assert replay["ok"], replay
        return {
            "trades":count, "elapsed_seconds":round(elapsed_seconds,6),
            "trades_per_second":round(count/elapsed_seconds,3),
            "order_pair_p50_ms":round(percentile(pair_durations,50),3),
            "order_pair_p95_ms":round(percentile(pair_durations,95),3),
            "order_pair_p99_ms":round(percentile(pair_durations,99),3),
            "order_pair_max_ms":round(max(pair_durations),3),
            "ledger_entries":len(state["ledger"]),
            "balanced_ledger":True,
            "deterministic_replay":True,
        }


def summarize(rows: list[dict], counts: list[int]) -> list[dict]:
    out=[]
    for count in counts:
        same=[r for r in rows if r["trades"]==count]
        if not same:
            raise ValueError(f"missing sample count {count}")
        # Median of independent trial throughput is less brittle than max.
        # Percentile of pairs is computed within each trial; medians aggregate it.
        def median(key):
            return round(statistics.median(r[key] for r in same),3)
        out.append({
            "trades_per_trial":count,
            "independent_trials":len(same),
            "median_trades_per_second":median("trades_per_second"),
            "median_order_pair_p50_ms":median("order_pair_p50_ms"),
            "median_order_pair_p95_ms":median("order_pair_p95_ms"),
            "median_order_pair_p99_ms":median("order_pair_p99_ms"),
            "range_throughput_trades_per_second":[
                round(min(r["trades_per_second"] for r in same),3),
                round(max(r["trades_per_second"] for r in same),3)
            ],
            "all_accounting_and_replay_checks_passed":all(
                r["balanced_ledger"] and r["deterministic_replay"] for r in same
            ),
        })
    return out


def main() -> None:
    parser=argparse.ArgumentParser()
    parser.add_argument("--counts",default="10,25,50",
                        help="comma-separated independent trade counts (1..1000)")
    parser.add_argument("--repeats",type=int,default=3)
    parser.add_argument("--matcher",default="./build/matching_session")
    parser.add_argument("--output",default="",
                        help="JSON report file (no report committed to Git)")
    args=parser.parse_args()
    try:
        counts=[int(c.strip()) for c in args.counts.split(",")]
    except ValueError:
        parser.error("--counts requires comma-separated integers")
    if not counts or len(set(counts))!=len(counts) or any(c<1 or c>1000 for c in counts):
        parser.error("--counts must be distinct integers between 1 and 1000")
    if not 1<=args.repeats<=10:
        parser.error("--repeats must be between 1 and 10")
    if not Path(args.matcher).is_file():
        parser.error("compiled matching_session executable not found")
    rows=[]
    for count in counts:
        for _ in range(args.repeats):
            record=run_trial(count,args.matcher)
            rows.append(record)
            print(f"trial trades={count} throughput={record['trades_per_second']} "
                  f"pairs/s; p99_pair_ms={record['order_pair_p99_ms']}",flush=True)
    report={
        "schema_version":1,
        "generated_at_utc":datetime.now(timezone.utc).isoformat(),
        "python":platform.python_version(),
        "platform":platform.platform(),
        "python_implementation":platform.python_implementation(),
        "cpu_logical_count":os.cpu_count(),
        "benchmark":"TradeLoop sequential SQLite + C++ subprocess replay demo",
        "scope":"one process; sequential trade pairs; includes matching subprocess, local SQLite, ledger, replay/audit; excludes network, Kafka, PostgreSQL primary, concurrent bots and WebSockets",
        "unit":"one trade = one resting sell limit order + one crossing buy limit order",
        "quantiles":"linear interpolation of sorted per-trade-pair elapsed times within each independent trial",
        "source_commit":os.environ.get("GITHUB_SHA","unrecorded-local"),
        "samples":rows,
        "summary":summarize(rows,counts),
    }
    if args.output:
        destination=Path(args.output)
        destination.parent.mkdir(parents=True,exist_ok=True)
        destination.write_text(json.dumps(report,indent=2,sort_keys=True)+"\n")
    print(json.dumps({"scope":report["scope"],"summary":report["summary"]},
                     indent=2,sort_keys=True))


if __name__=="__main__":
    main()
