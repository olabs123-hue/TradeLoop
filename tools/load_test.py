"""Reproducible local END-TO-END demonstration benchmark, not HFT engine latency.

This runs the demo's SQLite transaction + C++ replay subprocess per order.
"""
from __future__ import annotations
import argparse
import json
import statistics
import tempfile
import time
from pathlib import Path
from exchangeapp.core import Exchange

def run(count: int, matcher: str):
    with tempfile.TemporaryDirectory() as directory:
        x=Exchange(str(Path(directory)/'load.sqlite3'),matcher)
        x.seed('buyer',count*200,0)
        x.seed('seller',0,count)
        durations=[]
        start=time.perf_counter()
        for i in range(count):
            before=time.perf_counter()
            x.place('seller',f's{i}','sell',100,1)
            x.place('buyer',f'b{i}','buy',100,1)
            durations.append((time.perf_counter()-before)*1000)
        total=time.perf_counter()-start
        s=x.state(); replay=x.replay_audit()
        assert len(s['fills'])==count
        assert len(s['ledger'])==count*4
        assert replay['ok']
        durations.sort()
        return {'synthetic_trades':count,'throughput_trades_per_second':round(count/total,2),
                'two_order_pair_p50_ms':round(durations[int((count-1)*.50)],3),
                'two_order_pair_p99_ms':round(durations[int((count-1)*.99)],3),
                'settlement_records':len(s['ledger']),'replay_hash_equal':replay['ok'],
                'scope':'local single-process sequential demo; includes SQLite and fresh C++ replay for every order; no Kafka or network'}

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--trades',type=int,default=40)
    parser.add_argument('--matcher',default='./build/bounded_matching_session')
    args=parser.parse_args()
    if not 1<=args.trades<=1000:parser.error('choose 1 to 1000 trades')
    print(json.dumps(run(args.trades,args.matcher),indent=2))
if __name__=='__main__':main()
