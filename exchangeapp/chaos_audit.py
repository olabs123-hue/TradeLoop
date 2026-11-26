"""Isolated local-only SIGKILL + replay demo; never touches running trade accounts."""
from __future__ import annotations
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from .core import Exchange


def run_isolated(matcher: str, faults: int=3) -> dict:
    if not 1<=faults<=5:
        raise ValueError('invalid number of chaos trials')
    matcher=str(Path(matcher).resolve())
    with tempfile.TemporaryDirectory(prefix='tradeloop-chaos-') as path:
        db=str(Path(path)/'chaos.sqlite3')
        engine=Exchange(db,matcher)
        engine.seed('buyer',10000,0)
        engine.seed('seller',0,10)
        engine.place('seller','s1','sell',100,5)
        original=engine.state()['state_hash']
        for i in range(faults):
            child=subprocess.run([sys.executable,'-m','exchangeapp.chaos_kill',db,matcher,'buyer',f'crash-{i}'],
                                 stdout=subprocess.PIPE,stderr=subprocess.PIPE,timeout=10)
            if child.returncode!=-9:
                raise RuntimeError(f'expected child SIGKILL, got exit {child.returncode}')
            if engine.state()['state_hash']!=original:
                raise RuntimeError('uncommitted settlement state leaked after SIGKILL')
            if engine.state()['fills']:
                raise RuntimeError('uncommitted fill survived SIGKILL')
        completed=engine.place('buyer','crash-0','buy',102,2)
        if len(completed['fills'])!=1:
            raise RuntimeError('recovery retry failed to settle')
        replay=engine.replay_audit()
        if not replay['ok']:
            raise RuntimeError('replay mismatch')
        return {'faults_injected':faults,'all_precommit_rollbacks_clean':True,
                'retry_settled_once':True,'ledger_rows_after_retry':len(engine.state()['ledger']),
                'replay_hash_equal':True,'scope':'isolated local SQLite SIGKILL boundary; no live Kafka/Postgres failure test'}
