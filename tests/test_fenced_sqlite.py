"""Opt-in local SQLite fenced matching must preserve ledger/worker consistency."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import subprocess
import sys

import pytest
from fastapi.testclient import TestClient

from exchangeapp.core import Exchange, TradingError
from exchangeapp.fenced_sqlite import FencedSQLiteExchange
from exchangeapp.invariants import audit
from exchangeapp.api import create_app

MATCHER=str(Path(__file__).resolve().parents[1]/"build"/"matching_session")


def test_fenced_matches_default_and_preserves_warm_pid(tmp_path):
    warm=FencedSQLiteExchange(str(tmp_path/"warm.sqlite3"), MATCHER)
    cold=Exchange(str(tmp_path/"cold.sqlite3"), MATCHER)
    try:
        for x in (warm,cold):
            x.seed("Buyer",9000,0)
            x.seed("Seller",0,25)
            x.place("Seller","s1","sell",100,9)
            x.place("Buyer","b1","buy",103,4)
        pid=warm._warm._proc.pid
        for x in (warm,cold):
            x.place("Buyer","b2","buy",100,2)
            x.cancel("Seller",1)
        assert warm._warm._proc.pid==pid, "worker restarted between commits"
        assert warm.state()["state_hash"]==cold.state()["state_hash"]
        assert audit(warm)["ok"]
        assert warm.replay_audit()["ok"]
        assert warm.place("Buyer","b1","buy",103,4)["replayed"]
    finally:
        warm.close()


def test_rollback_discards_uncommitted_worker_state(tmp_path):
    x=FencedSQLiteExchange(str(tmp_path/"trade.sqlite3"),MATCHER)
    try:
        x.seed("Buyer",8000,0);x.seed("Seller",0,10)
        x.place("Seller","s","sell",100,7)
        old_hash=x.state()["state_hash"]
        previous_pid=x._warm._proc.pid
        x.inject_failure="before_commit"
        with pytest.raises(TradingError):
            x.place("Buyer","should_rollback","buy",105,3)
        del x.inject_failure
        assert x.state()["state_hash"]==old_hash
        assert not x.matcher_health()["worker_alive"]
        good=x.place("Buyer","should_rollback","buy",105,3)
        assert len(good["fills"])==1
        assert x._warm._proc.pid!=previous_pid
        assert audit(x)["ok"] and x.replay_audit()["ok"]
    finally:x.close()


def test_multi_instance_commits_and_worker_death(tmp_path):
    path=str(tmp_path/"trades.sqlite3")
    first=FencedSQLiteExchange(path,MATCHER)
    second=FencedSQLiteExchange(path,MATCHER)
    try:
        first.seed("Buyer",50000,0);first.seed("Seller",0,100)
        first.place("Seller","s1","sell",100,30)
        second.place("Buyer","b1","buy",105,5)
        first.place("Seller","s2","sell",102,10)
        second.place("Buyer","b2","buy",103,4)
        second._warm._proc.kill()
        second._warm._proc.wait(timeout=5)
        assert second.place("Buyer","b3","buy",100,2)["order"]["id"]==5
        assert audit(first)["ok"]
        assert first.replay_audit()["ok"]
        assert first.state()["state_hash"]==second.state()["state_hash"]
    finally:
        first.close();second.close()


def test_concurrent_sqlite_writers_no_duplicate_fills(tmp_path):
    path=str(tmp_path/"thread.sqlite3")
    a=FencedSQLiteExchange(path,MATCHER)
    b=FencedSQLiteExchange(path,MATCHER)
    try:
        a.seed("Buyer",50000,0);a.seed("Seller",0,60)
        a.place("Seller","resting","sell",100,40)
        def trade(i):
            x=a if i%2 else b
            return x.place("Buyer",f"b{i}","buy",105,1)
        with ThreadPoolExecutor(max_workers=5) as executor:
            results=list(executor.map(trade,range(20)))
        assert len({fill["id"] for r in results for fill in r["fills"]})==20
        assert len(a.state()["ledger"])==80
        assert audit(a)["ok"] and a.replay_audit()["ok"]
    finally:a.close();b.close()


def test_sigkill_before_commit_private_matcher_never_posts_ledger(tmp_path):
    x=FencedSQLiteExchange(str(tmp_path/"crash.sqlite3"),MATCHER)
    try:
        x.seed("Buyer",5000,0);x.seed("Seller",0,10)
        x.place("Seller","s1","sell",100,4)
        before=x.state()["state_hash"]
        child=subprocess.run([sys.executable,"-m","exchangeapp.fenced_chaos_kill",
                              x.path,MATCHER,"Buyer","crash-buy"],timeout=20)
        assert child.returncode == -9
        assert x.state()["state_hash"]==before
        good=x.place("Buyer","crash-buy","buy",102,2)
        assert len(good["fills"])==1
        assert audit(x)["ok"] and x.replay_audit()["ok"]
    finally:x.close()


def test_opt_in_api_uses_fenced_exchange(tmp_path):
    app=create_app(str(tmp_path/"api.sqlite3"),MATCHER,fenced_matcher=True)
    assert isinstance(app.state.exchange,FencedSQLiteExchange)
    with TestClient(app) as client:
        assert client.post("/api/accounts",json={
            "account":"Buyer","cash":10000,"inventory":0}).status_code==201
        assert client.post("/api/accounts",json={
            "account":"Seller","cash":0,"inventory":10}).status_code==201
        for account,side,price,quantity in [
            ("Seller","sell",100,4),("Buyer","buy",102,2)
        ]:
            response=client.post("/api/orders",json={
                "account":account,"request_key":account,
                "side":side,"price":price,"quantity":quantity})
            assert response.status_code==201,response.text
        assert len(client.get("/api/state").json()["fills"])==1
        assert client.get("/api/invariant-audit").json()["ok"]
        assert client.get("/api/replay-audit").json()["ok"]
    app.state.exchange.close()
