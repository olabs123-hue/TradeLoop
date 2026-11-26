"""Disposable PostgreSQL streaming replication + controlled promotion smoke test.

NOT automatic failover. Primary must be fenced/stopped before standby promotion.
Run: prepare; standby; stop primary via compose; promote; verify-promoted.
"""
from __future__ import annotations
import argparse
import hashlib
import json
import os
import time
from pathlib import Path

import psycopg
from psycopg.rows import dict_row

from exchangeapp.pg_core import PostgresExchange
from exchangeapp.invariants import audit

PRIMARY=os.environ.get("TRADELOOP_HA_PRIMARY_DSN",
    "postgresql://tradeloop:tradeloop@localhost:55431/tradeloop")
STANDBY=os.environ.get("TRADELOOP_HA_STANDBY_DSN",
    "postgresql://tradeloop:tradeloop@localhost:55432/tradeloop")
MATCHER=str(Path(__file__).resolve().parents[1]/"build"/"matching_session")
EVIDENCE=Path("/tmp/tradeloop-pg-ha-state.json")

# The comparison never requests an advisory lock on a read-only standby.
QUERIES={
    "accounts":"SELECT id,cash,inventory,cash_locked,inventory_locked,seed_cash,seed_inventory FROM accounts ORDER BY id",
    "orders":"SELECT id,account,side,limit_price,quantity,remaining,status FROM orders ORDER BY id",
    "fills":"SELECT id,maker,taker,buyer,seller,price,quantity FROM fills ORDER BY id",
    "ledger":"SELECT fill_id,account,asset,delta FROM ledger ORDER BY fill_id,account,asset",
    "commands":"SELECT seq,kind,order_id,side,price,quantity FROM commands ORDER BY seq",
    "events":"SELECT stable_id,kind,payload FROM events ORDER BY id",
}

def connect(dsn):
    return psycopg.connect(dsn,autocommit=True,row_factory=dict_row,connect_timeout=3)

def snapshot(dsn):
    with connect(dsn) as con:
        return {name:[dict(x) for x in con.execute(query)] for name,query in QUERIES.items()}

def prepare():
    x=PostgresExchange(PRIMARY,MATCHER)
    x.seed("HaBuyer",10000,0)
    x.seed("HaSeller",0,10)
    x.place("HaSeller","ha-sell-1","sell",100,7)
    result=x.place("HaBuyer","ha-buy-1","buy",105,3)
    assert len(result["fills"])==1
    assert audit(x)["ok"]
    assert x.replay_audit()["ok"]
    state=snapshot(PRIMARY)
    assert len(state["ledger"])==4
    EVIDENCE.write_text(json.dumps(state,sort_keys=True))
    print("PASS: authoritative trade committed and evidence saved")

def verify_standby():
    expected=json.loads(EVIDENCE.read_text())
    last=None
    for attempt in range(70):
        try:
            with connect(STANDBY) as con:
                assert con.execute("SELECT pg_is_in_recovery() AS recovery").fetchone()["recovery"]
            current=snapshot(STANDBY)
            if current==expected:
                # Ensure the follower is read only before promotion.
                try:
                    with connect(STANDBY) as con:
                        con.execute("INSERT INTO accounts(id,cash,inventory,seed_cash,seed_inventory) VALUES('Illegal',0,0,0,0)")
                except psycopg.errors.ReadOnlySqlTransaction:
                    print("PASS: streaming replica caught up and rejects writes")
                    return
                raise AssertionError("replica unexpectedly allowed writes")
            last="Replica data has not caught up"
        except (psycopg.OperationalError,psycopg.errors.UndefinedTable) as exc:
            last=repr(exc)
        time.sleep(1)
    raise AssertionError(f"standby never caught up: {last}")

def verify_promoted():
    expected=json.loads(EVIDENCE.read_text())
    with connect(STANDBY) as con:
        assert con.execute("SELECT pg_is_in_recovery() AS recovery").fetchone()["recovery"] is False
    assert snapshot(STANDBY)==expected, "committed entries lost across promotion"
    x=PostgresExchange(STANDBY,MATCHER)
    result=x.place("HaBuyer","ha-post-promotion","buy",104,1)
    assert len(result["fills"])==1
    assert result["fills"][0]["price"]==100
    assert audit(x)["ok"]
    assert x.replay_audit()["ok"]
    post=snapshot(STANDBY)
    assert len(post["fills"])==2 and len(post["ledger"])==8
    assert len(post["events"])>len(expected["events"])
    print("PASS: standby promoted, old ledger preserved, new trade settled and replay verified")

def verify_logical_restore():
    restored=os.environ.get("TRADELOOP_HA_RESTORE_DSN",
        "postgresql://tradeloop:tradeloop@localhost:55432/tradeloop_restore_test")
    original=snapshot(STANDBY)
    assert snapshot(restored)==original, "logical backup did not preserve full trade state"
    x=PostgresExchange(restored,MATCHER)
    assert audit(x)["ok"]
    assert x.replay_audit()["ok"]
    # Confirm the restored database is writable and settlement remains correct.
    result=x.place("HaBuyer","restored-trade","buy",103,1)
    assert len(result["fills"])==1 and result["fills"][0]["price"]==100
    assert audit(x)["ok"]
    assert x.replay_audit()["ok"]
    assert snapshot(STANDBY)==original, "source unexpectedly modified"
    print("PASS: logical restore preserves ledger and supports a new trade")

if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("phase",choices=["prepare","standby","verify-promoted","verify-restore"])
    phase=parser.parse_args().phase
    {"prepare":prepare,"standby":verify_standby,
     "verify-promoted":verify_promoted,"verify-restore":verify_logical_restore}[phase]()
