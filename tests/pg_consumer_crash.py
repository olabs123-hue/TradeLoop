"""Disposable CI: kill a Kafka consumer after PG apply, before offset commit.

Parent verifies durable ledger deduplication when the SAME group reconsumes the
fill after the child's SIGKILL. No production RTO/HA or real-money support.
"""
from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import psycopg
from confluent_kafka import Consumer, Producer

from bridge.pg_projection import apply_event, install, verify
from exchangeapp.pg_core import PostgresExchange
from exchangeapp.pg_outbox import PgOutbox, TOPIC
from exchangeapp.pg_reconcile import check

DSN = os.environ.get("TRADELOOP_PG_DSN")
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
MATCHER = str(Path(__file__).resolve().parents[1] / "build" / "bounded_matching_session")
SCHEMA = "tradeloop_consumer_crash_projection"
GROUP = "tradeloop-consumer-kill-ci"


def require_disposable():
    if not DSN or os.environ.get("TRADELOOP_DISPOSABLE_INTEGRATION") != "1":
        raise RuntimeError("disposable PG/Kafka CI opt-in required")


def consume(group):
    c = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": group,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "session.timeout.ms": 6000,
        "heartbeat.interval.ms": 2000,
    })
    c.subscribe([TOPIC])
    return c


def child(target, group=GROUP, schema=SCHEMA):
    require_disposable()
    consumer = consume(group)
    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute("SET search_path TO " + schema)
        until = time.monotonic() + 90
        while time.monotonic() < until:
            msg = consumer.poll(.4)
            if msg is None:
                continue
            if msg.error():
                raise RuntimeError(str(msg.error()))
            event = json.loads(msg.value())
            was_applied = apply_event(conn, event)
            if event["event_id"] == target:
                if not was_applied:
                    raise AssertionError("target fill was unexpectedly already projected")
                # Transaction is committed, but Kafka offset is intentionally NOT.
                os.kill(os.getpid(), signal.SIGKILL)
            consumer.commit(message=msg, asynchronous=False)
    raise TimeoutError("target FillSettled event not consumed")


def run(suffix=""):
    require_disposable()
    # Only generated, bounded alphanumeric names reach identifiers.
    if not suffix.isalnum() and suffix:
        raise ValueError("alphanumeric suffix required")
    if len(suffix) > 8:
        raise ValueError("suffix too long")
    schema = SCHEMA + ("_" + suffix.lower() if suffix else "")
    group = GROUP + ("-" + suffix if suffix else "")
    buyer, seller = "KillConsumerBuyer" + suffix, "KillConsumerSeller" + suffix
    x = PostgresExchange(DSN, MATCHER)
    x.seed(buyer, 1000, 0)
    x.seed(seller, 0, 2)
    x.place(seller, "sell", "sell", 100, 2)
    settled = x.place(buyer, "buy", "buy", 101, 1)["fills"]
    if len(settled) != 1:
        raise AssertionError("must create exactly one target fill")
    target = "fill:" + str(settled[0]["id"])

    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute("DROP SCHEMA IF EXISTS " + schema + " CASCADE")
        conn.execute("CREATE SCHEMA " + schema)
        conn.execute("SET search_path TO " + schema)
        install(conn)

    publisher = Producer({"bootstrap.servers":BOOTSTRAP,
                          "enable.idempotence":True,"acks":"all"})
    outbox = PgOutbox(DSN)
    while outbox.pending(1):
        outbox.run_once(publisher, max_events=100)

    started = time.monotonic_ns()
    proc = subprocess.run([sys.executable, "-m", "tests.pg_consumer_crash",
                           "child", "--target", target, "--schema", schema,
                           "--group", group], timeout=110)
    if proc.returncode != -9:
        raise AssertionError("consumer did not die after PG commit: " + str(proc.returncode))
    killed_at = time.monotonic_ns()

    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute("SET search_path TO " + schema)
        row = conn.execute("SELECT stable_id FROM processed_events WHERE stable_id=%s",
                           (target,)).fetchone()
        if not row:
            raise AssertionError("fill was not committed before child death")
        fill_id = settled[0]["id"]
        count = conn.execute("SELECT COUNT(*) FROM projected_ledger WHERE fill_id=%s",
                             (fill_id,)).fetchone()[0]
        if count != 4:
            raise AssertionError("incomplete ledger before restart")

    with x.tx() as tx:
        all_ids = {row["stable_id"] for row in
                   x.rows(tx, "SELECT stable_id FROM events ORDER BY id")}
    consumer = consume(group)
    duplicates = 0
    target_redelivered = False
    try:
        with psycopg.connect(DSN, autocommit=True) as conn:
            conn.execute("SET search_path TO " + schema)
            until = time.monotonic() + 65
            while time.monotonic() < until:
                existing = {row[0] for row in conn.execute(
                    "SELECT stable_id FROM processed_events").fetchall()}
                if all_ids <= existing and target_redelivered:
                    break
                msg = consumer.poll(.5)
                if msg is None:
                    continue
                if msg.error():
                    raise RuntimeError(str(msg.error()))
                event = json.loads(msg.value())
                was_applied = apply_event(conn, event)
                if not was_applied:
                    duplicates += 1
                if event["event_id"] == target:
                    if was_applied:
                        raise AssertionError("redelivered fill was applied twice")
                    target_redelivered = True
                consumer.commit(message=msg, asynchronous=False)
            else:
                raise TimeoutError("consumer restart did not replay fill and catch up")
            if not verify(conn)["balanced"]:
                raise AssertionError("ledger mismatch after restart")
    finally:
        consumer.close()

    reconciliation = check(DSN, schema)
    if not reconciliation["ok"]:
        raise AssertionError("post-crash PG reconciliation failed: " + str(reconciliation))
    return {
        "scope":"one disposable Kafka consumer SIGKILL after PG commit and before offset commit",
        "consumer_group": group,
        "projection_schema": schema,
        "child_kill_to_full_reconciliation_seconds": round((time.monotonic_ns() - killed_at) / 1e9, 6),
        "fault_initiation_to_verified_recovery_seconds": round((time.monotonic_ns() - started) / 1e9, 6),
        "target_fill":target,
        "actual_sigkill":True,
        "ledger_postings_per_fill":4,
        "same_group_fill_redelivered":target_redelivered,
        "duplicate_events_skipped":duplicates,
        "consumer_restart_reconciliation_ms":round(
            (time.monotonic_ns()-killed_at)/1e6,3),
        "child_lifecycle_ms":round((killed_at-started)/1e6,3),
        "full_primary_projection_reconciliation":True,
        "not_proven":"production consumer orchestration, HA, RTO/RPO, security or end-to-end sustained lag",
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("run","child"))
    parser.add_argument("--target",default="")
    parser.add_argument("--schema",default=SCHEMA)
    parser.add_argument("--group",default=GROUP)
    args = parser.parse_args()
    if args.mode == "child":
        child(args.target, args.group, args.schema)
    else:
        report = run()
        output = Path("benchmark-results/consumer-kill.json")
        output.parent.mkdir(parents=True,exist_ok=True)
        output.write_text(json.dumps(report,indent=2,sort_keys=True)+"\n")
        print(json.dumps(report,indent=2,sort_keys=True))


if __name__ == "__main__":
    main()
