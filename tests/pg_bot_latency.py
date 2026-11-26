"""Disposable CI-only concurrent simulated bots through PG primary -> Kafka -> PG projection.

Measures observed time from *successful buyer order commit* until matching FillSettled
has been applied to an independent PostgreSQL projection. Not exchange admission
latency, not Kafka broker-only lag, and no production performance SLO.
"""
from __future__ import annotations

import argparse
import json
import os
import statistics
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import psycopg
from confluent_kafka import Consumer, Producer

from bridge.pg_projection import apply_event, install
from exchangeapp.pg_core import PostgresExchange
from exchangeapp.pg_outbox import PgOutbox, TOPIC
from exchangeapp.pg_reconcile import check

DSN = os.environ.get("TRADELOOP_PG_DSN")
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
MATCHER = str(Path(__file__).resolve().parents[1] / "build" / "matching_session")
SCHEMA = "tradeloop_bot_projection"


def percentile(samples, fraction):
    data = sorted(samples)
    return data[max(0, int((len(data) - 1) * fraction))]


def run(bots=4, trades_per_bot=8, timeout=120):
    if not DSN:
        raise RuntimeError("requires TRADELOOP_PG_DSN for disposable integration database")
    if os.environ.get("TRADELOOP_DISPOSABLE_INTEGRATION") != "1":
        raise RuntimeError("refusing destructive schema setup outside disposable CI")
    if not 1 <= bots <= 8 or not 1 <= trades_per_bot <= 20:
        raise ValueError("bots must be 1..8; trades per bot 1..20")
    # New schema is disposable, but isolation is explicit to avoid mixing snapshots.
    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute("DROP SCHEMA IF EXISTS tradeloop_bot_projection CASCADE")
        conn.execute("CREATE SCHEMA tradeloop_bot_projection")
        conn.execute("SET search_path TO tradeloop_bot_projection")
        install(conn)
    exchange = PostgresExchange(DSN, MATCHER)
    outbox = PgOutbox(DSN)
    pending_start = outbox.cursor()
    commit_times = {}
    observed_times = {}
    errors = []
    stop = threading.Event()
    publisher_finished = threading.Event()
    lock = threading.Lock()
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "enable.idempotence": True, "acks": "all"})
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": "tradeloop-bot-lag-" + str(time.time_ns()),
        "auto.offset.reset": "earliest", "enable.auto.commit": False,
    })
    consumer.subscribe([TOPIC])

    def publish():
        try:
            while not stop.is_set():
                n = outbox.run_once(producer, max_events=100)
                if not n:
                    time.sleep(.025)
        except BaseException as exc:
            errors.append("publisher: " + str(exc))
            stop.set()
        finally:
            publisher_finished.set()

    def project():
        try:
            with psycopg.connect(DSN, autocommit=True) as conn:
                conn.execute("SET search_path TO tradeloop_bot_projection")
                while not stop.is_set():
                    msg = consumer.poll(.25)
                    if msg is None:
                        continue
                    if msg.error():
                        raise RuntimeError(str(msg.error()))
                    event = json.loads(msg.value())
                    applied = apply_event(conn, event)
                    if applied and event["kind"] == "FillSettled":
                        with lock:
                            observed_times[event["event_id"]] = time.perf_counter_ns()
                    consumer.commit(message=msg, asynchronous=False)
        except BaseException as exc:
            errors.append("projection: " + str(exc))
            stop.set()
        finally:
            consumer.close()

    def bot(bot_id):
        account_buyer = "BotBuyer" + str(bot_id)
        account_seller = "BotSeller" + str(bot_id)
        exchange.seed(account_buyer, trades_per_bot * 200, 0)
        exchange.seed(account_seller, 0, trades_per_bot)
        for j in range(trades_per_bot):
            exchange.place(account_seller, "sell-" + str(j), "sell", 100, 1)
            filled = exchange.place(account_buyer, "buy-" + str(j), "buy", 101, 1)
            # Capture each successful order return immediately, before the
            # next request. Previously samples were recorded AFTER the entire
            # bot loop, biasing lag estimates downwards (often below zero).
            committed_return_ns = time.perf_counter_ns()
            if len(filled["fills"]) != 1:
                raise AssertionError("expected exactly one one-lot fill")
            fill = filled["fills"][0]
            with lock:
                commit_times["fill:" + str(fill["id"])] = committed_return_ns

    start = time.monotonic()
    project_thread = threading.Thread(target=project, daemon=True)
    publish_thread = threading.Thread(target=publish, daemon=True)
    project_thread.start()
    publish_thread.start()
    try:
        with ThreadPoolExecutor(max_workers=bots) as pool:
            list(pool.map(bot, range(bots)))
        expected = bots * trades_per_bot
        while time.monotonic() - start < timeout:
            if errors:
                raise RuntimeError("; ".join(errors))
            with lock:
                ready = len(set(commit_times) & set(observed_times))
            if ready == expected and not outbox.pending(1):
                break
            time.sleep(.05)
        else:
            raise TimeoutError("Kafka projection did not process all bot fills")
    finally:
        stop.set()
        publish_thread.join(timeout=8)
        project_thread.join(timeout=8)

    if errors or not publisher_finished.is_set():
        raise RuntimeError("background failure: " + "; ".join(errors))
    pairs = sorted(set(commit_times) & set(observed_times))
    if len(pairs) != bots * trades_per_bot:
        raise AssertionError("missing simulated fill deliveries")
    # A projection can complete before place() returns to the caller. Such a
    # sample measures no positive post-response delay; report it explicitly
    # instead of silently including artificially clamped zeros in percentiles.
    raw_lags_ms = [(observed_times[k] - commit_times[k]) / 1e6 for k in pairs]
    lags_ms = [x for x in raw_lags_ms if x >= 0]
    if not lags_ms:
        raise RuntimeError("no valid nonnegative timing observations")
    report = check(DSN, SCHEMA)
    if not report["ok"]:
        raise AssertionError("reconciliation failed: " + str(report))
    return {
        "schema_version": 1,
        "scope": "disposable PG primary to live Kafka to PG projection; commit-return-to-projection timing with concurrent synthetic bot threads",
        "bots": bots, "trades_per_bot": trades_per_bot,
        "fills_observed": len(pairs),
        "valid_nonnegative_lag_samples": len(lags_ms),
        "pre_response_projected_samples": len(raw_lags_ms) - len(lags_ms),
        "p50_ms": round(statistics.median(lags_ms), 3),
        "p95_ms": round(percentile(lags_ms, .95), 3),
        "p99_ms": round(percentile(lags_ms, .99), 3),
        "max_ms": round(max(lags_ms), 3),
        "clamped_negative_samples": 0,  # no timing samples are clamped
        "publisher_cursor_before": pending_start,
        "full_reconciliation_passed": True,
        "limitations": "small short-lived single-node simulator; excludes projection-before-response samples from percentile; no steady-state SLA, broker/network HA or public security review",
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bots", type=int, default=4)
    parser.add_argument("--trades-per-bot", type=int, default=8)
    parser.add_argument("--output", default="bot-lag-report.json")
    args = parser.parse_args()
    result = run(args.bots, args.trades_per_bot)
    Path(args.output).write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
