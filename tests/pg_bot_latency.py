"""Disposable CI-only concurrent simulated bots through PG primary -> Kafka -> PG projection.

Measures observed time from *successful buyer order commit* until matching FillSettled
has been applied to an independent PostgreSQL projection. Not exchange admission
latency, not Kafka broker-only lag, and no production performance SLO.
"""
from __future__ import annotations

import argparse
import json
import math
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
from tests.settlement_tail_diagnostics import slowest_fill_timelines, stage_candidates

DSN = os.environ.get("TRADELOOP_PG_DSN")
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
MATCHER = str(Path(__file__).resolve().parents[1] / "build" / "bounded_matching_session")
SCHEMA = "tradeloop_bot_projection"


def percentile(samples, fraction):
    data = sorted(samples)
    return data[max(0, math.ceil(len(data) * fraction) - 1)]


def summarize_lags_ms(commit_times, observed_times, pairs):
    """Keep pre-response projection observations distinct from positive lag."""
    raw = [(observed_times[k] - commit_times[k]) / 1e6 for k in pairs]
    valid = [v for v in raw if v >= 0]
    if not valid:
        raise ValueError("no nonnegative timing samples")
    return {
        "valid_nonnegative_lag_samples": len(valid),
        "pre_response_projected_samples": len(raw) - len(valid),
        "p50_ms": round(statistics.median(valid), 3),
        "p95_ms": round(percentile(valid, .95), 3),
        "p99_ms": round(percentile(valid, .99), 3),
        "max_ms": round(max(valid), 3),
    }


def summarize_delivery_stages_ms(commit_times, broker_ack_times, observed_times, pairs):
    """Stage timing inside one process using monotonic clock samples.

    Some Kafka ACKs can precede the caller's order-return timestamp; report
    those explicitly instead of pretending negative time is possible.
    """
    if any(key not in broker_ack_times for key in pairs):
        raise ValueError("missing broker acknowledgements for projected fills")
    publication = []
    ack_to_projection = []
    pre_response_acks = 0
    observed_before_ack_callbacks = 0
    for key in pairs:
        returned = commit_times[key]
        acked = broker_ack_times[key]
        projected = observed_times[key]
        # Consumer may apply the event before the publisher application
        # dispatches its delivery callback; these timestamps are not broker
        # arrival timestamps. Count instead of fabricating a negative lag.
        if acked <= projected:
            ack_to_projection.append((projected - acked) / 1e6)
        else:
            observed_before_ack_callbacks += 1
        if acked >= returned:
            publication.append((acked - returned) / 1e6)
        else:
            pre_response_acks += 1
    return {
        "broker_ack_count": len(pairs),
        "projections_before_ack_callback": observed_before_ack_callbacks,
        "ack_to_projection_valid_samples": len(ack_to_projection),
        "broker_acks_before_order_response": pre_response_acks,
        "postresponse_publish_samples": len(publication),
        "order_response_to_broker_ack_p99_ms": (
            round(percentile(publication, .99), 3) if publication else None
        ),
        "broker_ack_to_pg_projection_p99_ms": (
            round(percentile(ack_to_projection, .99), 3)
            if ack_to_projection else None
        ),
        "observed_broker_ack_to_pg_projection_max_ms": (
            round(max(ack_to_projection), 3) if ack_to_projection else None
        ),
    }


class StageMetrics:
    """Thread-safe, bounded process-level timings for current cohort only."""

    NAMES = (
        "outbox_pending_query",
        "outbox_cursor_ack",
        "producer_batch_flush",
        "projection_apply_event",
        "consumer_offset_commit",
        "pg_primary_connection",
        "pg_primary_advisory_lock_wait",
        "pg_primary_locked_execution",
        "pg_primary_tx_total",
    )

    def __init__(self):
        self._lock = threading.Lock()
        self._samples = {name: [] for name in self.NAMES}

    def record(self, name, elapsed_ns):
        if name not in self._samples or elapsed_ns < 0:
            raise ValueError("invalid stage sample")
        with self._lock:
            self._samples[name].append(elapsed_ns / 1e6)

    def reset(self):
        # Called after historical replay has reconciled, before new bot trades.
        with self._lock:
            for samples in self._samples.values():
                samples.clear()

    def summary(self):
        with self._lock:
            snapshot = {name: list(values) for name, values in self._samples.items()}
        return {
            name: {
                "operations": len(samples),
                "p50_ms": round(statistics.median(samples), 3) if samples else None,
                "p99_ms": round(percentile(samples, .99), 3) if samples else None,
                "max_ms": round(max(samples), 3) if samples else None,
            }
            for name, samples in snapshot.items()
        }


class TimedOutbox(PgOutbox):
    """Instrument PostgreSQL queries and cursor transactions, not event contents."""

    def __init__(self, dsn, stages):
        super().__init__(dsn)
        self.stages = stages

    def pending(self, limit=100):
        started = time.perf_counter_ns()
        try:
            return super().pending(limit)
        finally:
            self.stages.record(
                "outbox_pending_query", time.perf_counter_ns() - started
            )

    def ack(self, event_id):
        started = time.perf_counter_ns()
        try:
            return super().ack(event_id)
        finally:
            self.stages.record(
                "outbox_cursor_ack", time.perf_counter_ns() - started
            )


class ObservedProducer:
    """Record delivery ACK time while preserving the real producer callback."""

    def __init__(self, producer, acknowledged_times, lock, stages=None):
        self.stages = stages
        self.producer = producer
        self.acknowledged_times = acknowledged_times
        self.lock = lock

    def produce(self, topic, key, value, on_delivery):
        event_id = json.loads(value)["event_id"]

        def record_delivery(error, message):
            if error is None:
                with self.lock:
                    self.acknowledged_times[event_id] = time.perf_counter_ns()
            on_delivery(error, message)

        return self.producer.produce(
            topic, key=key, value=value, on_delivery=record_delivery
        )

    def poll(self, timeout):
        return self.producer.poll(timeout)

    def flush(self, timeout):
        started = time.perf_counter_ns()
        try:
            return self.producer.flush(timeout)
        finally:
            if self.stages is not None:
                self.stages.record(
                    "producer_batch_flush", time.perf_counter_ns() - started
                )


def warm_producer_topic_metadata(producer, topic, timeout=10):
    """Force the disposable Kafka producer to resolve topic metadata pre-timing.

    Does not publish a synthetic event, reset offsets, change accounting, or
    prove the broker has durably persisted an event. Used only in opt-in A/B.
    """
    started = time.perf_counter()
    metadata = producer.list_topics(topic=topic, timeout=timeout)
    info = metadata.topics.get(topic)
    if info is None or info.error is not None or not info.partitions:
        raise RuntimeError("Kafka producer metadata did not confirm topic")
    return round(time.perf_counter() - started, 6)


def wait_for_reconciled_baseline(check_fn, pending_fn, get_errors,
                                 timeout=90, poll_seconds=.05):
    """Catch up old topic history BEFORE starting any timed bot trades.

    A fresh projection must replay all previously committed primary events.
    Without this barrier, later benchmark cohorts measure cold historical
    replay backlog instead of isolated settlement latency.
    """
    started = time.monotonic()
    attempts = 0
    while time.monotonic() - started < timeout:
        errors = get_errors()
        if errors:
            raise RuntimeError("baseline catch-up failed: " + "; ".join(errors))
        attempts += 1
        report = check_fn()
        if report["ok"] and not pending_fn():
            return {
                "baseline_replay_seconds": round(time.monotonic() - started, 3),
                "baseline_reconciliation_attempts": attempts,
                "baseline_reconciliation_passed": True,
                "baseline_primary_events": report["primary_events"],
                "baseline_projected_events": report["processed_events"],
            }
        time.sleep(poll_seconds)
    raise TimeoutError("projection did not reconcile preexisting events before bot start")


def run(bots=4, trades_per_bot=8, timeout=120, bot_prefix="Bot", use_pool=False, pace_ms=0, warm_metadata=False):
    if not DSN:
        raise RuntimeError("requires TRADELOOP_PG_DSN for disposable integration database")
    if os.environ.get("TRADELOOP_DISPOSABLE_INTEGRATION") != "1":
        raise RuntimeError("refusing destructive schema setup outside disposable CI")
    if type(warm_metadata) is not bool:
        raise ValueError("warm_metadata must be boolean")
    if not bot_prefix.isascii() or not bot_prefix.isalnum() or len(bot_prefix) > 16:
        raise ValueError("bot prefix must be short ASCII letters/digits")
    if not 1 <= bots <= 8 or not 1 <= trades_per_bot <= 20:
        raise ValueError("bots must be 1..8; trades per bot 1..20")
    if type(pace_ms) not in (int, float) or not math.isfinite(pace_ms) or not 0 <= pace_ms <= 1000:
        raise ValueError("pace_ms must be finite and between 0 and 1000")
    # New schema is disposable, but isolation is explicit to avoid mixing snapshots.
    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute("DROP SCHEMA IF EXISTS tradeloop_bot_projection CASCADE")
        conn.execute("CREATE SCHEMA tradeloop_bot_projection")
        conn.execute("SET search_path TO tradeloop_bot_projection")
        install(conn)
    stages_collector = StageMetrics()
    connection_pool = None
    if use_pool:
        from psycopg_pool import ConnectionPool
        from psycopg.rows import dict_row
        connection_pool = ConnectionPool(
            conninfo=DSN,
            min_size=1, max_size=max(4, bots + 1),
            kwargs={"autocommit": True, "row_factory": dict_row},
            timeout=15,
        )
        connection_pool.wait(timeout=30)
    exchange = PostgresExchange(
        DSN, MATCHER, timing_callback=stages_collector.record,
        connection_pool=connection_pool,
    )
    outbox = TimedOutbox(DSN, stages_collector)
    pending_start = outbox.cursor()
    commit_times = {}
    observed_times = {}
    broker_ack_times = {}
    errors = []
    stop = threading.Event()
    publisher_finished = threading.Event()
    lock = threading.Lock()
    producer = ObservedProducer(
        Producer({"bootstrap.servers": BOOTSTRAP, "enable.idempotence": True, "acks": "all"}),
        broker_ack_times, lock, stages_collector,
    )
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
                    apply_started = time.perf_counter_ns()
                    try:
                        applied = apply_event(conn, event)
                    finally:
                        stages_collector.record(
                            "projection_apply_event",
                            time.perf_counter_ns() - apply_started,
                        )
                    if applied and event["kind"] == "FillSettled":
                        with lock:
                            observed_times[event["event_id"]] = time.perf_counter_ns()
                    commit_started = time.perf_counter_ns()
                    try:
                        consumer.commit(message=msg, asynchronous=False)
                    finally:
                        stages_collector.record(
                            "consumer_offset_commit",
                            time.perf_counter_ns() - commit_started,
                        )
        except BaseException as exc:
            errors.append("projection: " + str(exc))
            stop.set()
        finally:
            consumer.close()

    def bot(bot_id):
        account_buyer = bot_prefix + "Buyer" + str(bot_id)
        account_seller = bot_prefix + "Seller" + str(bot_id)
        exchange.seed(account_buyer, trades_per_bot * 200, 0)
        exchange.seed(account_seller, 0, trades_per_bot)
        bot_start = time.monotonic()
        for j in range(trades_per_bot):
            if pace_ms:
                target = bot_start + j * pace_ms / 1000.0
                delay = target - time.monotonic()
                if delay > 0:
                    time.sleep(delay)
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
        # The producer/consumer may have to replay events from earlier CI
        # cohorts because the consumer starts at the beginning of the topic.
        # Exclude that cold-start backlog from the timed current cohort.
        baseline = wait_for_reconciled_baseline(
            lambda: check(DSN, SCHEMA),
            lambda: bool(outbox.pending(1)),
            lambda: list(errors),
            timeout=min(timeout, 90),
        )
        # Optional metadata-only warmup takes place AFTER historical replay but
        # BEFORE the active order timing window. It does not modify the outbox.
        metadata_warmup_seconds = None
        if warm_metadata:
            metadata_warmup_seconds = warm_producer_topic_metadata(
                producer.producer, TOPIC
            )
        # Only measure the active cohort; discard cold historical replay
        # timings from the same publisher and projection worker threads.
        stages_collector.reset()
        trade_clock_start = time.monotonic()
        start = trade_clock_start
        with ThreadPoolExecutor(max_workers=bots) as pool:
            list(pool.map(bot, range(bots)))
        order_submission_completed_seconds = round(time.monotonic() - start, 3)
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
        if connection_pool is not None:
            connection_pool.close()

    if errors or not publisher_finished.is_set():
        raise RuntimeError("background failure: " + "; ".join(errors))
    pairs = sorted(set(commit_times) & set(observed_times))
    if len(pairs) != bots * trades_per_bot:
        raise AssertionError("missing simulated fill deliveries")
    # Actual successful order-return timestamp is sampled per fill, not
    # after its bot loop; excluded pre-response projections are explicit.
    timing = summarize_lags_ms(commit_times, observed_times, pairs)
    stages = summarize_delivery_stages_ms(
        commit_times, broker_ack_times, observed_times, pairs
    )
    report = check(DSN, SCHEMA)
    if not report["ok"]:
        raise AssertionError("reconciliation failed: " + str(report))
    return {
        "schema_version": 1,
        "scope": "disposable PG primary to live Kafka to PG projection; commit-return-to-projection timing with concurrent synthetic bot threads",
        "bots": bots, "trades_per_bot": trades_per_bot,
        "bot_prefix": bot_prefix,
        "market_connection_pool_enabled": use_pool,
        "paced_workload_interval_ms_per_bot": pace_ms,
        "producer_metadata_warmed_before_timing": warm_metadata,
        "producer_metadata_warmup_seconds": metadata_warmup_seconds,
        "order_submission_completed_seconds": order_submission_completed_seconds,
        "fills_observed": len(pairs),
        **timing,
        **stages,
        "stage_operation_timings_ms": stages_collector.summary(),
        "slow_fill_timeline_diagnostics": slowest_fill_timelines(
            commit_times, broker_ack_times, observed_times, pairs, limit=5),
        "ranked_stage_diagnostics": stage_candidates(stages_collector.summary()),
        "clamped_negative_samples": 0,  # no timing samples are clamped
        "publisher_cursor_before": pending_start,
        **baseline,
        "full_reconciliation_passed": True,
        "limitations": "short one-node lab; cold historical event replay separated from timed cohort; ACK callback is not broker fsync; stage p99s must not be added; no production SLA",
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bots", type=int, default=4)
    parser.add_argument("--trades-per-bot", type=int, default=8)
    parser.add_argument("--output", default="bot-lag-report.json")
    parser.add_argument("--bot-prefix", default="Bot")
    parser.add_argument("--pool", action="store_true", help="reuse PG connections in opt-in fictional bot benchmark")
    parser.add_argument("--warm-metadata", action="store_true", help="resolve Kafka producer topic metadata before timed bot orders")
    parser.add_argument("--pace-ms", type=float, default=0.0, help="minimum target interval between trade starts per bot, 0-1000 ms")
    args = parser.parse_args()
    result = run(args.bots, args.trades_per_bot, bot_prefix=args.bot_prefix, use_pool=args.pool, pace_ms=args.pace_ms, warm_metadata=args.warm_metadata)
    Path(args.output).write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
