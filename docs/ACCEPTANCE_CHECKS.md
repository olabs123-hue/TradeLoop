# TradeLoop — original six-claim verification checklist

The proposed public project summary is a **target**, not a statement of completed production engineering. This report maps each requested claim to independently inspectable evidence. Financial activity is fictional.

| Original bullet | Current evidence | Acceptance gate / remaining limit |
|---|---|---|
| End-to-end React/TS, FastAPI, C++17, Kafka, PostgreSQL | Local React terminal and FastAPI gateway with order admission/risk checks; C++ price-time matcher; optional PostgreSQL-primary simulated settlement; Kafka outbox and idempotent PG projection | Integrated CI verified, but the default demo uses SQLite and the public application is not deployed |
| C++ p99, orders/s, no allocations, reference oracle | Engine profile reported 1.682 µs p99 and 4.912M synthetic orders/s on 100k orders in CI run 45859383584. Separate indexed bounded prototype: zero intercepted C++ new/new[] calls on a narrow 20k-submit test; seeded reference comparison | **Not satisfied exactly:** the authoritative/default engine still allocates. Prototype results may not be substituted for production path. A separate **1,000 independently seeded randomized command sequences** (40,000 operations) now pass against the independent reference, including order placement, cancellation, market orders and duplicate IDs; this is deterministic randomized verification, not a third-party property-based testing framework |
| Exactly-once settlement effects, Kafka lag under simulated bots | Authoritative PG-ledger transaction; idempotent Kafka-fed projection on redelivery; independent balance/fill/event reconciliation | Corrected per-fill time collection and controlled 4- and 8-bot CI workloads now added. Require passing JSON evidence; these short runs are not a sustained low-latency SLA or exactly-once Kafka transport |
| Kill engine, consumers, database and recover in X seconds with zero imbalance | Verified precommit client SIGKILL, consumer SIGKILL after PG apply but before offset ACK, broker restart, PG server SIGKILL midtransaction, three container restarts, exact ledger/replay checks | New evidence aggregator totals **8** enumerated simulated fault runs (3+1+1+3), excluding other independent workflows. Times are **fault-mode specific**, not one universal X seconds. No production-grade HA/RTO |
| Rebuild all ledger and positions with matching state hashes | `exchangeapp/event_replay.py` reconstructs canonical accounts, order states, positions, fills, ledger from committed event snapshot; real PG integration compares state hashes | A new 25-trial independent decode-and-shuffle reconstruction run is required to pass. It is not Kafka disaster recovery on a newly provisioned cluster |
| Continuous invariants and Prometheus/Grafana dashboards | Exact four-posting cash/asset ledger invariants, primary/projection reconciliation (including missing fills), loopback-only exporter, Kafka consumer committed-offset gauge, local Grafana dashboard and alert rule examples | Monitoring is **not continuously hosted**; end-to-end latency gauges, alert delivery and hosted monitoring are outstanding |

## Verified evidence and new benchmark reports

- Matching engine [run 45859383584](https://github.com/olabs123-hue/TradeLoop/actions/runs/45859383584)
- Kafka / PG full integration and fault testing [run 45860886900](https://github.com/olabs123-hue/TradeLoop/actions/runs/45860886900)
- Existing recovery and settled ledger evidence [CHAOS_MATRIX.md](CHAOS_MATRIX.md)
- Passing independent C++ reference test [45866001963](https://github.com/olabs123-hue/TradeLoop/actions/runs/45866001963) verifies 1,000 seeded sequences. New disposable integration job writes `benchmark-results/pg-bot-lag.json`, `pg-bot-lag-8bots.json`, `pg-event-replays.json`, `consumer-kill.json`, `pg-midtransaction-crash.json`, `postgres-container-restart.json` and `cv-acceptance.json`. All listed new checks passed in [GitHub Actions run 45865569257](https://github.com/olabs123-hue/TradeLoop/actions/runs/45865569257); summary is generated only when all required artifacts verify.
- The bot benchmark now timestamps **every accepted fill immediately after its matching order returns**, not after the entire bot workload. It excludes (and counts) projections already completed before the caller's return instead of silently clamping negative samples. Its p99 is a nearest-rank percentile of nonnegative observations.
- Run `python -m tests.pg_replay_matrix --trials 25` in disposable integration CI to reconstruct an identical saved committed-event snapshot in 25 independent decode/shuffle trials, requiring canonical state and hash equality each time.

## Deployment and project summary policy

The full simulator cannot be deployed to the open internet under current security controls; no Render service or URL is verified. The isolated static preview is an optional *separate* release, not a functional online exchange.

**Never claim** zero allocations for the authoritative matching path, production exactly-once Kafka delivery, full-system microsecond latency, sustained low-p99 settlement across all bot counts, automatic self-healing with a general RTO, multiple Kafka disaster-recovery reconstructions, or a live Grafana installation without reproducing the corresponding tests and deployment checks.

## Newly verified acceptance results — 26 November 2026

The completed disposable [GitHub Actions integration run 45865569257](https://github.com/olabs123-hue/TradeLoop/actions/runs/45865569257) uploaded `tradeloop-original-cv-evidence-45865569257`. All the new measurements passed the fail-closed evidence check:

| Experiment | Measured / verified outcome |
|---|---|
| PostgreSQL/Kafka projection, 4 concurrent bots × 8 trades | 32 reconciled fills; **3,986.088 ms p99** order-return-to-projection delay, 32 nonnegative samples |
| PostgreSQL/Kafka projection, 8 concurrent bots × 8 trades | 64 reconciled fills; **398.262 ms p99**, 64 nonnegative samples |
| Full committed event reconstruction | **25/25** independently decoded and shuffled event snapshots produced equal canonical state hashes and identical accounts, positions, fills, orders and ledger |
| Client SIGKILL before commit | **3/3** unchanged state and invariant checks |
| Kafka consumer SIGKILL after PostgreSQL projection but before Kafka offset commit | **1/1** redelivered fill skipped as duplicate, with balanced ledger |
| PostgreSQL server SIGKILL midtransaction | **1/1** uncommitted fill rolled back and retry settled once |
| Intentional PostgreSQL container stop/restart | **3/3** preserved committed state and ledger invariants |
| Total counted fault experiments | **8/8** (3+1+1+3), each with its own failure mode |

These are measurements of two **short, sequentially executed cohorts**, not sustained production loads, and they do not establish a scalable relationship between bot count and lag. The 8-bot p99 happened to be lower than the 4-bot p99; do not imply that concurrency improved latency. Recovery intervals depend on individual crash modes and must not be combined into a universal figure. All experimental balances are fictional.

**Current original-spec conclusion:** implementation and lab acceptance for the components, replay and the enumerated fault experiments are verified; the unqualified zero-allocation authoritative matching path, stable end-to-end p99 under sustained load, full automatic production disaster recovery, continuously deployed observability, and the Render website remain **not completed**.

**Additional verification:** [GitHub Actions C++ engine run 45866001963](https://github.com/olabs123-hue/TradeLoop/actions/runs/45866001963) passed 5/5 CTest checks including the new 1,000 independently seeded, 40,000-operation reference comparison. The standalone fixed-grid indexed prototype again recorded zero intercepted new/new[] calls on the separate restricted test; this is not a zero-allocation claim for the standard matcher.

## Loopback-only operational monitoring acceptance

`tests/pg_metrics_live.py` now executes after the live bot and replay experiments: it binds the reconciliation exporter to `127.0.0.1`, performs three real HTTP scrapes, requires zero missing fills, missing events, pending outbox entries and invalid ledger fills, checks an actual trading URL is not available, and verifies that a deliberately missing projection returns HTTP 503 with a Prometheus `up 0` metric. Results are written to `pg-monitoring-smoke.json` and must pass the fail-closed acceptance report.

This validates a **running local metrics endpoint**; Grafana dashboards and rule examples exist separately but still are not a hosted continuous operations service.

## Coherent bounded executable matching measurements (2026-11-26)

[Engine profiling CI run 45868662697](https://github.com/olabs123-hue/TradeLoop/actions/runs/45868662697) produced `bounded-session-profile.json` for **the same optional C++ command matching executable**:

| Metric | Verified one-run synthetic result |
|---|---:|
| Fixed-tick bounded matcher submit p99 | **2.214 µs** |
| Matching-only timed submit calls/second | **583,393.744 (~583K/sec)** |
| Accepted limit-order submissions | **20,000** |
| Explicit cancellation commands | **5,000** |
| Intercepted global C++ `new/new[]` inside submit/cancel | **0** |
| Rejected submissions | **0** |

All three performance figures now refer to one implementation and the **same** synthetic workload instead of mixing the default unrestricted engine's 100k-order throughput with the bounded prototype's allocation results. The `--profile-matching` mode times individual `IndexedBoundedMatchingEngine::submit_into` calls and divides the number of submissions by the sum of their measured durations. It excludes process input/output, cancel duration from throughput, FastAPI gateway, durable storage, Kafka and PostgreSQL. It is not process-wall throughput or end-to-end platform latency. The alternative is constrained to 512 simultaneous resting orders, tick prices 1..4096 and IDs 1..100000, and remains **opt-in**. A CI benchmark run is not a production service-level objective.

## Sustained-performance gap: repeated short-run evidence

A dedicated `.github/workflows/settlement-repeatability.yml` job now runs the **real PostgreSQL-primary → Redpanda → PostgreSQL-projection** pipeline for three independent 4-bot and three independent 8-bot cohorts, each bot placing eight fictional one-lot trades. Every cohort uses fresh named accounts and a new projection/consumer group. The experiment requires full account/fill/event/ledger reconciliation, reports each run's p99 **without omitting slow runs**, and publishes median/best/worst p99 and cross-run variability.

Run locally against an explicitly disposable PostgreSQL/Redpanda stack:

```bash
TRADELOOP_DISPOSABLE_INTEGRATION=1 \
TRADELOOP_PG_DSN='postgresql://tradeloop:tradeloop@localhost:5433/tradeloop' \
KAFKA_BOOTSTRAP=localhost:9092 \
python -m tests.pg_bot_repeatability --rounds 3 --trades-per-bot 8 \
  --output benchmark-results/pg-bot-repeatability.json
```

This experiment is a **repeatability diagnostic**, not a sustained production performance test. It still has a single serialized advisory-locked PostgreSQL market, no steady-state controlled order-arrival rate, no independent hosts or system load calibration, and no production response-time guarantee. It must not turn noisy CI p99 numbers into an unqualified project summary settlement-lag SLO. The report is only verified once its GitHub Actions workflow passes.

## Verified repeatability experiment — 26 November 2026

[Dedicated live PostgreSQL/Redpanda repeatability run 45869729991](https://github.com/olabs123-hue/TradeLoop/actions/runs/45869729991) completed six isolated short bot cohorts, with **all 288 fictional fills fully reconciled**:

| Concurrent bots | Round 1 p99 | Round 2 p99 | Round 3 p99 | Worst-round p99 |
|---|---:|---:|---:|---:|
| 4 bots, 32 fills each | 475.072 ms | 902.934 ms | 7,025.832 ms | **7,025.832 ms** |
| 8 bots, 64 fills each | 18,054.759 ms | 1,196.365 ms | 22,962.617 ms | **22,962.617 ms** |

The 4-bot and 8-bot cohorts have severe p99 variability across the same CI runner and a growing committed event history. These values are intentionally reported **without cherry-picking**. They do **not** support a general real-time settlement SLA, predictable scaling with more bots, or the unrestricted claim that every fill is projected within an acceptable bound. The exactly-once accounting *effect* under at-least-once Kafka redelivery remains verified, but end-to-end performance optimization and multi-run steady-state load testing are **still outstanding**.

This was tested with a globally serialized PostgreSQL market and Kafka offset commits after individual event persistence. Such architecture is a plausible source of latency under backlog; a causal profiling experiment is still needed before asserting which component dominates. Do not put a single p99 figure on your project summary without stating its cohort and lab scope.

## Fault verification timing aggregation (experimental)

The claims acceptance aggregator now requires **exactly 8 finite, nonnegative timing observations**, one from each passing disposable fault-injection test. It keeps the trials separate by failure mode (three precommit client kills, one Kafka consumer crash/replay, one midtransaction PostgreSQL crash and three controlled PostgreSQL restarts), and reports both per-mode values and a clearly labelled maximum verification interval in seconds.

**Do not call that maximum a recovery-time SLA.** The clocks do not start at identical fault boundaries: some measure post-kill accounting checks, some include deliberate container stop/start, and others include Kafka consumer rebalancing and replay. The report carries `production_rto_proven: false` and is designed to reject missing, NaN, negative or infinite durations. A rigorous `recovery in X seconds` project summary bullet would require an explicitly uniform availability-and-recovery experiment under stated fault modes, repeated production-like workloads and a defined RTO test criterion.

## Additional compiled matcher process SIGKILL (test beyond original eight)

The PostgreSQL integration workflow also exercises `tests/pg_matcher_child_sigkill.py`, which starts the **real compiled C++ matching executable** as a child process, deliberately SIGKILLs it with its command stream still open, and verifies that the live PostgreSQL trading request fails without committing a partial order, fill, event or ledger mutation. The test then deliberately switches back to the healthy C++ matcher and retries the **same fictional request key**, requiring exactly one fill, balanced accounting, and deterministic replay. A persisted evidence marker confirms the real matching child's exit signal was -9 rather than merely simulating an exception.

This adds **one additional discrete matching-process fault** to the previously enumerated eight-mode matrix, allowing **nine distinct synthetic fault trials** to be reported only after the new integration gate passes. The matching child is terminated *before the command stream finishes*, not during a confirmed price-match computation. `restart_and_verified_retry_seconds` starts at the deliberate retry and does **not** measure automatic service restoration, recovery from process supervision, or a universal production RTO. The explicit manual retry cannot be described as automatic engine failover.

**Isolation correction:** this extra fault is run in its own destructively reset **disposable PostgreSQL schema** via the session search path. Its resting orders cannot interact with the shared PostgreSQL market or with the following Kafka broker-outage recovery matrix. The rest of the integration suite still checks the original shared market without changes.
