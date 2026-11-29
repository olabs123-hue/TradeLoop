# Default bounded matching measurements

**Status:** This document is updated only from the measured GitHub Actions artifact; no number is guaranteed by changing the default executable.

## Engine selection and supported domain

- Default local SQLite and PostgreSQL-primary simulation: `build/bounded_matching_session`, backed by `IndexedBoundedMatchingEngine`.
- Legacy `build/matching_session` is available only by explicitly supplying the binary or setting `TRADELOOP_MATCHER`. It remains allocation-bearing and is **not** counted in zero-allocation claims.
- The default single-book API remains `SIM`. An **opt-in local multi-symbol service** uses an independent SQLite database, C++ book, command history, account balances, and ledger **per configured symbol**; no shared-wallet/multi-asset settlement or PostgreSQL multi-symbol mode is claimed. See [docs/MULTI_SYMBOL_LOCAL.md](docs/MULTI_SYMBOL_LOCAL.md).
- The default bounded executable uses a **preallocated open-addressed hash index** mapping arbitrary positive 64-bit external IDs to recycled resting slots while remembering all previously accepted IDs for the session. The old numeric 100000-ID ceiling no longer applies to this executable.
- The SIM order-price band defaults to integer ticks **1..4096**. Set `TRADELOOP_PRICE_LOW` and `TRADELOOP_PRICE_HIGH` before creating the session to choose another positive band no wider than 4096 ticks. The configured band is persisted; an incompatible change requires a new, isolated demo database and cannot reinterpret committed history.
- Maximum resting orders **512**, maximum distinct accepted IDs **100000 per C++ session**, and trade output capacity **512**. External order IDs can be any positive 64-bit integer in the C++ CLI (SQLite/PostgreSQL persistence uses signed 64-bit identifiers). Used IDs are never reused within a session, even after their slots recycle. The current **3,000-command history guard** intentionally limits a persistent API session; there is no automatic in-place session rollover.
- The FastAPI gateway rejects out-of-band order prices with HTTP 422 `price outside band`; exhaustion and bounded capacity errors are HTTP 409 within an atomic transaction. Unknown symbols are rejected. The demo is local-only and fictional.

## Reproducible benchmark

`python -m benchmarks.default_bounded_5run --binary build/bounded_matching_session`

The CI job performs **five independent fresh-process runs** of the default bounded command executable. Each run uses 20,000 synthetic limit-order submits and 5,000 cancels; all 25,000 submit/cancel operations must yield **zero intercepted C++ global `new/new[]` calls** inside matcher calls.

The artifact **`artifacts/default-bounded-5run.json`** contains the per-run and median/min/max values for:

- `submit_p50_microseconds`
- `submit_p99_microseconds`
- `matching_only_submissions_per_second`
- `intercepted_cpp_new_calls`

Only actual **post-CI** numbers belong in the final project summary. Matching-only throughput excludes JSON parsing, process launch, gateway, network, SQL and Kafka. The timed benchmark is a finite, single-host synthetic workload, **not a production SLO**.

The C++ reference-model acceptance runs 10,000 seeded 40-command bounded-grid sequences (including market orders, cancels, band rejection and capacity rejection), plus 200 additional seeded sparse 64-bit external-ID sequences and explicit trade-buffer/unique-ID-capacity tests. The same committed-event ledger and replay integrations must pass before the pull request can be merged.

## Verified sparse external-ID default — five-run CI measurement (28 November 2026)

Source: [C++ engine profiling workflow 46098129076](https://github.com/olabs123-hue/TradeLoop/actions/runs/46098129076). This workflow ran **after enabling the new sparse 64-bit external-ID map** in the bounded default executable, and uploaded `default-bounded-5run.json`.

| Metric | Median | Minimum | Maximum |
|---|---:|---:|---:|
| Matching submit p50 | **2.901 µs** | 2.886 µs | 2.937 µs |
| Matching submit p99 | **3.306 µs** | 3.184 µs | 3.869 µs |
| Matching-only submissions/s | **433,575** | 423,144 | 437,822 |
| Intercepted C++ new/new[] during matching operations | **0** | 0 | 0 |

Each of five fresh-process runs exercised 20,000 submissions and 5,000 cancellations. Total: **100,000 submits and 25,000 cancels**. The table is based on a passing sparse-ID profiling workflow, but a later commit must still pass all integration/chaos/replay gates before this PR is merge-ready. Matching-only throughput excludes cancellation operations, process launching, JSON, FastAPI, SQL, broker and network overhead. It is not a production throughput/SLO guarantee.

## Engineering decision: ID-to-slot and price-collar sketch

```text
One isolated symbol session --> persisted collar [low_tick, high_tick] (<= 4096 ticks)
               --> FastAPI validates every incoming LIMIT price
                        | outside -> HTTP 422, no command/ledger mutation
                        v
                bounded C++ price index = price - low_tick
                bids/asks indexed to preallocated FIFO slot lists

Incoming 64-bit external command order_id > 0
       | hash64(id) -> preallocated linear-probe table
       | find duplicate (key stays forever until new session)
       | reject if unique-key budget exhausted
       v
    sparse_keys[bucket] = external id
    sparse_slots[bucket] -> resting slot index OR empty
       | on full fill/cancel
       v
    sparse_slots[bucket] = empty; slot returns to free_slots[]
    sparse_keys[bucket] stays set: same external ID cannot be reused
```

Slots recycle; external IDs do not. The **preallocated sparse external-ID-to-slot mapping is implemented**, while the explicit guarded session boundary remains the strategy for the finite unique-ID and command-history budgets. A new session uses a fresh, isolated database with no inherited orders. Existing sessions cannot change their band without refusing startup.

## At-least-once Kafka settlement A/B measurement (27 November 2026)

[Successful disposable PostgreSQL/Redpanda CI run 46082701568](https://github.com/olabs123-hue/TradeLoop/actions/runs/46082701568) compared two **sequential** four-bot, 20-fill-per-bot cohorts using a Kafka producer with and without prior topic-metadata resolution. All **160/160 synthetic fills** were reconciled across the experiment.

| Cohort (four simulated bots) | Order-response-to-PG-projection p99 |
|---|---:|
| Cold producer (80 fills) | 264.478 ms |
| Metadata-warmed producer (80 fills) | **31.552 ms** |

The warmed cohort showed a **232.926 ms lower observed p99**, but this is one *ordered* cold-then-warm experiment, not a randomized causal test, continuous load test, or production p99 guarantee. The metric measures **order response to observation in the independent PostgreSQL projection**; it is not Kafka transport exactly-once or broker-fsync latency. Quote **31.552 ms p99 under four metadata-warmed simulated bots** only with those restrictions.

## Extended 60-fault laboratory chaos acceptance (28 November 2026)

[Successful exact-head GitHub Actions run 46100652789](https://github.com/olabs123-hue/TradeLoop/actions/runs/46100652789) verified **60/60 independent disposable fault injections** using the bounded default: 20 real C++ matcher subprocess SIGKILL events, 20 Kafka consumer SIGKILL events after PostgreSQL commit and before offset commit, and 20 disposable PostgreSQL container SIGKILL events. Every recorded trial passed the applicable accounting/replay/reconciliation checks, with no duplicated settlement effects or ledger imbalance.

| Failure mode | Verified trials | Observed fault-inception-to-verification interval |
|---|---:|---:|
| Matcher subprocess automatic retry | 20/20 | 0.105–0.113 s |
| Kafka consumer restart and reconciliation | 20/20 | 6.306–6.390 s |
| Local PostgreSQL restart controller | 20/20 | 0.777–0.987 s |

These are **three fault-specific local verification intervals**, not one universal recovery deadline. The consumer is restarted by the test harness; the PostgreSQL container by a disposable local controller; the matcher by one opt-in transaction-local retry. None proves production cluster failover, hosted supervision, or a service-level RTO. The CI-generated artifact `benchmark-results/chaos-20x3-acceptance.json` preserves each trial, and the final 10-workflow PR head acceptance is [commit 6dc92add](https://github.com/olabs123-hue/TradeLoop/commit/6dc92add94d6ad98223f4e6edf81d7b9213f67a4).

## Dashboard verification and data-source scope

The local demo Grafana dashboard `tradeloop-demo` now includes panels for request-latency p99, order throughput, **optional Kafka projection committed-offset lag**, and **optional PostgreSQL exporter scrape errors**. The existing `tradeloop-pg-reconcile` dashboard is also provisioned by `compose.observability.yml`. CI asserts both dashboard UIDs and exact PromQL expressions.

**Do not claim all four telemetry streams are live in the default demo stack:** `monitoring/prometheus.yml` scrapes only `demo:8000`. The Kafka-lag and PG error panels will have **no data** until a separate loopback PostgreSQL reconciliation exporter is running with Kafka offset settings and Prometheus is configured to scrape it. A provisioned panel is not proof of continuous measurement, and no hosted/24-hour monitoring or remote notification delivery is claimed.
