# Default bounded matching measurements

**Status:** This document is updated only from the measured GitHub Actions artifact; no number is guaranteed by changing the default executable.

## Engine selection and supported domain

- Default local SQLite and PostgreSQL-primary simulation: `build/bounded_matching_session`, backed by `IndexedBoundedMatchingEngine`.
- Legacy `build/matching_session` is available only by explicitly supplying the binary or setting `TRADELOOP_MATCHER`. It remains allocation-bearing and is **not** counted in zero-allocation claims.
- One supported symbol: `SIM`. A dedicated multi-symbol order book, dynamically changing price collars and ID-to-slot indirection are **not** implemented.
- The SIM order-price band defaults to integer ticks **1..4096**. Set `TRADELOOP_PRICE_LOW` and `TRADELOOP_PRICE_HIGH` before creating the session to choose another positive band no wider than 4096 ticks. The configured band is persisted; an incompatible change requires a new, isolated demo database and cannot reinterpret committed history.
- Maximum resting orders **512**, session order ID range **1..100000**, trade output capacity **512**. Used IDs are never recycled within the same session. The existing 3,000-command journal guard prevents silent long-running reuse/overflow. No automatic in-place session reset.
- The FastAPI gateway rejects out-of-band order prices with HTTP 422 `price outside band`; exhaustion and bounded capacity errors are HTTP 409 within an atomic transaction. Unknown symbols are rejected. The demo is local-only and fictional.

## Reproducible benchmark

`python -m benchmarks.default_bounded_5run --binary build/bounded_matching_session`

The CI job performs **five independent fresh-process runs** of the default bounded command executable. Each run uses 20,000 synthetic limit-order submits and 5,000 cancels; all 25,000 submit/cancel operations must yield **zero intercepted C++ global `new/new[]` calls** inside matcher calls.

The artifact **`artifacts/default-bounded-5run.json`** contains the per-run and median/min/max values for:

- `submit_p50_microseconds`
- `submit_p99_microseconds`
- `matching_only_submissions_per_second`
- `intercepted_cpp_new_calls`

Only actual **post-CI** numbers belong in the final CV. Matching-only throughput excludes JSON parsing, process launch, gateway, network, SQL and Kafka. The timed benchmark is a finite, single-host synthetic workload, **not a production SLO**.

The C++ reference-model acceptance also runs 10,000 independently seeded 40-command bounded-grid sequences (including market orders and cancels), plus explicit capacity, price-band, ID-boundary and trade-buffer rejection tests. The same committed-event ledger and replay integrations must pass before the pull request can be merged.

## Verified five-run CI measurement — 28 November 2026

Source: [C++ engine profiling workflow 46097433054](https://github.com/olabs123-hue/TradeLoop/actions/runs/46097433054) and its archived `default-bounded-5run.json` artifact (PR #48 initial commit).

| Metric | Median | Minimum | Maximum |
|---|---:|---:|---:|
| Matching submit p50 | **2.524 µs** | 2.524 µs | 2.525 µs |
| Matching submit p99 | **6.092 µs** | 2.604 µs | 6.543 µs |
| Matching-only submissions/s | **494,925** | 479,800 | 505,549 |
| Intercepted C++ new/new[] in matching operations | **0** | 0 | 0 |

Each of five independent fresh-process runs exercised 20,000 submitted orders and 5,000 cancels. Total: **100,000 submits and 25,000 cancels**. The widely varying per-run p99 illustrates normal CI host variability; no guarantee of a particular p99 on a different machine. These are only matching `submit_into` timings and do **not** include cancel latency in the throughput denominator, Python, database, Kafka, serialization, process replay or networking.

## Engineering decision: ID-to-slot and price-collar sketch

```text
One SIM symbol --> persisted collar [low_tick, high_tick] (<= 4096 ticks)
               --> FastAPI validates every incoming LIMIT price
                        | outside -> HTTP 422, no command/ledger mutation
                        v
                bounded C++ price index = price - low_tick
                bids/asks indexed to preallocated FIFO slot lists

Incoming external command order_id (1..100000)
       | verify positive, <= max ID, never previously seen
       v
    seen[id] = 1 (historical uniqueness)
    by_id[id] -> active resting slot index
       | on full fill/cancel
       v
    by_id[id] = empty; slot returns to free_slots[]
    seen[id] stays 1: same external ID can NEVER be reused this session
```

Slots recycle; external IDs do not. The explicit **guarded session boundary** is the current strategy, not an unimplemented arbitrary external-ID mapping. A new session uses a fresh, isolated database with no inherited orders. Existing sessions cannot change their band without refusing startup.
