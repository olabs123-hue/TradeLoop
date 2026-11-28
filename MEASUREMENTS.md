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

Only actual **post-CI** numbers belong in the final CV. Matching-only throughput excludes JSON parsing, process launch, gateway, network, SQL and Kafka. The timed benchmark is a finite, single-host synthetic workload, **not a production SLO**.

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
