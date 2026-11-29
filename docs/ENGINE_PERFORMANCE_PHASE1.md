# Phase 1 — C++ matching performance baseline

This is a **measurement baseline**, not proof of a zero-allocation or microsecond-SLO engine.

## How to run

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel 2
ctest --test-dir build --output-on-failure
./build/engine_profile --orders 100000 --seed 4321 --output engine-profile.json
```

The GitHub Actions workflow `.github/workflows/engine-profile.yml` repeats these checks and stores a JSON artifact. Review its **completed run** before quoting any new measured value.

## Exactly what is measured

- 100,000 deterministic synthetic limit orders at prices centered around 10,000 integer ticks, with sizes 1–10.
- Each timed operation invokes **C++ `MatchingEngine::submit` only** (including its result and trade-vector construction).
- p50/p95/p99 are nearest-rank percentiles of per-order elapsed microseconds.
- Throughput includes timing and measurement overhead around each submit. Report the hardware, build type, workload, and CI run alongside figures.
- The instrumented binary intercepts **global scalar/array `operator new` calls on the benchmark thread during submit**. It does not necessarily count all heap activity, allocator-internal malloc, OS allocations, memory reclaimed by delete, or unrelated threads.
- No timing or allocation target is a CI success criterion. A passing workflow means correctness tests and the profiler executed, **not** that a p99 latency target or no-allocation objective was reached.

## Current design and constraints

The engine uses `std::map` price levels, `std::list` FIFO queues, hash-based ID indexes and `SubmitResult::trades` as a vector. Submitting an order can create book nodes, ID entries and trades, so a zero-allocation critical path **is not currently established**. Optimising those structures safely requires additional work and a verified before/after comparison.

The independent reference oracle in `tests/engine_tests.cpp` checks 10,000 seeded random operations, plus explicit matching and cancellation cases.

## Next engine-optimisation work

1. Record the baseline and review allocation counts by workload scenario.
2. Compare preallocated storage, bounded result buffers and order-index structures against the reference oracle without changing settlement semantics.
3. Add separate cold/warm and matching-heavy workloads; avoid mixing results from different conditions.
4. Only after tests and repeated benchmarks pass, put measured p99, throughput and allocation claims on the project summary.

The engine-only benchmark does **not** include FastAPI, network hops, Kafka, PostgreSQL, ledger posts, session management or durability. This is fictional trading simulation code; no live/real-money deployment is approved.

## Opt-in index-capacity experiment

The engine now exposes `reserve_order_capacity(expected_orders)` to pre-size the ID lookup and seen-ID hash tables. Calling it **before** order admission may reduce hash-table growth allocations. It does not preallocate FIFO list nodes, price-level tree nodes or trade result buffers, so it does **not** establish a no-allocation matching path.

The CI profiler now runs two identical seeded 100,000-order workloads, once with the default engine and once with `--reserve-orders`. Both create separate engines and run matching under their own process. Compare the JSON artifacts for p99, throughput, new calls and orders that made allocations. Standalone sequential CI runs are noisy and do **not** establish a reproducible speedup without repeated, paired measurement.

The randomized reference-oracle test runs half its rounds with the capacity hint and half without, preserving the price-time matching results. The default engine behavior is unchanged and no reservation is imposed on API usage.

## Reusable result-buffer experiment

The new `MatchingEngine::submit_into(order, result)` overload clears the previous result while retaining its `std::vector<Trade>` capacity; the original `submit(order)` interface is preserved and now delegates to the same matching logic. This reduces repeated trade-vector allocation opportunities when a caller reuses its own pre-reserved result across operations. It does **not** preallocate book nodes or ID-index entries, and is not a zero-allocation solution.

The reference-model test now compares seeded random command outcomes on both API paths and checks that a rejected order resets all previous result values. The engine profiler adds `--reuse-result` and CI runs a third configuration: pre-reserved ID indexes plus a pre-reserved trade-result vector. All result buffers are local and require caller synchronization; the engine remains single-writer.

**Measurement caution:** The baseline and reuse modes have different result-storage lifetimes; vector clearing avoids allocations but may change the timing of deallocation. Compare measured allocations and latency carefully. All reported results are single-thread C++ engine measurements, not full trading-platform throughput.

## Bounded FIFO list-node recycling experiment

An opt-in `set_order_node_cache_limit(N)` retains at most N removed `std::list` order nodes for later reuse, using list `splice` between the active price-level queue and the private recycled-node list. Both fully filled maker orders and user-cancelled orders can enter the cache, and later resting orders reuse them. A cache limit of zero disables recycling and releases any cached nodes. The default is **off**.

The cache holds no live orders; each recycled node is reinitialised with the new order ID and remaining quantity and inserted at the *end* of the new price-level queue, preserving FIFO. Existing hash-index entries are removed before caching the old node; new ones are built when reusing it. Tests include cancellation/reuse on the same price level, maker-fill reuse, changing the cache limit, and seeded comparison against the independent reference implementation.

The profiler now includes a fourth same-workload run with `--reserve-orders --reuse-result --recycle-nodes` and a 1024-node cache. This does not eliminate allocations from ID nodes, new price levels, hash bookkeeping or trade-result growth beyond reserved capacity. Do **not** claim zero allocations, even if a narrower warmed workload happens to exhibit zero calls.

A bounded cache can retain memory longer, while `std::list::splice` operations assume identical list allocators and a single-writer engine; this code still needs wider stress/fault testing before production use.

## Standalone bounded-storage proof of concept

`engine/include/tradeloop/bounded_matching_engine.hpp` defines a **separate experimental** `BoundedMatchingEngine`. It preallocates a fixed vector of resting-order slots and a dense used-ID marker array at construction. It scans slots for the best maker by price and arrival sequence, retaining FIFO within each price. It does **not** replace `MatchingEngine` in the gateway, journal or SQLite/PostgreSQL settlement paths.

This implementation intentionally trades speed and generality for predictable storage: maker search is `O(max_resting × matched_makers)` and cancellations are `O(max_resting)`. Order IDs must fall within the configured maximum, the caller must pre-reserve at least `max_resting` result trades, and an at-capacity limit order with possible remainder is conservatively rejected **before any mutation**, even if matching might have freed a slot. A rejected order does not consume its ID. Unbounded production-like order streams are **not supported**.

The standard reference-oracle test executes **10,000 seeded operations** with the bounded implementation and compares every fill, bid/ask aggregation and resting count against the independent reference; the test also asserts a bounded capacity rejection and successful reuse of the rejected ID.

`benchmarks/bounded_profile.cpp` explicitly checks intercepted C++ global `new`/`new[]` calls **during `submit_into` only** for 10,000 alternating one-lot sell/buy pairs (20,000 accepted orders), using an eight-slot preallocated engine and eight pre-reserved trade results. It fails if any instrumented allocation occurs or output differs from the standard matcher; this is a **restricted micro-workload**. It does not cover other allocator APIs, hidden library allocations, multiple threads, large books, serialization, storage, settlement or networking. The reported overall throughput also includes oracle comparison, unlike the p99 latency.

Only if the CI run passes may we say *this one preallocated bounded hot path had zero intercepted new/new[] calls for that workload*. It does not validate the original project summary's unqualified zero-allocation critical-path statement, and this slow-scan prototype has not been evaluated for general low-latency throughput.

## Indexed cancellation and mixed-operation bounded test

The optional bounded prototype now preallocates `slot_by_id_`, a dense order-ID-to-slot table, with `slots_.size()` as its absent sentinel. Successful resting orders populate their index; fills and explicit cancellations clear it **before** any slot can be reused. As a result, `cancel(id)` and `contains(id)` use direct bounded lookups instead of linear scans. This does **not** improve the `O(max_resting)` best-price scan during matching; the dense table also has a memory cost proportional to the maximum numeric ID.

The reference oracle verifies index correctness against every live order ID during randomized matching/cancellation, and specific tests cover fills, cancellations, repeated cancels and reused slots. `bounded_mixed_profile` additionally drives 5,000 cycles of three sell submissions, one cancellation and a crossing buy, i.e. 20,000 submissions, 5,000 cancellations and 10,000 fills. It compares results against the standard engine **outside timing** and counts instrumented `operator new/new[]` calls inside bounded submit and cancel only, including a separate p99 latency sample for each operation type.

**Limits:** The mixed test has at most three simultaneous resting orders in a 16-slot book. It is a deterministic lab workload, not a general or adversarial workload, and no new end-to-end latency claim follows from its success. The prototype is not used by FastAPI or settlement.

## Preallocated price-grid and intrusive FIFO experiment

The separate `IndexedBoundedMatchingEngine` offers a stronger *experimental* bound than linear best-maker scans: a configured positive tick range (maximum 4,096 prices), a fixed resting-slot pool, dense ID-to-slot lookups, and a preallocated per-price FIFO head/tail index for each side. Each price level links its maker orders using `next` and `prev` indices stored in the preallocated slots. Matching selects the first occupied crossing price level and consumes its head, preserving price-time priority. Cancels and slot unlinking are constant-time; selecting the best price scans at most the configured tick-range rather than the full order capacity.

No allocation is needed by the bounded `submit_into` and `cancel` implementations for **accepted** operations provided the caller has reserved at least `max_resting` trades in the result buffer and all IDs/prices fit configured limits. This does not mean that creating the engine, obtaining price-depth snapshots, errors outside short-string storage, persistence, networking or third-party allocators are allocation-free. Memory is bounded by configured ID and price ranges, and out-of-range orders are rejected.

The new indexed implementation is **not connected** to the authoritative SQLite or PostgreSQL trading services and does not replace the original C++ engine. `tests/engine_tests.cpp` exercises 10,000 seeded operations with the independent O(n) oracle, plus explicit best-price/FIFO, cancellation, capacity and slot-reuse examples. `benchmarks/indexed_mixed_profile.cpp` runs the same 20,000-submit / 5,000-cancel / 10,000-fill pattern as the linear bounded profile, checking global new/new[] calls and p99 latency. CI and the raw logs are the only source of measured numbers.
