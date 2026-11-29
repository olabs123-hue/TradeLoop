# Optional bounded matching engine in the actual exchange command path

The default `build/matching_session` still runs the unrestricted C++17 `MatchingEngine`. An **explicit alternative binary** now exists at `build/bounded_matching_session`. It runs `IndexedBoundedMatchingEngine` through the **same** command-line protocol accepted by the fictional FastAPI/SQLite/PostgreSQL exchange core.

This integrates the previously standalone prototype as an *opt-in* engine for the existing exchange command path. It does **not** turn the default matcher into the bounded engine or make the overall platform allocation-free.

## Build and local use

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel 2
python -m pytest tests/test_optin_bounded_session.py -q
```

The engine has fixed demo limits: **512 resting orders, IDs from 1 to 100,000, and limit prices from 1 to 4,096 integer ticks**. Rejections beyond these limits are intentional and may differ from the unrestricted matcher; the order-ID remains usable after a range rejection. A caller-owned trade buffer is pre-reserved to 512 entries. All internal slot, price-level and ID-lookup storage is committed before command ingestion.

To use the opt-in engine with the existing local simulation, point the experiment's matcher path at `build/bounded_matching_session`, rather than changing the default `build/matching_session`. The alternate binary supports normal command replay and `--skip-output`/interactive streaming.

## Acceptance

The regression checks the same command transcript, FIFO match prices, cancellations and output JSON against the default matcher; it also uses separate `Exchange` instances executing the **same synthetic account funding, order entry, cancellation and settlement operations**, and requires exact canonical state-hash equality and replay audits. Tests verify domain rejection and ID reuse after rejection.

The C++ `submit_into` matching operation was tested for zero intercepted global `new/new[]` calls in an isolated bounded micro-workload. **The integration path here still allocates** during input parsing, formatting, stdout, Python/SQL, transactions and event serialization, and this CI integration test does not instrument the entire backend allocation trace. Therefore do not advertise `no memory allocation on the critical path` for the full platform without defining and profiling that path in representative conditions.

The optional binary is **not** an approval to deploy the trading API publicly, support real money, or claim production performance.

## Instrumented matching calls in the actual opt-in executable

`build/bounded_matching_session --allocation-audit` accepts the same order/cancel input grammar but suppresses per-command output and reports the total processed commands, accepted/rejected submissions, cancellations and intercepted global `new/new[]` calls to stderr. The counter is enabled **only for calls into** `IndexedBoundedMatchingEngine::submit_into` and `cancel`; allocations for reading commands, parsing, startup, serialization, printing and any Python/SQL/Kafka activities remain deliberately outside the instrumentation.

`tests/test_optin_bounded_session.py` now streams 20,000 accepted fictional limit orders and 5,000 cancellations through this **real opt-in command executable** in 5,000 deterministic FIFO cycles, requiring `intercepted_new_calls=0`. This is stronger than a microbenchmark-only allocation check, but **still not proof** that the whole trading platform or default unrestricted engine allocates no memory.

Run the full integrated CI workflow to verify this. Do not use the zero-intercept figure in the original project summary without stating the restricted bounded matching path and explicit test workload.

## Coherent profile of the same opt-in session

The alternative executable now also supports `--profile-matching`. It reads the same N/C command format but suppresses per-command JSON output and reports to stderr: accepted/rejected submission count, cancellations, global `new/new[]` calls intercepted **inside** bounded matching/cancel calls, nearest-rank **submit p99 µs**, and matching-only submit calls per second.

The matching duration times each `submit_into` call (including timer-call overhead), **excluding** stdin tokenization, request serialization, cancellations, stdout, API, Kafka and PostgreSQL. Throughput is `accepted + rejected submissions` divided by the sum of individually timed submission durations, not total process wall-clock time or end-to-end order processing throughput. The same 20,000-submit / 5,000-cancellation synthetic workload is verified in CI; results depend on the runner and are not a production latency guarantee.

This supplies a coherent **single bounded matching-path** p99, throughput and intercepted-allocation measurement, instead of combining the unrestricted engine's throughput with the bounded prototype's memory measurements. Do **not** transplant the bounded numbers to the default matcher or full trading platform.

## Machine-readable same-path CI evidence

The C++ profiling workflow runs `python -m benchmarks.bounded_session_profile --binary build/bounded_matching_session` and uploads `artifacts/bounded-session-profile.json`. This ensures **the p99, calls/sec, and intercepted new/new[] count refer to one opt-in bounded command matching executable and one 20,000-order/5,000-cancel synthetic experiment**. The JSON explicitly records the benchmark's instrumentation and what is excluded. Repeated CI runs are still required before quoting a representative p99 rather than a single-sample measurement.
