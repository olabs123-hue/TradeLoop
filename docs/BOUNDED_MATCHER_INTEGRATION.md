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
