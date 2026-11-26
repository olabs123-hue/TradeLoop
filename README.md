# TradeLoop — real-time trading and settlement simulator

> **Status: Milestone 2 (durable journal + replay).** The repo contains a C++17 matching engine and local single-writer persistent journal. Kafka, ledger, frontend, gateway and a live demo are **not yet built**.

## End goal
A fictional trading simulator: React/TypeScript trading terminal → FastAPI pre-trade risk → C++17 price-time matching → Kafka → PostgreSQL double-entry settlement → positions/P&L and live WebSockets. No actual money or exchange connectivity.

## Implemented
- C++17 matching engine: price-time priority; limit (GTC), market (IOC), partial fills, cancel, duplicate-ID protection.
- Integer price ticks and quantities; reference-model randomized comparison (10,000 operations).
- Single-writer POSIX command journal: versioned sequence, CRC32 checksum, fsync-before-apply, flock process locking.
- On restart, replay every verified complete command. Safely discard only an incomplete trailing record; reject fully written corrupt records.
- Deterministic regression digest, 10 reproducible replay checks of 2,000 commands, plus crash-window and torn-tail tests.
- Engine-only benchmark; GitHub Actions CI.

## Build and test (Linux/macOS)
```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel
ctest --test-dir build --output-on-failure
./build/engine_benchmark
./build/journal_demo /tmp/tradeloop-demo.journal
./build/journal_demo /tmp/tradeloop-demo.journal
```
The two journal-demo invocations must print the **same command count and digest**.

## Reliability boundary
This is **local replay**, not replicated durable Kafka delivery, transactional settlement or crash-proof deployment. The journal does not yet include snapshots/compaction, durable parent-directory creation, simulated account balances or settlement. The matcher can allocate memory; do not claim heap-free critical path. See [design notes](docs/DESIGN.md).

## Roadmap
1. ✅ C++17 matching engine + seeded reference tests + benchmark.
2. ✅ Local durable command journal + deterministic replay + corruption/failure-window tests.
3. ⬜ Durable Kafka event pipeline and pre-trade reservations.
4. ⬜ PostgreSQL idempotent double-entry settlement and invariants.
5. ⬜ Positions/P&L, WebSockets and React terminal.
6. ⬜ Fault injection, stronger replay reconciliation, observability and end-to-end benchmarks.
