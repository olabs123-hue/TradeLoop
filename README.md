# TradeLoop — real-time trading and settlement simulator

> **Status: Week 1 / milestone 1.** This repository currently contains a standalone C++17 matching engine and tests, **not** a connected settlement platform or public live demo.

## Goal

Build an auditable simulation: React/TypeScript trading interface → FastAPI risk gateway → C++17 price-time-priority matcher → Kafka durable event log → PostgreSQL double-entry settlement and positions/P&L → live WebSocket updates. All orders and balances are fictional.

## Current milestone

- Price-time priority, maker-price fills, partial fills, limit (GTC) and market (IOC) orders, cancellations, duplicate-order ID rejection.
- Integer price ticks and quantities; deterministic book snapshots.
- Independent, slower reference implementation with seeded randomized comparisons (10,000 operations) and edge cases.
- Engine-only synthetic throughput and latency benchmark. **Not end-to-end.**
- GitHub Actions C++17 build and tests.

## Build and test

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel
ctest --test-dir build --output-on-failure
./build/engine_benchmark
```

## Design and limitations

See [DESIGN.md](docs/DESIGN.md). Kafka, settlement, account balances, durable replay, fault injection and production-grade latency guarantees have **not yet been implemented**. The matching engine uses in-memory standard-library containers and is not heap-allocation-free.

All benchmark figures must be accompanied by reproducible workload details, test results and CI evidence.
