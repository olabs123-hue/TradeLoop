# TradeLoop — trading and settlement simulator

> **Status: Milestone 3A.** The repository contains a C++17 matching engine, fsync-backed local command journal, deterministic replay, and a **development Kafka event bridge**. The FastAPI gateway, pre-trade risk, PostgreSQL settlement ledger, positions/P&L, frontend and full-system fault injection remain unimplemented. All orders are fictional.

## Implemented

- Price-time-priority matching, maker-price executions, GTC limit / IOC market orders, cancellations, partial fills and duplicate ID checks.
- POSIX single-writer journal with ordered commands, CRC32 verification, fsync-before-apply and replay.
- Seeded reference-model tests (10,000 randomized operations), replay checks (10 runs of 2,000 commands) and engine-only synthetic benchmark.
- Deterministic C++ JSON event exporter from journal with stable command/fill IDs, including canceled commands and fills.
- Python Kafka publisher with producer acknowledgments and stable partition key (single instrument).
- SQLite inbox consumer with deduplication in a DB transaction **before** Kafka offset commit; rejects replayed IDs with changed payloads.
- Local Docker Compose for a single-node Kafka-compatible Redpanda broker and Python mocked-producer/inbox unit tests.

## Build / verify without Kafka

\`\`\`bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel
ctest --test-dir build --output-on-failure
python3 -m unittest discover -s tests -p 'test_*.py' -v
./build/journal_demo /tmp/tradeloop-demo.journal
python3 -m bridge.publish --journal /tmp/tradeloop-demo.journal --dry-run
\`\`\`

## Try Kafka locally

See [bridge/README.md](bridge/README.md) for the Docker broker, Kafka producer and SQLite inbox steps. Kafka is *not* started in standard CI: passing tests do not assert live broker delivery.

## Architecture roadmap

1. ✅ C++17 matching engine and independent reference tests.
2. ✅ Local durable command journal and deterministic replay.
3. 🟨 Kafka event bridge with deterministic replay and consumer idempotency. **Remaining:** live admission gateway, pre-trade reservations, durable cross-service publication/ordering and actual Kafka integration testing.
4. ⬜ PostgreSQL double-entry settlement with unique fill IDs and invariants.
5. ⬜ Positions, P&L, WebSocket feed and React trading terminal.
6. ⬜ Fault injection, reconciliation, monitoring and end-to-end benchmarks.

## Claims and limitations

See [docs/DESIGN.md](docs/DESIGN.md). This is a technical simulator, **not a real exchange**. The benchmark is engine-only. We have **not** established exactly-once financial settlement, no-heap-allocation matching, successful broker E2E delivery, or recovery after a multi-service outage. Replaying publication may duplicate Kafka records; only downstream idempotent effects can eliminate duplicates from a projection.
