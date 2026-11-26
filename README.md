# TradeLoop — simulated trading and settlement platform

> **Status: Milestone 3B.** Built: C++17 price-time matching, durable local replay journal, testable Kafka event bridge, and **local-only FastAPI pre-trade risk prototype**. Not yet integrated with a live matching submission route or PostgreSQL settlement. No real-money trading.

## What's implemented

- C++17 price-time order matching, limit/market orders, partial fills and cancel.
- POSIX single-writer fsync journal, deterministic replay, CRC32 checks and recovery tests.
- Kafka-format event export, Python publisher, deduplicating SQLite inbox and Redpanda local compose example.
- **New local risk gateway:** FastAPI limit-order validation and SQLite atomic cash/inventory reservation.
- Idempotency keys, duplicate-order-ID rejection, simulated account balance checks, cancellation release and persistence after process restart.
- Concurrent oversubscription test: up to 40 simultaneous sell attempts for 12 units, only 12 successful reservations.
- GitHub Actions C++ and Python tests.

## Run matching and journal tests

\`\`\`bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel
ctest --test-dir build --output-on-failure
python3 -m unittest discover -s tests -p 'test_*.py' -v
\`\`\`

## Run *local-only* FastAPI prototype

\`\`\`bash
python3 -m pip install -r gateway/requirements.txt
python3 -m pytest tests/test_gateway.py -q
TRADELOOP_GATEWAY_DB=/tmp/tradeloop-risk.sqlite3 uvicorn gateway.api:app --host 127.0.0.1 --port 8000
\`\`\`

Open http://127.0.0.1:8000/docs for the OpenAPI interface. Create fictional accounts with \`POST /demo/accounts\`, then reserve limit orders with \`POST /orders/reserve\`, or cancel with \`POST /orders/{order_id}/cancel?account=...\`.

**Security and correctness limitations:** This is a prototype without user authentication; only use the loopback interface, never a public Render endpoint. Reservations do not yet place orders into the matcher, produce Kafka events, consume fills, move money, or settle trades. The cancellation endpoint only cancels reservations in this gateway; it does not cancel anything in a matching engine. Market orders are intentionally rejected until bounded risk checks are defined. Do not claim end-to-end recovery or financial invariants yet.

## Roadmap

1. ✅ C++ matching engine and reference tests.
2. ✅ Durable local journal and deterministic replay.
3. 🟨 Kafka bridge and SQLite risk gateway: independently tested; **service-to-service handoff pending**.
4. ⬜ Transactional PostgreSQL settlement, unique fill IDs and zero-imbalance checks.
5. ⬜ Positions, mark-to-market P&L, WebSockets and React trading screen.
6. ⬜ Integrated fault injection, recovery, observability and load benchmarks.

See [docs/DESIGN.md](docs/DESIGN.md) and [bridge/README.md](bridge/README.md) for assumptions and implementation boundaries.
