# TradeLoop — Trading & Settlement Simulator

**Current status:** Local integrated demonstration and independently tested components; **NOT a production trading exchange**.

This repository combines a C++17 price-time-priority matching engine, POSIX durable journal/replay experiments, a Kafka event export bridge, a local FastAPI risk prototype, and a **new integrated demo** using SQLite atomic settlement and a React/TypeScript trading terminal.

## Integrated demo

**See [the complete local setup and important limitations](docs/INTEGRATED_DEMO.md).**

```bash
docker compose -f compose.demo.yml up --build
# http://127.0.0.1:8000
```

Or use `cmake -S . -B build && cmake --build build`, `pip install -r exchangeapp/requirements.txt`, and `uvicorn exchangeapp.api:app --host 127.0.0.1 --port 8000`. For frontend development, `cd frontend && npm install && npm run dev`.

### Implemented and tested

- C++ matching: integer ticks, FIFO price-time priority, maker-price fills, limit/market orders and cancellations; seeded independent reference-model tests.
- Local fsync journal: command order, checksums, single-writer lock, restart replay and deterministic digest.
- Kafka bridge: stable JSON event IDs, replay exporter, mock producer and deduplicating inbox; **live Kafka not tested in CI**.
- Risk gateway: separate local FastAPI reservations with idempotency and concurrent limit checks.
- **Integrated simulation:** C++ matching session invoked from a SQLite transaction, atomic cash/inventory reservations, fill settlement, four balanced ledger postings per fill, durable event outbox, crash-before-commit rollback test, deterministic fresh-database replay audit.
- React/TS terminal: live account display, buy/sell order tickets, order book, fills, positions and mark-to-market P&L (fixed synthetic mark), cancel, replay/invariant dashboard.
- `/metrics`: basic Prometheus-compatible demo gauges (not production monitoring).

### What is not done

The integrated demo **does not** use Kafka/PG for settlement; the Kafka export component remains separate. It is not authenticated and should run only on localhost. No public deployment, real process kill tests, published throughput SLO, durable HA, or Grafana dashboard yet. The engine-only benchmark is not end-to-end performance. See [scope and release checklist](docs/INTEGRATED_DEMO.md).

### Run tests

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release && cmake --build build --parallel
ctest --test-dir build --output-on-failure
python -m pytest tests/test_platform.py -q
python -m unittest discover -s tests -p 'test_*.py' -v
```

**No actual money is ever involved.**
