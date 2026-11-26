# TradeLoop integrated demo — engineering scope

**Purpose**: A local educational trading simulator. No authentication, broker connectivity, real cash, withdrawals, or deployment safety guarantees.

## Verified local flow

1. Create fictional accounts (seed cash and inventory; seeding is explicitly outside conserved trade ledger).
2. Submit limit order with idempotency key and price/quantity. SQLite `BEGIN IMMEDIATE` serializes the order admission.
3. Reserve worst-case cash for buys / inventory for sells using integer ticks and quantities.
4. Replay previously committed order/cancel commands into a separate compiled **C++17 matching-session** process; submit the new command and parse maker-price fills.
5. Within **the same SQLite transaction**, write the newly admitted command, account and order changes, matched fills, balanced cash/asset ledger entries, and ordered event-outbox records.
6. Push changed state to the React/TypeScript frontend over a polling WebSocket. All clients see positions and mark-to-market P&L at a fictional mark based on the last simulated fill (initial default 100 ticks).
7. Rebuild a separate empty DB by replaying the command history and compare canonical SHA-256 hashes. An injected pre-commit error exercises rollback of order admission and settlement.

## Critical limits

- **End-to-end order throughput is low**, because the demo replays every command through a new C++ subprocess for each new order (O(N²) across a sequence). Prior matcher-only latency metrics must NOT be applied to this workflow.
- **SQLite**, not PostgreSQL, is the integrated ledger in this demonstrator. Postgres from earlier LedgerFlow remains a separate project.
- The existing Kafka publisher consumes journal-exported events, but the integrated demo's SQLite event outbox is **not yet published to Kafka** in this release. Do not call this a Kafka-powered settlement pipeline.
- The account selector has **no authentication** and the demo-creation endpoint is open. Bind to localhost only; never make the service public.
- `ledger` has exactly two equal/opposite cash and two equal/opposite asset rows per fill. These preserve total fictional cash and units across all accounts, excluding seed minting.
- `reference_mark` is the most recent synthetic trade price, or 100 ticks before the first fill. Displayed P&L is equity-at-mark minus initial seed equity valued at 100 ticks, not a production realized/unrealized accounting system.
- Tests include genuine SIGKILL of the order-processing process before DB commit, with rollback/retry; this is **not** power-loss testing, process recovery-time measurement, broker failover, or multi-node high availability.
- An optional event outbox Kafka publisher and PostgreSQL projection are available, alongside local Prometheus/Grafana dashboards; the integrated settlement source is still SQLite. No production security review, distributed failover guarantee, or stable low-latency SLO.

## Run with Docker (local only)

```bash
docker compose -f compose.demo.yml up --build
# Open http://127.0.0.1:8000
```

Or run the API and React dev server separately:

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel
pip install -r exchangeapp/requirements.txt
uvicorn exchangeapp.api:app --host 127.0.0.1 --port 8000
# second terminal
cd frontend && npm install && npm run dev
# open http://127.0.0.1:5173
```

## Verification

```bash
ctest --test-dir build --output-on-failure
python -m pytest tests/test_platform.py -q
python -m unittest discover -s tests -p 'test_*.py' -v
```

## Release checklist for an actual deploy

Authentication, secrets and tenant isolation; Postgres+Kafka integration; persistent Kafka cursors, transactional outbox publisher, consumer idempotency and replay hashes; transactional consistency between reservation and matching admission; real chaos testing; network throttling; financial reconciliation; per-symbol partitioning; multi-process locks; security hardening. **Do not deploy this version publicly.**

## Demo chaos control

The React dashboard includes **Test isolated SIGKILL recovery**, which creates a temporary **separate** SQLite database, kills a child order-processing process three times just before commit, verifies no partial fills or ledger postings survived, then retries and compares replay hashes. The active demo database is not modified by this button. This is **not** a live Kafka, PostgreSQL, or matching-engine outage drill.
