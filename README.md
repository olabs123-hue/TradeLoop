> **Verified local portfolio status — 26 November 2026:** Real CI validated **720/720 paced fictional fills**, an additional **256/256 ABBA/BAAB pooled/unpooled fills**, **9 separate synthetic fault drills** including actual compiled C++ matcher-child SIGKILL, and **25/25 deterministic event-state replays**. Prometheus/Grafana and alert rules are tested **locally**, with recurring GitHub Actions checks. **No public trading backend, production p99 SLO, uniform automatic RTO or 24/7 hosted monitoring is claimed.** [Read the full claim-by-claim evidence and CV-safe description](docs/VERIFIED_PORTFOLIO_RELEASE.md). The separate Render read-only static preview has **not successfully deployed**.

> **New opt-in local settlement mode:** [transaction-fenced persistent C++ matcher](docs/FENCED_MATCHER.md) processes fictional orders within SQLite's serialized writer transaction. In a paired 40-trade CI experiment, median local settlement took **149.115 ms** versus **254.048 ms** with fresh-process replay (**1.704×**). This is not PostgreSQL/Kafka or network throughput; default services remain unchanged. Public deployment is **not approved**.

> **Experimental warm matching worker:** [persistent C++ mirror](docs/PERSISTENT_MATCHER.md) safely tracks only committed SQLite commands. [Paired CI benchmark](https://github.com/olabs123-hue/TradeLoop/actions/runs/45848906758) measured **4.614x faster matching/IPC processing** than restarting the engine for each of 120 commands. This is **not a full-platform throughput gain**; the worker is not authoritative.

> **Matcher response optimisation:** [paired A/B benchmark](https://github.com/olabs123-hue/TradeLoop/actions/runs/45847822409) measured **99.71% less JSON output** and **2.220 → 1.593 ms median subprocess duration** for 500 replay commands, with identical final matching results. This does **not** establish higher full-platform trade throughput.

> **New verification:** [repeatable local trading benchmark](https://github.com/olabs123-hue/TradeLoop/actions/runs/45846642982) with downloadable JSON results, [deployment port exposure gate](https://github.com/olabs123-hue/TradeLoop/actions/runs/45846944461), and WebSocket logout revocation. Benchmark is **sequential SQLite demo**, not full Kafka/PostgreSQL latency. Public deployment remains **not approved**.

> **Lab-only guarded PostgreSQL failover:** [automated promotion after verified Docker fencing](.github/workflows/postgres-failover.yml) passed in CI. This does **not** establish production HA, quorum fencing, RTO/RPO or a safe public deployment. See [release readiness](docs/RELEASE_READINESS.md).

> **PostgreSQL recovery lab:** The optional [primary/standby promotion and logical restore workflow](.github/workflows/postgres-failover.yml) passed. This is a **manually controlled failover simulation** with a separate backup/restore check, **not** automatic HA or approval for public deployment. See [release readiness](docs/RELEASE_READINESS.md).

> **New test:** [three-broker Kafka failover](.github/workflows/quorum.yml) independently verifies leader election and 30/30 acknowledged events after killing one broker. PostgreSQL service/database HA and secure public deployment remain outstanding.


> **Engineering status:** See [release-readiness audit](docs/RELEASE_READINESS.md) for tested components, PostgreSQL-primary setup, architecture and remaining public-deployment blockers.

# TradeLoop — Trading & Settlement Simulator

[![Integrated tests](https://github.com/olabs123-hue/TradeLoop/actions/workflows/ci.yml/badge.svg)](https://github.com/olabs123-hue/TradeLoop/actions/workflows/ci.yml) [![Kafka & PostgreSQL integration](https://github.com/olabs123-hue/TradeLoop/actions/workflows/integration.yml/badge.svg)](https://github.com/olabs123-hue/TradeLoop/actions/workflows/integration.yml) [![Docker smoke test](https://github.com/olabs123-hue/TradeLoop/actions/workflows/docker-smoke.yml/badge.svg)](https://github.com/olabs123-hue/TradeLoop/actions/workflows/docker-smoke.yml)

**Current status:** Local integrated demonstration and independently tested components; **NOT a production trading exchange**.

This repository combines a C++17 price-time-priority matching engine, POSIX durable journal/replay experiments, a Kafka event export bridge, a local FastAPI risk prototype, and an **integrated simulation** using SQLite atomic settlement and a React/TypeScript trading terminal with isolated SIGKILL chaos demonstration. An optional Kafka-to-PostgreSQL mirror projects committed fills into a deduplicated PostgreSQL ledger.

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
- Kafka bridge: stable JSON event IDs, replay exporter, mock producer and deduplicating inbox; live Kafka is independently tested in the PostgreSQL-primary integration mode.
- Risk gateway: separate local FastAPI reservations with idempotency and concurrent limit checks.
- **Integrated simulation:** C++ matching session invoked from a SQLite transaction, atomic cash/inventory reservations, fill settlement, four balanced ledger postings per fill, durable event outbox, crash-before-commit rollback test, deterministic fresh-database replay audit.
- React/TS terminal: live account display, buy/sell order tickets, order book, fills, positions and mark-to-market P&L (fixed synthetic mark), cancel, replay/invariant dashboard.
- `/metrics`: basic Prometheus-compatible demo gauges (not production monitoring).

### Optional Kafka + PostgreSQL projection


after building the local demo, launch `docker compose -f compose.full.yml up --build -d` for a single-node Redpanda broker, a PostgreSQL projection, a SQLite outbox publisher and the React demo. The PostgreSQL consumer applies fills idempotently, acknowledging Kafka offsets only after database commit. See [Kafka/Postgres architecture](docs/KAFKA_POSTGRES.md). The **SQLite exchange remains authoritative**, while the Postgres mirror is eventually consistent.

### What is not done

The integrated demo uses SQLite for authoritative settlement; Kafka/Postgres is an optional asynchronous replica, not the source of truth. It is not authenticated and should run only on localhost. No public trading deployment, production throughput SLO or durable HA. Real process kills, local Grafana and rule checks have been tested in additional opt-in CI modes; see the latest verified portfolio status above. The engine-only benchmark is not end-to-end performance. See [scope and release checklist](docs/INTEGRATED_DEMO.md).

### Run tests

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release && cmake --build build --parallel
ctest --test-dir build --output-on-failure
python -m pytest tests/test_platform.py -q
python -m unittest discover -s tests -p 'test_*.py' -v
```

**No actual money is ever involved.**

## Observability and chaos checks

Prometheus exposes demo gauges and request duration histograms from `/metrics`. Start a **local-only** Grafana/Prometheus dashboard with:

```bash
docker compose -f compose.demo.yml -f compose.observability.yml up --build
# http://127.0.0.1:3000 (admin / tradeloop-local-only)
```

The integrated test suite exercises **3 actual SIGKILLs of the process before a DB commit**, checking that SQLite rolls back fully and replay hashes still agree after a clean retry. This does not replace testing Kafka broker, PG consumer or physical disk failure. Reproducible synthetic demo load test:

```bash
python -m tools.load_test --trades 40
```

For the full *local* event flow (SQLite settlement → Kafka outbox → PostgreSQL mirror):

```bash
docker compose -f compose.full.yml up --build -d
# optional monitoring: docker compose -f compose.full.yml -f compose.observability.yml up --build -d
```

Do not publish a running instance while it is unauthenticated. This is a learning/demo system, not an exchange, custody service or secure production application.

[CV evidence and supported claims](docs/CV_EVIDENCE.md) — measurements, their scope and what is not justified yet.

The terminal includes a sandboxed **Test isolated SIGKILL recovery** control that runs actual child-process kills in a temporary database. It never modifies the main demo accounts and does not emulate Kafka/Postgres outages.

## Local invariant audit

`GET /api/invariant-audit` now checks each fill's exact four ledger postings, per-account starting balances versus ledger deltas, reservation totals against open orders, command/order alignment, and missing or unexpected outbox IDs. Tests intentionally tamper with a balanced-looking ledger and confirm detection. This check is **local SQLite only**: it cannot prove Kafka delivery or the PostgreSQL projection is current.


## Optional shared demonstration access key

A **single shared demo key**, not individual user accounts or authorization, can be configured:

\`\`\`bash
export TRADELOOP_DEMO_TOKEN="$(python3 -c 'import secrets; print(secrets.token_urlsafe(32))')"
uvicorn exchangeapp.api:app --host 127.0.0.1 --port 8000
\`\`\`

REST calls to \`/api/*\` and \`/metrics\` require \`Authorization: Bearer <token>\`. WebSocket state updates require the \`tradeloop-auth.<token>\` subprotocol. Enter the key in the trading terminal's **DEMO ACCESS** panel; it is kept only in browser session storage. The default empty key retains the **loopback-only unauthenticated demo** for local CI, and is never safe for public deployment.

**Security limitations:** A shared key gives any holder all demo accounts; it does not provide tenant isolation, strong user login, session expiration, key rotation, or a production-ready deployment. WebSocket subprotocol headers reveal the token to termination proxies unless TLS and access-log redaction are configured. Avoid using this for real account data. The key must be 24–128 URL-safe characters. Do not expose the demo publicly.

## Experimental PostgreSQL-authoritative simulation (local only)

Optional PostgreSQL storage of commands, reservations, fills, balanced ledger postings and event outbox in one transaction, using a transaction advisory lock and the C++ matcher. This is a slow, single-node educational simulation, **not a high-frequency or production exchange**.

```bash
docker compose -f compose.full.yml -f compose.pg_primary.yml up --build -d postgres demo-pg
# http://127.0.0.1:8011
```

The original SQLite demonstration remains the default. A separate PostgreSQL-authoritative Kafka publisher and independent projected ledger are tested in the opt-in integration workflow; this is not the default SQLite trading mode or a production pipeline. No public deployment is approved.

### PostgreSQL-primary outbox and failure checks

The experimental primary now has a separate `exchangeapp.pg_outbox` publisher to Kafka topic `tradeloop.pgprimary.v1`, with broker ACK-before-cursor advancement. A live broker test verifies event IDs and delivery. Two actual SIGKILL events of an order-processing process before the PostgreSQL commit verify transaction rollback; mock producer failures verify no cursor advancement. This does not establish multi-node high availability, power-loss durability, authenticated accounts, or guaranteed broker recovery time.

### PostgreSQL-primary Kafka projection (experimental)

Use `docker compose -f compose.full.yml -f compose.pg_primary.yml up --build -d postgres redpanda demo-pg outbox-pg projection-pg`. The dedicated `tradeloop.pgprimary.v1` topic carries committed primary events; a consumer rebuilds an **independent PostgreSQL schema** (`tradeloop_primary_projection`) with idempotent event IDs and Kafka offsets committed after the database transaction. The integration test compares all primary and projected balances and replays every event to verify deduplication. This is **not** HA, high throughput, account-scoped authentication, or production readiness.

## Experimental multi-user simulation mode

For **local-only** access with individual username/password authentication, configure `TRADELOOP_AUTH_DB` to a persistent path and **do not** set `TRADELOOP_DEMO_TOKEN`. Passwords are hashed with per-user salted scrypt, sessions are random opaque bearer tokens stored by hash, and sessions expire after eight hours. Each registration creates one account with fixed **fictional** opening balances; users cannot select other accounts for order submission or cancellation. REST state and WebSocket updates are scoped to the logged-in account; administrative operations, global ledger exports and metrics are disabled in this mode.

```bash
# Local Python app example, after compiling the matcher:
export TRADELOOP_AUTH_DB=/tmp/tradeloop-users.sqlite3
uvicorn exchangeapp.api:app --host 127.0.0.1 --port 8000
```

The React UI displays a sign-in/registration screen when this mode is active. This is an **experimental identity layer**, not a fully reviewed authentication service: session storage, shared SQLite identity database, missing MFA, rate limiting and recovery flow, no independently audited account isolation at the database-policy level, and no TLS reverse proxy prohibit safe public deployment. No real funds are accepted.

## Local individual-account Docker setup

Run `docker compose -f compose.demo.yml -f compose.identity.yml up --build -d` and open `http://127.0.0.1:8000`. User identities are stored in `/data/tradeloop-auth.sqlite3` within the same persistent local volume as the simulated SQLite exchange. Registration issues fixed fictional starting balances, not deposits. Password login has a short local lockout after five failed guesses. **This is still not internet-public safe**: missing MFA, stronger per-user quotas, secure deployment sessions, independent authorization/tenant review and multi-node identity storage.

## Latest engineering verification (experimental, not internet-deployable)

The opt-in C++ price-grid matcher, PostgreSQL-authoritative Kafka projection, event-only state reconstruction, simulated-bot lag measurements, and local reconciliation/monitoring experiments are tracked in [six-phase acceptance evidence](docs/PHASE_ACCEPTANCE.md). The phase document deliberately distinguishes tests that passed from production requirements still missing.

- `engine/include/tradeloop/indexed_bounded_matching_engine.hpp`: a **separate** preallocated fixed-tick-price matching prototype, not the authoritative matcher used by FastAPI. A restricted 20,000-order / 5,000-cancel C++ test observed zero intercepted `operator new/new[]` calls. It does **not** establish zero allocation across the full trading platform.
- `exchangeapp/event_replay.py`: reconstructs fictional accounts, order states, fills, ledger and position values from immutable committed event records; tests compare canonical hashes. Its event source differs from a standalone Kafka cluster rebuild.
- `exchangeapp/pg_reconcile.py`: checks a caught-up PostgreSQL primary against an independent Kafka-fed projection and fails on missing events, mismatched balances/fills or invalid ledger postings.
- `tests/pg_bot_latency.py` and `tests/pg_fault_matrix.py`: disposable CI-only bot projection-lag and precommit process-kill evidence, not production latency/recovery SLAs.
- `exchangeapp/pg_metrics.py`: optional loopback-only Prometheus gauges for the reconciliation audit and committed Kafka consumer offset lag. Sample host-native config, Grafana dashboard and local alert rules are in `monitoring/`.

**Public deployment is still NOT APPROVED.** Do not advertise a live Render URL or production settlement guarantees without independent review and tested hosted service. This simulator uses fictional balances only.
