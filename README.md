# TradeLoop — Trading & Settlement Simulator

**Status:** A local fictional-money engineering simulator, **not** a production exchange or publicly deployed trading service. The default integrated demo uses SQLite; an opt-in PostgreSQL-authoritative experiment adds Kafka event publishing and an independently reconciled PostgreSQL projection. These configurations should not be confused with a single live production system.

**Verified in disposable CI (26–28 November 2026):** 720/720 reconciled paced synthetic fills across six 4/8-bot cohorts (19.583–23.447 ms per-cohort order-response-to-projection p99 in **one** run); **60/60 independent synthetic fault-injection trials** with zero ledger imbalance or duplicate settlement effects (20 matcher kills, 20 Kafka consumer kills, 20 PostgreSQL kills); 25/25 committed-event state reconstructions with identical hashes. The **default preallocated bounded C++ matcher** measured a five-run median **3.306 µs matching-only submit p99** and **433,575 matching-only submissions/s**, with zero intercepted C++ `new/new[]` calls across 20,000 submits and 5,000 cancels per fresh-process run. The 60 chaos trials had **different fault-specific verification intervals**: matcher 0.105–0.113 s, Kafka consumer 6.306–6.390 s, and PostgreSQL 0.777–0.987 s; they are not a universal recovery-time SLO. **All results are synthetic CI laboratory measurements, not sustained production guarantees or end-to-end platform throughput.** See [default matcher measurements](MEASUREMENTS.md) and [60-fault acceptance evidence](MEASUREMENTS.md#extended-60-fault-laboratory-chaos-acceptance-28-november-2026).

**Read-only recruiter preview deployment (separate from the trading simulator):** The [existing Render static-site service](https://dashboard.render.com/static/srv-dc47hidg1s2s73dib3jg) had a failed build with an obsolete `pip install --user` command and automatic deployment disabled at the time of review (15 December 2026). The repository now includes an audited two-file preview builder; see [the exact deployment settings and external acceptance runbook](docs/STATIC_PREVIEW_DEPLOYMENT.md). **No working public website is claimed until a new Render deployment and browser checks pass.**

**Scope still outstanding:** The bounded C++ matching session is now the default in main for the local SQLite and experimental PostgreSQL-authoritative simulations; matching-only allocation evidence does not cover Python/SQL/Kafka. Recovery from lost original Kafka history or an independent Kafka cluster, uniform production-style recovery evidence, continuously hosted monitoring, and a verified read-only static preview remain outstanding. The Render preview has not successfully deployed; do not advertise its URL as a working service. A **separate fresh-topic replay test has passed** in disposable CI: it republishes a complete committed PostgreSQL snapshot to a new Kafka topic, consumes from offset zero and checks a full matching state hash. This is not recovery of a lost original log.

See [fresh Kafka topic replay](https://github.com/olabs123-hue/TradeLoop/pull/30), [default matcher allocation comparison](https://github.com/olabs123-hue/TradeLoop/pull/31), [verified experiments, source runs and limitations](docs/VERIFIED_PORTFOLIO_RELEASE.md), [release-readiness audit](docs/RELEASE_READINESS.md), and [six-phase acceptance evidence](docs/PHASE_ACCEPTANCE.md).

[![Integrated tests](https://github.com/olabs123-hue/TradeLoop/actions/workflows/ci.yml/badge.svg)](https://github.com/olabs123-hue/TradeLoop/actions/workflows/ci.yml) [![Kafka & PostgreSQL integration](https://github.com/olabs123-hue/TradeLoop/actions/workflows/integration.yml/badge.svg)](https://github.com/olabs123-hue/TradeLoop/actions/workflows/integration.yml) [![Docker smoke test](https://github.com/olabs123-hue/TradeLoop/actions/workflows/docker-smoke.yml/badge.svg)](https://github.com/olabs123-hue/TradeLoop/actions/workflows/docker-smoke.yml)

**Current status:** Local integrated demonstration and independently tested components; **NOT a production trading exchange**.

This repository combines a C++17 price-time-priority matching engine, POSIX durable journal/replay experiments, a Kafka event export bridge, a local FastAPI risk prototype, and an **integrated simulation** using SQLite atomic settlement and a React/TypeScript trading terminal with isolated SIGKILL chaos demonstration. An optional Kafka-to-PostgreSQL mirror projects committed fills into a deduplicated PostgreSQL ledger.

## Bounded default matcher

The default local demo uses a **one-symbol SIM bounded matcher**, replacing the dynamic `matching_session` as the local demonstration default. The default SIM book has a configured band no wider than 4096 positive price ticks, 512 resting slots and **up to 100000 distinct accepted 64-bit external IDs** in its preallocated sparse index. The old numeric ID ceiling is removed. A separate 3000-command API journal guard still limits the length of one session. Capacity errors are rejected, never silently switched to the dynamic engine. Existing books may not change the persisted price band.

An opt-in **local multi-symbol mode** creates independent books, price collars, accounts and ledger databases per configured symbol. It does **not** implement a global portfolio wallet or multi-symbol PostgreSQL/Kafka settlement. See [multi-symbol runbook](docs/MULTI_SYMBOL_LOCAL.md).

The old engine remains opt-in for one review/release cycle using `TRADELOOP_MATCHER=./build/matching_session`. Zero C++ allocations is a **matching-only, preallocated bounded engine property**, not a claim about FastAPI, PostgreSQL, Kafka or Python. See [MEASUREMENTS.md](MEASUREMENTS.md) for the reproducible five-run CI experiment and the ID-to-slot/price-collar interview sketch.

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

[Historical measurements and limitations](docs/MEASUREMENTS_HISTORY.md) — experiment history, with newer results in the verified evidence summary.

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

**Local monitoring supervision:** [run a crash-restarting reconciliation watcher and inspect fsynced alert transitions](docs/LOCAL_MONITORING_SUPERVISION.md). This records local alerts and verifies a real child SIGKILL/restart; it does not provide remote notifications or keep the host running after shutdown.

**Public deployment is still NOT APPROVED.** Do not advertise a live Render URL or production settlement guarantees without independent review and tested hosted service. This simulator uses fictional balances only.
