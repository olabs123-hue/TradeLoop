# TradeLoop v0.7 engineering handoff and release audit

**Scope:** Open-source fictional trading simulator, not a regulated exchange, broker, custodial system or production service. All balances, order books and P&L are simulated. Public deployment is **not approved**.

## Architecture

\`\`\`mermaid
flowchart TD
  UI[React / TypeScript terminal] --> API[FastAPI gateway]
  API -->|price, quantity, reservation| PG[(PostgreSQL authoritative mode)]
  PG -->|serialized command replay| CPP[C++17 price-time matching]
  CPP -->|fills| PG
  PG -->|atomic commands / fills / ledger / outbox| O[PG committed event outbox]
  O -->|acknowledged at least once| K[Redpanda / Kafka topic]
  K -->|idempotent event consumer| PROJ[(Independent PostgreSQL projection schema)]
  PG -->|positions / mark-to-market state| UI
  API -->|WebSocket state updates| UI
  METRICS[Prometheus / Grafana local dashboards] -.-> API
\`\`\`

**Two supported demo configurations:** \`compose.demo.yml\` uses SQLite authoritative settlement and a local C++ matcher. The opt-in \`compose.full.yml\` + \`compose.pg_primary.yml\` path uses PostgreSQL as the authoritative transactional store with a separate PG outbox and Kafka projection. Do **not** run both publishers into the same topic; they are intentionally separated.

## Reproducible local setup

Default demo (does not require Kafka):

\`\`\`bash
docker compose -f compose.demo.yml up --build -d
# http://127.0.0.1:8000
\`\`\`

PostgreSQL-primary demo plus Kafka and projection:

\`\`\`bash
# Optional shared demo key for local-only testing:
export TRADELOOP_DEMO_TOKEN="$(python3 -c 'import secrets; print(secrets.token_urlsafe(32))')"
docker compose -f compose.full.yml -f compose.pg_primary.yml up --build -d \
  postgres redpanda demo-pg outbox-pg projection-pg
# http://127.0.0.1:8011
\`\`\`

In the React sidebar, paste the generated key into **DEMO ACCESS**, then click **Apply key**. This is a single shared secret for the simulator, not independently authenticated users. Never place it in a screenshot, README, public issue or browser URL.

## Tests and truth boundaries

| Feature | Verification | Not established |
| --- | --- | --- |
| Price-time matching | C++ reference oracle; 10,000 seeded randomized ops | Zero allocations or production-grade low-latency |
| Durable local commands | fsync + CRC32 journal; restart and torn-tail tests | Cross-node linearizability or power-loss guarantees |
| SQLite settlement | four exact ledger postings per fill; 3 actual SIGKILL rollback tests; independent invariant audit | PostgreSQL authority in the **default** demo |
| PG-primary settlement | live PG transaction tests, advisory lock, idempotent admission, replay and precommit SIGKILL | High availability, multi-symbol partitioning or scalable single-digit microseconds |
| Kafka PG-primary outbox | ACK-before-cursor, failure simulation; live Redpanda event ordering | Exactly-once Kafka delivery |
| PG secondary projection | idempotent event IDs, replay duplicate suppression, primary-to-projected balance comparison | Automatic multi-node failover or bounded outage recovery |
| React trading UI | TypeScript build and Docker smoke test | Real-money account ownership, strong user authentication |
| Observability | Basic Prometheus metrics and Grafana dashboard configuration | Full production tracing, alerts and SLOs |
| Load tests | Synthetic engine benchmark and small end-to-end demo workload | Sustained peak throughput or distributed-load SLOs |

## Remaining **production-readiness blockers**

1. **Security:** Shared-demo key is not per-user authentication. There is no tenant isolation or verified authorization for order ownership. The local account seeding endpoint is administrative but accessible to any shared-key holder.
2. **Resilience:** Single-node database and broker. Failure tests cover defined precommit crashes and replay, not power loss, network partitions, extended broker/database outages or disaster recovery.
3. **Performance:** The C++ matcher is started as a subprocess and replays commands on each API request, making whole-platform order handling slower as history grows; the system is not HFT.
4. **Operations:** No secrets manager, automated key rotation, TLS reverse proxy, backups/restore drills, production alerts, abuse controls, independent security review or approved public deployment.
5. **Accounting:** Simulated cash/inventory conservation and a fictional P&L mark are not equivalent to a regulated settlement engine, fees, real fiat custody, corporate actions or multi-asset risk.

## Interview / CV proof points

The strongest **demonstrated** claims are: integrated C++17 matching + React + FastAPI; atomic simulated settlement with balanced cash and inventory postings; durable command/event replay; tested process-crash rollback; Kafka idempotent PostgreSQL projection; independent reconciliation checks. State the scope as **simulation** and describe measured throughput with benchmark environment and workload. Never equate the C++ microbenchmark with end-to-end latency.

## Versioning and publication

This repository is a **portfolio-grade local engineering demo**, not a production release. No live website URL should be placed on a CV until a specific hosted service is created, security reviewed, and verified. Source repository: https://github.com/olabs123-hue/TradeLoop.
