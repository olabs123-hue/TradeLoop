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

## Engineering verification highlights

The strongest **demonstrated** claims are: integrated C++17 matching + React + FastAPI; atomic simulated settlement with balanced cash and inventory postings; durable command/event replay; tested process-crash rollback; Kafka idempotent PostgreSQL projection; independent reconciliation checks. State the scope as **simulation** and describe measured throughput with benchmark environment and workload. Never equate the C++ microbenchmark with end-to-end latency.

## Versioning and publication

This repository is a **portfolio-grade local engineering demo**, not a production release. No live website URL should be placed on a project summary until a specific hosted service is created, security reviewed, and verified. Source repository: https://github.com/olabs123-hue/TradeLoop.

## Verified extension — individual accounts and single-broker outage recovery

- **Opt-in identity mode:** `TRADELOOP_AUTH_DB` enables registration and per-user 8-hour bearer sessions, salted scrypt password hashes, logout, short lockout after repeated failed logins, and account ownership checks on order creation/cancellation. API state and WebSocket data are scoped to each user. The multi-user frontend and `compose.identity.yml` support local demonstration. New accounts receive fixed fictional tokens. The shared-key mode and identity mode cannot be active together.
- **Limits:** This is an application-layer demo identity store using SQLite even in PostgreSQL-authoritative mode. It has not received an independent security review, database row-level tenant isolation, MFA, robust rate limits, account recovery, incident response testing or TLS deployment. Do not use it for sensitive data or expose it publicly.
- **Broker interruption drill:** The integration workflow now stops the **single-node** Redpanda container, verifies no unacknowledged outbox event advances its PostgreSQL cursor, restarts the broker, and reconciles a fresh PostgreSQL projection to every committed primary event and account balance. The verified CI run is linked from the repository Actions page.
- **Limits:** One broker being restarted is not three-broker quorum failover, partition tolerance, network fault injection or a bounded RTO/RPO guarantee.

### Updated release decision

**Portfolio demonstration: APPROVED for local, fictional-money evaluation only.**

**Public internet deployment: NOT APPROVED.** Before reconsidering, provision independently audited per-account authorization, strong TLS/session management, secrets rotation, restricted admin functions, rate limits and abuse monitoring; add automated backups and restore drills, multi-node broker/DB failover and documented recovery objectives. A successful GitHub Actions run does not constitute a penetration test or approval for real-money use.

## Three-broker Kafka leader failover — verified disposable CI drill

An isolated `compose.kafka-quorum.yml` cluster creates three Redpanda brokers. `tests/quorum_failover.py` creates a single-partition topic with replication factor **3** and minimum in-sync replicas **2**, publishes 15 acknowledged events, detects and stops the actual partition leader, waits for a different elected leader, then publishes 15 more acknowledged events and consumes all **30 unique** event IDs.

GitHub Actions run [45843091351](https://github.com/olabs123-hue/TradeLoop/actions/runs/45843091351) passed. The log identified `redpanda-1` as the stopped leader. This establishes one-broker-failure Kafka quorum behavior **only in an isolated local three-node CI environment**. It does not make the live TradeLoop PostgreSQL deployment highly available. No database failover, multi-AZ reliability, partition testing, measurable recovery SLO, rolling upgrades or secure Internet deployment was verified.

To reproduce on a disposable machine: `docker compose -f compose.kafka-quorum.yml up -d`, `python -m tests.quorum_failover prepare`, stop the printed `STOP_SERVICE` using Docker Compose, then `python -m tests.quorum_failover verify`. Tear down with `docker compose -f compose.kafka-quorum.yml down -v` (deletes lab volumes). Do not run against real data.

## PostgreSQL streaming standby, controlled promotion and restore test

In a separate **disposable two-container PostgreSQL 16 test lab**, `compose.pg-ha-lab.yml` and `tests/postgres_standby_drill.py` perform the following:

1. Write simulated orders, a fill, reservations, ledger postings and outbox events on a PostgreSQL primary.
2. Wait for the read-only streaming standby to contain the exact same committed rows and verify it rejects writes.
3. Explicitly **stop/fence the old primary**, then promote the standby using `pg_ctl promote`.
4. Reconnect the test client to the new primary, validate matching ledger state and submit a new simulated trade, followed by invariant and replay audits.
5. Create a `pg_dump -Fc` snapshot of the promoted database, restore to a new database using `pg_restore`, compare every authoritative table and submit one additional trade on the restored copy.

Verified in [PostgreSQL HA and restore CI run 45844377526](https://github.com/olabs123-hue/TradeLoop/actions/runs/45844377526).

**This is a controlled, manually orchestrated demonstration** rather than continuous HA. There is no automatic primary failure detection, safe fencing controller, virtual service address, replica election, coordinated client reconnect, third-node quorum, WAL archiving/PITR, multi-region disaster recovery, or validated RTO/RPO. The former primary is not automatically rejoined. **Never promote a standby before isolating the original writer**: split-brain can corrupt the integrity assumptions underlying the simulator.

The two-container lab is independent of the single-PostgreSQL TradeLoop production-like simulation. It does not mean the normal `compose.full.yml` services are configured for high availability.

Official PostgreSQL references: [pg_basebackup](https://www.postgresql.org/docs/16/app-pgbasebackup.html), [standby and failover](https://www.postgresql.org/docs/16/warm-standby-failover.html).

## Guarded automated PostgreSQL promotion — disposable lab only

The `tests/pg_ha/guarded_failover.py` controller is explicitly gated by `TRADELOOP_DISPOSABLE_HA_LAB=1` and restricted to `compose.pg-ha-lab.yml`. It refuses promotion when the existing primary answers as writable, compares all committed trading tables with the saved primary evidence while the standby remains read-only, stops **and removes** the old Docker primary container, re-checks the baseline, then executes `pg_ctl promote` on the standby. The existing `tests.postgres_standby_drill.verify_promoted` checks a new trade, ledger invariants and deterministic replay after promotion.

The separate `lab-controller` CI job passed in [run 45845656505](https://github.com/olabs123-hue/TradeLoop/actions/runs/45845656505), including deliberate **fail-closed refusal** while the primary is still healthy and successful promotion after the primary was stopped. The original controlled-promotion and logical-restore CI job passed in the same run.

**Strict limitations:** The simulated failure is deliberately induced by the CI harness. The controller assumes exclusive authority over a **single Docker daemon** and has no third-party witness, quorum election, external power fencing, network-partition proof, distributed leases, stale-leader service routing, automatic client reconnection or recovery SLA. Container removal is not a durable production fencing method: an operator could recreate the old primary using its untouched volume. The original primary must **never** rejoin as a writer. This code must not be deployed on public or production infrastructure.

## Reproducible performance evidence and local deployment exposure guard

- `tools/benchmark_suite.py` measures local sequential **two-order matched trade pairs** with full SQLite ledger, in-process Python orchestration and fresh C++ subprocess replay; repeated results and trial p50/p95/p99 are uploaded as a JSON artifact in [CI run 45846642982](https://github.com/olabs123-hue/TradeLoop/actions/runs/45846642982). The 50-trade trial size produced median throughput **256.6 fictional trades/s** and median pair p99 **4.584 ms** over 3 runs. This is not networked Kafka/PostgreSQL end-to-end performance and is not an SLO.
- `tools/deployment_gate.py` checks tracked `compose*.yml` files for explicit loopback-only published ports and rejects public interfaces or privileged services. The dedicated workflow [45846944461](https://github.com/olabs123-hue/TradeLoop/actions/runs/45846944461) passed.
- `exchangeapp.api.create_app` refuses startup with `TRADELOOP_PUBLIC_DEPLOYMENT=1` (also true/yes/on); this is a **manual fail-closed assertion**, not detection of a public IP address. Operators can still misconfigure reverse proxies, routing or firewalls. No security certification or public deployment approval exists.
- Individual-account WebSocket connections now revalidate the session continuously so logout or expiration revokes streaming access. A regression test checks revocation during an existing connection. This does not eliminate token theft, session storage risks, credential logging, SQL privilege issues or need for TLS and external review.

## Matching serialization performance change (tested)

A backwards-compatible `--skip-output N` flag makes the C++ matching-session CLI suppress JSON serialization for the first `N` replayed commands while retaining their book/fill effects. The Python Exchange passes its committed history length and demands one result. Default CLI still prints every command result for existing tools.

The [paired A/B benchmark](https://github.com/olabs123-hue/TradeLoop/actions/runs/45847822409) verified identical last-command results and reduced C++ stdout by **99.71%** for a 500-command history, with median subprocess duration **2.220 ms -> 1.593 ms** across seven matched trials. **This is not an end-to-end speedup claim**; independent sequential demo CI measurements remain variable and did not establish a system throughput gain. The biggest architectural cost remains starting a fresh matcher and replaying the entire journal on every new order.

Any future persistent matching engine must preserve the atomicity boundary currently enforced by SQLite/PostgreSQL: never send/ack a match that could survive an aborted primary transaction without an explicit rollback or journal-driven reconciliation mechanism. The safe next design is durable command sequencing, separate acknowledgments, a fenced engine lease and crash replay from committed commands; it is not yet implemented.

## Persistent committed-command mirror prototype

`tools/matching_session.cpp` now supports `--interactive` with line-flushed JSON responses, and `exchangeapp/matcher_mirror.py` implements a bounded-time read-only mirror of **committed SQLite** command history. The mirror restarts a dead worker and replays commands; it rebuilds if recorded command history is changed. Exact result-parity tests cover live incremental commands, cancellations, rollback before commit, SIGKILL of the worker, and mutated journal history.

A [same-run experimental benchmark](https://github.com/olabs123-hue/TradeLoop/actions/runs/45848906758) showed **30.717 ms median total mirror synchronization versus 141.721 ms total repeated fresh replay** for 120 commands, over three trials (4.614x ratio). This is a controlled matching/IPC experiment, not end-to-end trade throughput.

**Critical safety boundary:** the read-only mirror does not decide which order is admitted and never posts balances or fills. The authoritative SQLite and PostgreSQL exchange paths retain their transactional matching algorithm. A persistent worker that executes **uncommitted** orders could diverge if settlement rolls back; production-style replacement will need a durable cross-process protocol, fencing, fail/recovery reconciliation and integration tests before it can drive settlement.

## Opt-in transaction-fenced persistent SQLite matcher

The local-only `FencedSQLiteExchange` mode now performs actual fictional order matching and settlement with a **private persistent C++ child process**, fenced by SQLite's `BEGIN IMMEDIATE` write lock. The matcher validates the committed command prefix inside that transaction, appends one speculative order or cancellation, and the transaction commits the command, order, balances, fills and outbox together. Any failed transaction discards the private worker, preventing later commands from using rolled-back state; dead workers and changes committed by other processes are recovered by replaying committed commands.

The [paired full local settlement benchmark](https://github.com/olabs123-hue/TradeLoop/actions/runs/45850164651) measured **149.115 ms median** for the warm version versus **254.048 ms** for the fresh-process version over 40 simulated trades and 3 paired trials, with identical final state hashes and successful invariant/replay audits. This is **local SQLite settlement only** and does not demonstrate Kafka or PostgreSQL speed gains.

The mode is explicitly opt-in via `exchangeapp.api_fenced` and `compose.fenced.yml` on localhost port 8012, using an independent local volume. The existing default SQLite demo and PostgreSQL-primary service are unchanged.

**Not production-safe:** There is no remote process authority, lease coordinator, multi-node fencing, failover router, security review or public deployment approval. A private C++ child may be speculatively ahead of the committed state during an in-flight transaction; it is killed/rebuilt on rollback, and has no independent ability to settle or publish. Only a local SQLite writer lock fences the protocol.
