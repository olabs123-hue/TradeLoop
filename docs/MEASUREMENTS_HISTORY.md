# TradeLoop project claims — verified scope and evidence

This is an **educational simulated exchange**, not a production low-latency trading system. Every public claim must point to a reproducible test.

## Measured locally during development

| Claim | Evidence | Scope / caution |
|---|---|---|
| C++ matching behavior | `tests/engine_tests.cpp`, independent reference oracle, 10,000 seeded randomized operations | The matcher is single-process, uses standard-library allocations, and is not a production matching engine |
| Journal/deterministic replay | `tests/journal_tests.cpp`; `tests/test_platform.py` | In-memory matcher commands + local durable journal; integration replay rebuilds a new SQLite DB from committed commands |
| Balanced settlement | `tests/test_platform.py` | Every simulated fill writes 2 cash and 2 asset ledger rows, total zero per asset/fill |
| Fault recovery | `test_real_process_sigkill_before_commit_no_imbalanced_ledger` | 3 real SIGKILLs before SQLite commit, no partial ledger or account changes after process death; an isolated API sandbox also runs 3 SIGKILLs without touching live demo accounts; not disk power-loss testing |
| 40 local demo trades | `python -m tools.load_test --trades 40` | One local run about 102–103 **trades/s**, including repeated C++ process startup and SQLite; not sustained cross-machine performance |
| Event outbox delivery | `tests/test_outbox.py` | Local mock-producer ACK failures, cursor unchanged; stable event IDs |
| Kafka → PostgreSQL replica | `tests/test_kafka_postgres_live.py` / `.github/workflows/integration.yml` | Actual broker+DB CI runs and duplicate replay; PostgreSQL is a secondary projection, not authoritative settlement |
| React terminal | `frontend/src/App.tsx`, CI `npm run build`, Docker smoke test | Demo account selection, order book, live WebSocket updates, fills, positions and mark-to-market P&L |

## Responsible public project summary wording (once tests pass)

**TradeLoop — Real-Time Trading & Settlement Simulator | C++17 · Python · Kafka · PostgreSQL · FastAPI · React/TS**

- Integrated a C++17 price-time-priority matching engine with a FastAPI gateway, React trading terminal and transactional simulated ledger for maker-price fills, idempotent order admission and live positions.
- Implemented atomic cash/inventory reservations and balanced double-entry settlement; validated transaction rollback under three real process-kill scenarios and deterministic state reconstruction.
- Added an at-least-once Kafka outbox and idempotent PostgreSQL ledger projection, using stable event IDs and consumer offset commits after database transactions.

**Do not claim:** microsecond **end-to-end** latency, zero heap allocations, production exactly-once delivery, PostgreSQL as the authoritative settlement store, external penetration-test security, hosted live URL, complete autonomous chaos recovery or real financial transactions. These are not currently supported.

## Independent invariant audit (subsequent milestone)

`exchangeapp/invariants.py` provides a read-only audit of expected per-fill cash and asset postings, seed balances plus ledger deltas, open order reservations, command records and outbox IDs. Four deliberate-corruption regression tests were added. It is a local authoritative SQLite consistency check **not** an end-to-end delivery, broker outage, or production security guarantee.

## Experimental PostgreSQL primary evidence

`tests/test_postgres_primary.py` verifies PostgreSQL atomic command admission, reservations, fills, ledger balance, deterministic fresh-DB replay after rolled-back admissions, two actual precommit SIGKILL cases, and at-least-once publisher behavior with a live Redpanda topic. The PostgreSQL primary is opt-in and does not replace the default SQLite demo. This remains a single-node, global-advisory-lock simulator with an in-memory C++ subprocess replay per request, not a production HFT system.

## Authentication and broker-restart regression (Nov 26, 2026)

Individual-user sessions, scrypt password verification, account-owned order submission/cancellation, restricted REST and WebSocket disclosure, and login throttling are tested in `tests/test_identity.py`. The local UI can register and sign in; these are **demo-level controls**, not audited production access controls.

`tests/broker_restart_recovery.py` runs in real Redpanda/PostgreSQL CI. It stops Redpanda, verifies failed publisher delivery cannot advance the cursor or change the primary ledger, restarts the broker, then reconstructs a clean projection and compares account balances. **Do not** claim multi-node failover or recovery-time SLOs.

## Isolated Kafka quorum-leader failover

A distinct three-broker Redpanda CI workflow [45843091351](https://github.com/olabs123-hue/TradeLoop/actions/runs/45843091351) verified RF=3, ISR=3 before failure, stopped the elected leader, published 15 events after new leader election, and consumed all 30 original+post-failover IDs. This is **broker-level** failover evidence, not multi-node PostgreSQL, full TradeLoop service HA, or an RTO guarantee.

## Controlled PostgreSQL promotion and disaster-recovery rehearsal

GitHub Actions [45844377526](https://github.com/olabs123-hue/TradeLoop/actions/runs/45844377526) successfully validated a read-only PostgreSQL 16 streaming replica with identical trading ledger state, explicit primary shutdown, manual standby promotion, a new settled trade and replay audit, and a logical dump/restore into a second database with another successful simulated trade. This evidence supports **manual database recovery and logical restoration in a local lab only**. It does not support claims of automatic failover, zero downtime, zero data loss under unplanned crashes, or service-level HA.

## Guarded lab promotion evidence (2026-11-26)

GitHub Actions [45845656505](https://github.com/olabs123-hue/TradeLoop/actions/runs/45845656505) verified a guarded Docker-only promotion controller. It fails closed if the old primary is healthy; after a simulated failure it checks standby state, removes the old-primary container, promotes PostgreSQL and verifies another settled trade and deterministic ledger replay. The existing manual promotion and logical restore job also passed. This is **not** distributed production failover or a zero-downtime guarantee.

## Repeated CI benchmark — GitHub Actions 45846642982 (Nov 26, 2026)

A reproducible `tools/benchmark_suite.py` suite ran three **independent trials** each at 10, 25 and 50 fictional trades, verified exact four-ledger-entry accounting and deterministic replay in every trial, and uploaded the raw JSON report as a GitHub Actions artifact:

[Successful benchmark and artifact](https://github.com/olabs123-hue/TradeLoop/actions/runs/45846642982).

| Sequential trades per trial | Median trades/sec | Median p99 (two-order trade) |
|---:|---:|---:|
| 10 | 285.744 | 3.686 ms |
| 25 | 274.478 | 4.078 ms |
| 50 | 256.600 | 4.584 ms |

**Scope caution:** One fictional trade is one resting sell limit plus one crossing buy limit order. Measurements include SQLite transactions and repeatedly launching/replaying the C++ matching subprocess in a sequential GitHub-hosted CI runner; they exclude Kafka, authoritative PostgreSQL mode, REST/WebSocket network latency, concurrent bots and sustained loads. The benchmark slows with larger history. These are not high-frequency trading or real-exchange performance figures, and should not be confused with the C++ engine-only microbenchmark. Median p99 refers to the median of the three independent trial p99 values, not one global p99.

## Matching response-path A/B optimisation (Nov 26, 2026)

Commit [0d05b93e](https://github.com/olabs123-hue/TradeLoop/commit/0d05b93e3f6edde58698fbf7c8e2f96f69e7376d) added `matching_session --skip-output N`: the engine still replays every historical command in C++ in the same deterministic order but only emits JSON for the newly appended command. Python validates that precisely one final record was returned. Both new-order and cancellation outcomes are compared against the original full-output protocol.

A **same-machine paired A/B CI experiment** ([workflow 45847822409](https://github.com/olabs123-hue/TradeLoop/actions/runs/45847822409)) alternated legacy/full-output and skip-output calls with **500 identical historical commands, seven paired trials**:

- Matcher stdout: **38,982 to 112 bytes**, **99.71% reduction**.
- Median C++ subprocess completion: **2.220 ms (full) versus 1.593 ms (last-only)**, **1.393× faster in this isolated test**.
- Final command JSON, including price-time matching outcome and fill IDs: **identical**.

**Strict scope:** This is a paired benchmark of subprocess startup, C++ replay and JSON response, **not** total trade-settlement or Kafka/PostgreSQL processing time. Separate end-to-end CI runs after this change were slower than the pre-change end-to-end run. Do not claim a full-platform throughput gain without a controlled, paired before/after trial under matched runner conditions. The architecture still replays the full command history on every request and cannot claim constant-time execution, zero allocations or HFT latency.

## Persistent C++ matcher mirror experiment — verified 2026-11-26

The experimental `exchangeapp.matcher_mirror.CommittedMatcherMirror` process reads only **committed SQLite commands**, keeps the `matching_session --interactive` C++ engine warm, detects worker death and mismatched committed histories, and reconstructs state by replaying committed commands. Tests cover exact outcome comparison with canonical full-batch matching, cancellation, process kill and a rolled-back settlement transaction. **This is a read-only sidecar**, not the authoritative matching path used for trade settlement.

[Paired benchmark CI run 45848906758](https://github.com/olabs123-hue/TradeLoop/actions/runs/45848906758) compared the persistent mirror with launching a fresh C++ process and replaying history for **120 commands, 3 independent trials** on the same runner:

| Metric | Median per 120-command trial |
|---|---:|
| Persistent committed-command mirror | **30.717 ms** |
| Fresh C++ process per command + replay | **141.721 ms** |
| Paired total speedup (fresh / persistent) | **4.614x** |

Every C++ matching result agreed with the baseline. Scope includes SQLite command queries and C++ IPC for the mirror, and C++ subprocess launches/replay for the baseline. **Not a 4.61x trading platform throughput gain:** the actual FastAPI settlement path still uses a fresh process within each authoritative DB transaction. This experiment contains no Kafka, PostgreSQL authoritative settlement, network traversal, cross-process fencing, or atomic worker rollback.

## Local SQLite transaction-fenced matcher — paired settlement benchmark (Nov 26, 2026)

`exchangeapp.fenced_sqlite.FencedSQLiteExchange` is an **opt-in** experimental authoritative local SQLite execution mode: it uses `BEGIN IMMEDIATE` to serialize admission and ledger settlement, synchronizes its private long-running C++ worker against committed commands, and destroys/rebuilds speculative matcher state if a transaction rolls back or the worker dies. Regression tests cover cancellation, process-kill before commit, failed settlement, multiple exchange instances and concurrent threads; compare the full state hash and ledger invariants against the default matcher.

The [paired benchmark run 45850164651](https://github.com/olabs123-hue/TradeLoop/actions/runs/45850164651) ran **3 paired trials**, each executing 40 complete fictional trades (80 orders), including matching, local SQLite transactions and ledger posting:

- Fresh matcher: **254.048 ms** median per 40-trade trial.
- Transaction-fenced warm matcher: **149.115 ms** median per 40-trade trial.
- Measured ratio: **1.704×**. All final state hashes matched, and both modes passed independent ledger and deterministic replay checks.

**Scope:** This is a single-host, sequential **SQLite** experiment, *not* full REST, Kafka, PostgreSQL-authoritative settlement or a production trading throughput claim. The worker remains private to its parent process; there is no distributed fencing or independent multi-node lease. The existing default and PostgreSQL primary paths are unchanged.

## Six-phase engineering verification — project summary claim boundaries

Verified C++ engine-only profile [run 45859383584](https://github.com/olabs123-hue/TradeLoop/actions/runs/45859383584):

- Original `MatchingEngine` on 100,000 synthetic limit orders: p99 **1.682 µs**, measured **4.912M orders/s**, **327,103** intercepted new/new[] calls. This is not a zero-allocation hot path.
- A **separate fixed-price-indexed bounded prototype** passed 10,000 seeded independent reference operations and a restricted 20,000-submit/5,000-cancel test with **0 intercepted new/new[] calls**. In that small bounded test, submit p99 **0.050 µs** and cancel p99 **0.031 µs**. This prototype is **not** the engine used for database settlement. Never conflate its allocation result with the 100,000-order production-like engine profile.

Real PostgreSQL/Kafka integration [run 45859101005](https://github.com/olabs123-hue/TradeLoop/actions/runs/45859101005) passed broker restart, exact reconciliation and a disposable **4-bot × 8-trade** projected settlement-lag benchmark. Its p99 for this particular run was **7,997.954 ms**, with high variability across independent CI executions. This is *not* an acceptable claim of steady-state low-latency settlement and should not be quoted without the complete workload and scope.

A new `exchangeapp/event_replay.py` independently reconstructs fictional balances, position values, order statuses and all ledger postings from **committed event records**, and verifies the same canonical state hash as the live simulator. This is **not** a fresh Kafka-cluster disaster-recovery rebuild.

The local `exchangeapp.pg_metrics` exporter and `monitoring/` example provide reconciliation, outbox backlog and optional Kafka consumer committed-offset lag gauges, plus a Grafana JSON dashboard and local alert rules. These features are not deployed on any public infrastructure and do not measure true Kafka event age unless supplemented by a separate timestamp source.

### Responsible interim project summary description

**TradeLoop — Real-Time Trading & Settlement Simulator | C++17, FastAPI, Kafka/Redpanda, PostgreSQL, React/TypeScript**

- Built a fictional trading simulator integrating a C++17 price-time matching engine, FastAPI risk/reservation gateway, React order terminal, PostgreSQL transactional settlement mode, and an at-least-once Kafka outbox with idempotent PostgreSQL projection.
- Benchmarked the standalone C++ matcher on 100,000 seeded orders with **1.682 µs p99** and **4.91M orders/s** on a GitHub Actions runner; separately prototyped a bounded indexed FIFO matcher with zero intercepted new/new[] calls under a restricted 20,000-order workload.
- Verified exact four-posting double-entry accounting, duplicate-event suppression, rollback under process kills, and deterministic reconstruction of balances, order states and ledger from committed events.
- Added read-only primary-to-projection reconciliation, disposable failure drills and local Prometheus/Grafana dashboards for accounting consistency and event backlog.

**Do not claim:** zero allocations for the default matching path, milliseconds p99 at sustained multi-bot Kafka settlement, recovery to a numeric RTO across real database partitions, secure hosted Render URL, independently audited production safety, or exactly-once Kafka transport.
