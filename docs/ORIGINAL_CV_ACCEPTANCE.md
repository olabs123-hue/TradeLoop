# TradeLoop — original six-bullet CV acceptance gate

The proposed CV text is a **target**, not a statement of completed production engineering. This report maps each requested claim to independently inspectable evidence. Financial activity is fictional.

| Original bullet | Current evidence | Acceptance gate / remaining limit |
|---|---|---|
| End-to-end React/TS, FastAPI, C++17, Kafka, PostgreSQL | Local React terminal and FastAPI gateway with order admission/risk checks; C++ price-time matcher; optional PostgreSQL-primary simulated settlement; Kafka outbox and idempotent PG projection | Integrated CI verified, but the default demo uses SQLite and the public application is not deployed |
| C++ p99, orders/s, no allocations, reference oracle | Engine profile reported 1.682 µs p99 and 4.912M synthetic orders/s on 100k orders in CI run 45859383584. Separate indexed bounded prototype: zero intercepted C++ new/new[] calls on a narrow 20k-submit test; seeded reference comparison | **Not satisfied exactly:** the authoritative/default engine still allocates. Prototype results may not be substituted for production path. Reference model has seeded operations, not a separately defined count of property-based *sequences* |
| Exactly-once settlement effects, Kafka lag under simulated bots | Authoritative PG-ledger transaction; idempotent Kafka-fed projection on redelivery; independent balance/fill/event reconciliation | Corrected per-fill time collection and controlled 4- and 8-bot CI workloads now added. Require passing JSON evidence; these short runs are not a sustained low-latency SLA or exactly-once Kafka transport |
| Kill engine, consumers, database and recover in X seconds with zero imbalance | Verified precommit client SIGKILL, consumer SIGKILL after PG apply but before offset ACK, broker restart, PG server SIGKILL midtransaction, three container restarts, exact ledger/replay checks | New evidence aggregator totals **8** enumerated simulated fault runs (3+1+1+3), excluding other independent workflows. Times are **fault-mode specific**, not one universal X seconds. No production-grade HA/RTO |
| Rebuild all ledger and positions with matching state hashes | `exchangeapp/event_replay.py` reconstructs canonical accounts, order states, positions, fills, ledger from committed event snapshot; real PG integration compares state hashes | A new 25-trial independent decode-and-shuffle reconstruction run is required to pass. It is not Kafka disaster recovery on a newly provisioned cluster |
| Continuous invariants and Prometheus/Grafana dashboards | Exact four-posting cash/asset ledger invariants, primary/projection reconciliation (including missing fills), loopback-only exporter, Kafka consumer committed-offset gauge, local Grafana dashboard and alert rule examples | Monitoring is **not continuously hosted**; end-to-end latency gauges, alert delivery and hosted monitoring are outstanding |

## Verified evidence and new benchmark reports

- Matching engine [run 45859383584](https://github.com/olabs123-hue/TradeLoop/actions/runs/45859383584)
- Kafka / PG full integration and fault testing [run 45860886900](https://github.com/olabs123-hue/TradeLoop/actions/runs/45860886900)
- Existing recovery and settled ledger evidence [CHAOS_MATRIX.md](CHAOS_MATRIX.md)
- New disposable integration job writes `benchmark-results/pg-bot-lag.json`, `pg-bot-lag-8bots.json`, `pg-event-replays.json`, `consumer-kill.json`, `pg-midtransaction-crash.json`, `postgres-container-restart.json` and `cv-acceptance.json`. Treat these as **pending until passing CI**. Summary is generated only when all required artifacts verify.
- The bot benchmark now timestamps **every accepted fill immediately after its matching order returns**, not after the entire bot workload. It excludes (and counts) projections already completed before the caller's return instead of silently clamping negative samples. Its p99 is a nearest-rank percentile of nonnegative observations.
- Run `python -m tests.pg_replay_matrix --trials 25` in disposable integration CI to reconstruct an identical saved committed-event snapshot in 25 independent decode/shuffle trials, requiring canonical state and hash equality each time.

## Deployment and CV policy

The full simulator cannot be deployed to the open internet under current security controls; no Render service or URL is verified. The isolated static preview is an optional *separate* release, not a functional online exchange.

**Never claim** zero allocations for the authoritative matching path, production exactly-once Kafka delivery, full-system microsecond latency, sustained low-p99 settlement across all bot counts, automatic self-healing with a general RTO, multiple Kafka disaster-recovery reconstructions, or a live Grafana installation without reproducing the corresponding tests and deployment checks.
