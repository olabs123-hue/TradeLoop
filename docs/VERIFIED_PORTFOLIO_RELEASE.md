# TradeLoop — verified end-to-end simulator status (26 November 2026)

**TradeLoop is a fictional-money software engineering simulator**, not a public brokerage, production exchange, custody platform, deployed API, or trading/settlement SLO.

## Final local engineering acceptance by original project summary topic

| Original target | What is verified | Critical boundary |
|---|---|---|
| 1. React, FastAPI, C++17 matching, Kafka/Redpanda, PostgreSQL double-entry | Integrated simulated components, default SQLite demo plus opt-in PostgreSQL-primary/Kafka/postgres projection; real CI integration | The default SQLite demo and the optional PG-primary experiment are separate modes, not a production internet service |
| 2. C++ matching p99, throughput, zero allocation | Opt-in **bounded** matcher: **2.214 µs p99**, **~583K matching-only submissions/s**, zero intercepted `new/new[]` in 20K submissions + 5K cancellations; 1,000 seeded reference command sequences | **Default/unbounded engine is not zero allocation**, metrics exclude API, database and network |
| 3. Idempotent Kafka settlement effects and p99 | Full ledger/position reconciliation of **288 burst**, **256 ABBA/BAAB**, and **720 paced** fictional fills in separate CI modes; successful repeated same-event projection and post-ACK crash recovery | The 720-fill paced run is **closed-loop**, short and single-host; no sustained production latency SLO |
| 4. Kill matching child, consumer, database and recover | **9** discrete verified synthetic faults: 3 client precommit kills, 1 consumer post-PG-commit/pre-offset kill, 1 PostgreSQL midtransaction server kill, 3 intentional DB stop/restarts, **1 real compiled C++ matcher-child SIGKILL** | Mixed failure types and unlike time boundaries; manual matcher retry, **not automatic production HA/RTO** |
| 5. Deterministic event replay | **25/25** independent committed-event decode/reconstruction checks, plus a separately passing fresh disposable Kafka-topic replay that reproduces the committed PostgreSQL state hash | The fresh topic is populated from an existing PostgreSQL snapshot; this is not lost-log or Kafka cluster disaster recovery |
| 6. Invariants and monitoring | Actual local Prometheus/Grafana and alert-rule tests, reconciliation exporter and CI schedules (monitoring every 6 hours; integration and settlement daily) | Scheduled disposable CI is not 24/7 hosted monitoring or automatic paging |

## Post-release engineering gates (27 November 2026)

- [Fresh Kafka-topic replay, PR #30](https://github.com/olabs123-hue/TradeLoop/pull/30) **merged after Redpanda/PostgreSQL integration, integrated tests and security CI passed**. It republishes a complete committed PostgreSQL event snapshot to a unique disposable Kafka topic and consumes from offset zero. It reconstructs accounts, orders, fills and ledger with the expected state hash and tests rejection of missing, duplicate or altered events. **This does not recreate lost Kafka data or a broker cluster.**
- [Default matching engine allocation evidence, PR #31](https://github.com/olabs123-hue/TradeLoop/pull/31) **merged after C++ profiling, integrated tests and security CI passed**. The resulting comparison artifact separately reports the unbounded default matcher and three opt-in optimization configurations. **No zero-allocation guarantee for the default engine is established.**
- The independent **25/25** replay count and the **2.214 µs / ~583K matching-only submissions/s** measurements remain tied to their original, separate test scopes; neither figure should be ascribed to a publicly hosted end-to-end trading pipeline.

## Latest directly inspectable acceptance runs

- [720-fill paced primary → Kafka → PostgreSQL experiment](https://github.com/olabs123-hue/TradeLoop/actions/runs/45886578654): three 4-bot cohorts, p99 **22.960, 19.583, 21.010 ms**; three 8-bot cohorts, p99 **21.677, 22.997, 23.447 ms**. Each bot submitted 20 fictional trades at a 200 ms target interval. Every fill reconciled, and every cohort passed a **2,500 ms experimental lab budget**. This is one CI execution.
- [Matching-child SIGKILL + PostgreSQL/Kafka crash/replay](https://github.com/olabs123-hue/TradeLoop/actions/runs/45887241505): real compiled C++ matching child signal -9 during a waiting command request, aborted order rolled back with equal state hash, **one** successful manual retry; retry verification **0.074 s**. The existing eight fault modes also passed, with no ledger imbalance. The 0.074 s interval does not include crash detection or automatic failover.
- [Original eight-fault mode budget and 25 replay checks](https://github.com/olabs123-hue/TradeLoop/actions/runs/45883716051): eight laboratory verification windows within their mode-specific budgets, plus 25 correct deterministic committed-event reconstructions.
- [Reversed ABBA+BAAB pooled/unpooled performance comparison](https://github.com/olabs123-hue/TradeLoop/actions/runs/45885385469): **256/256** fictional fills reconciled, pooled PostgreSQL checkout p50 lower in both order-reversal blocks; no statistically significant or public service claim.
- [Genuine local Prometheus/Grafana and alert tests](https://github.com/olabs123-hue/TradeLoop/actions/runs/45883716023): loopback-only, not permanently hosted.

## Evidence-based project description (not a production-service claim)

**TradeLoop — Local Trading & Settlement Simulator | C++17, Kafka, PostgreSQL, FastAPI, React/TypeScript**

- Built a fictional-money, end-to-end simulated order-entry and settlement platform with React/TypeScript, FastAPI risk checks, a C++17 price-time matching engine, Kafka event publication and idempotent PostgreSQL double-entry projection.
- Benchmarked an **opt-in bounded** matcher at **2.214 µs p99** and **~583K matching-only submit calls/s**, with zero intercepted C++ allocations in 20K accepted submissions and 5K cancels; tested 1,000 independent randomized reference-command sequences.
- Reconciled **720/720** synthetic fills across six paced 4/8-bot Kafka/PostgreSQL cohorts; individual order-response-to-projection p99 was **19.583–23.447 ms** in one disposable CI run. Implemented fail-closed accounting checks and scheduled regression acceptance.
- Verified **9 distinct synthetic fault injections**, including compiled C++ child termination, consumer redelivery and PostgreSQL crashes, with no ledger imbalance; reconstructed matching state hashes and full positions/ledger across **25/25** replay trials.
- Provisioned and tested **local** Prometheus/Grafana reconciliation dashboards and alert rules, plus recurring GitHub Actions checks. Dashboards are **not publicly or continuously hosted**.

The descriptions above are optional, scoped summaries of measured simulator work, not proof of a deployed exchange. Do not use the static portfolio preview URL as a working trading-platform URL until independently verifying a successful deployment. The historical acceptance reports and evidence aggregation script remain for reproducibility; their earlier observations may predate these trials.

## Explicit remaining external work

1. **Read-only static Render preview:** the existing site service has an invalid build command containing `pip install --user` and has only a failed deployment. Fix its service setting in the authenticated Render dashboard before deploying. The preview consists solely of offline fictional HTML and JSON and never hosts the trading API or Kafka/PostgreSQL.
2. **True 24/7 application availability, end-to-end latency SLO, automatic RTO and external alerts:** require a separate authenticated production-architecture and hosting/security project. They are neither proven by disposable CI nor approved for public rollout. No real trades, customer deposits or public database should be enabled without a full security, compliance and operations plan.
3. **Time-series reliability:** first scheduled GitHub Actions runs and independent multi-day passing cohorts must actually occur before claiming extended operational consistency. Schedules were created but their future execution cannot be pre-certified.

**Release decision: complete as a verified, local fictional-money engineering portfolio simulator; not complete as a production or continuously hosted trading platform.**
