# Settlement latency stage tracing (disposable integration only)

This experiment measures **where** simulated settlement delay accumulates between the PostgreSQL primary, Kafka producer, and PostgreSQL projection. The real PostgreSQL/Redpanda integration runs remain authoritative, and all balances/fills/events are reconciled before any successful report.

## Three timestamp observations

For each fresh synthetic fill, the bot test records a monotonic timestamp immediately after `PostgresExchange.place` returns; an instrumented Kafka producer wrapper records when the publisher **application receives a successful delivery callback**; and the projection consumer records when it applies `FillSettled` to PostgreSQL. The corrected broker ACK observation is a *producer callback time*, **not the actual broker fsync instant**.

The JSON report exposes:

- `p99_ms`: nearest-rank nonnegative order-response-to-projection observations, excluding and counting any projection-before-response events.
- `order_response_to_broker_ack_p99_ms`: producer callback delay measured for only those ACK callbacks observed after the order returned.
- `broker_ack_to_pg_projection_p99_ms`: delay from observed callback to successful projected write where ordering permits. It can be null when all projections appear before the callback; such scheduling inversions are recorded in `projections_before_ack_callback`.
- `broker_ack_count`, `broker_acks_before_order_response`, and the valid per-stage sample counts for review.

**Do not add stage p99 values together.** They may be calculated from different subsets, their tail orders differ, and callback dispatch can happen after the consumer has already committed a fill.

## Reproduction and limitations

`tests/pg_bot_latency.py` and the six-cohort `tests/pg_bot_repeatability.py` execute on disposable CI PostgreSQL/Redpanda using the original Kafka outbox and idempotent projection. `tests/test_settlement_stage_latency.py` covers publisher callback wrapping, delivery failures, and out-of-order callback scheduling.

No real trading or public service is involved. CI event history, rebalance time, queue backlog and database contention can affect latency. A single-host test with a small batch of bot trades **cannot certify continuous low-p99 production settlement or a trading SLA**. Use the stage measurements to prioritize profiling and eliminate identified bottlenecks before making such a claim.

## Comparable cohorts: fully reconciled pre-run baseline

Each short bot cohort now starts **only after** an independent PostgreSQL projection has caught up with every committed primary event from earlier cohorts and the publisher outbox is empty. Previously, the test created an empty projection schema but started timing new orders immediately, even though its consumer was configured with `auto.offset.reset=earliest` and was still replaying historical events. That mixed historical recovery workload into settlement p99 measurements and made later cohorts non-comparable.

The baseline gate checks the same full account/fill/event/ledger reconciliation used at completion; if it cannot finish within the configured budget, the test fails rather than emitting misleading latency figures. Each report records `baseline_replay_seconds`, reconciliation attempt count and the number of matched preexisting event IDs. This **separates** historical replay from the current cohort, but does not remove CI scheduling noise, single-host bottlenecks, or establish sustained production latency.

For an apples-to-apples performance comparison, run baseline-adjusted results across multiple workflow runs and retain every p99. Never present a single best cohort result as the system's SLA.

## Operation-level timing inside the live Kafka/PG experiment

The real disposable 4- and 8-bot benchmark now additionally records a thread-safe `stage_operation_timings_ms` object. For each named stage it reports **sample count, p50, nearest-rank p99 and observed maximum**, or `null` when no timed operation occurred:

| Operation | What the clock surrounds |
|---|---|
| `outbox_pending_query` | PostgreSQL query and connection to find publisher cursor / pending events |
| `outbox_cursor_ack` | PostgreSQL cursor update transaction after successful contiguous Kafka ACKs |
| `producer_batch_flush` | Producer flush waiting for delivery callbacks of one publisher batch |
| `projection_apply_event` | PostgreSQL projection application of one Kafka event, including commit |
| `consumer_offset_commit` | Synchronous Kafka offset commit after PostgreSQL projection |

Historical replay samples are **discarded when the pre-run reconciliation barrier completes**. Timing is scoped to the new fictional trading cohort and includes process scheduler noise. A separate per-cohort JSON artifact retains every round; terminal output prints each operation's p99 alongside end-to-end p99, so delayed runs can be investigated without choosing only favorable results.

These are **per-operation duration distributions**, not a causal decomposition of end-to-end latency; they exclude time waiting in queues between operations and their p99 values are not additive. The change instruments existing behavior rather than optimizing publisher polling or weakening acknowledged-offset and ledger invariants. It does not establish a service-level objective.

## CI connectivity finding: loopback address family

The first live operation-level run [45881147437](https://github.com/olabs123-hue/TradeLoop/actions/runs/45881147437) passed ledger reconciliation but logged repeated Kafka client attempts to connect to `::1:9092`, which the loopback-bound Redpanda port rejected. Its **producer batch flush p99** reached approximately **1,959 ms** and **2,581 ms** in two slow 4-bot cohorts, while individual PostgreSQL projection apply and Kafka consumer offset commit p99 values stayed in the single-digit millisecond range.

The local Docker Compose Redpanda **external** advertised listener has therefore been changed from `localhost:9092` to `127.0.0.1:9092`, and the disposable CI broker bootstrap setting uses the matching IPv4 address. The internal Docker listener `redpanda:9093` and the host `127.0.0.1` port binding are unchanged. This is a narrowly scoped local connectivity fix, not a change to Kafka durability or accounting consistency.

**Do not claim it fixed p99 until the new IPv4 run completes.** The connection-refused logs support a suspected address-family source of intermittent reconnect delays, but do not prove it caused every slow flush; verify round-by-round publisher timings and Kafka error logs on the new run.

## Measured IPv4-loopback follow-up — 26 November 2026

[Six-cohort GitHub Actions run 45881421803](https://github.com/olabs123-hue/TradeLoop/actions/runs/45881421803) passed with the broker's external advertised address and CI bootstrap set to `127.0.0.1:9092`. **288 of 288 fictional fills reconciled**:

| Cohort | Round 1 end-to-end p99 | Round 2 | Round 3 |
|---|---:|---:|---:|
| 4 bots × 8 trades each | 235.579 ms | 125.879 ms | 334.407 ms |
| 8 bots × 8 trades each | 135.114 ms | 141.251 ms | 739.008 ms |

Kafka `producer_batch_flush` p99 was **326.230, 2.732, 2.788 ms** for the three 4-bot cohorts and **3.102, 3.967, 3.205 ms** for the three 8-bot cohorts. PostgreSQL cursor acknowledgement, projection application and offset commits still had intermittent higher durations in the tens to hundreds of milliseconds. The CI run also passed [live PostgreSQL/Redpanda crash recovery and ledger validation 45881421724](https://github.com/olabs123-hue/TradeLoop/actions/runs/45881421724), [integrated React/API/C++ regressions 45881421701](https://github.com/olabs123-hue/TradeLoop/actions/runs/45881421701) and [local deployment security gate 45881421630](https://github.com/olabs123-hue/TradeLoop/actions/runs/45881421630).

**Comparison limitation:** the previous localhost/IPv6-attempt run 45881147437 and the new IPv4 run are independent noisy CI executions; they differ in scheduling and background load. The latest results show smaller tail latencies in these synthetic workloads, but they do **not** prove a production SLO or isolate the address-family change as the only causal factor. Further repeated controlled comparisons are needed, especially around PostgreSQL cursor commit and projection locking.

## PostgreSQL primary market lock wait — opt-in diagnostics

The disposable bot benchmark now enables an optional `timing_callback` on `PostgresExchange`. The ordinary simulator runs unchanged when no callback is supplied. It instruments the actual transaction path while retaining the single global PostgreSQL advisory lock, transaction boundaries, order sequencing and ledger invariants:

| Metric | Measured boundary |
|---|---|
| `pg_primary_connection` | Opening one PostgreSQL connection for an authoritative market transaction |
| `pg_primary_advisory_lock_wait` | Execution of `SELECT pg_advisory_xact_lock(834729152)`; includes server/driver overhead and lock wait |
| `pg_primary_locked_execution` | Execution of commands under the acquired lock, until the body exits; excludes transaction-commit unwind |
| `pg_primary_tx_total` | Connection, lock acquisition, body, commit/rollback and closing context for a transaction |

Each stage reports operation count, p50, nearest-rank p99 and maximum in the real six-cohort JSON evidence. Pre-run Kafka replay and initial schema/setup transactions are excluded by the benchmark's existing clean-baseline reset. Tests verify that a failed lock or failed transaction still raises the original error and no simulator mutation or locking behavior is intentionally changed.

This is **diagnostic instrumentation, not a scalability optimization**. The global advisory lock still serializes the fictional market. Individual operation p99s must not be added or represented as production availability guarantees. Next use the new data to determine whether spikes are primarily attributable to lock contention, transaction execution or publisher/projection work before changing the algorithm.

## Verified market-lock timing results — 26 November 2026

[Dedicated six-cohort PostgreSQL/Redpanda CI 45882111476](https://github.com/olabs123-hue/TradeLoop/actions/runs/45882111476) passed, including 288/288 fictional fills with complete ledger reconciliation:

| Cohort | Settlement projection p99, ms | Primary advisory-lock acquisition p99, ms | Primary locked execution p99, ms |
|---|---:|---:|---:|
| 4 bots, round 1 | 255.520 | 190.272 | 32.473 |
| 4 bots, round 2 | 40.307 | 474.610 | 24.524 |
| 4 bots, round 3 | 31.313 | 88.627 | 25.333 |
| 8 bots, round 1 | 46.354 | 283.762 | 24.231 |
| 8 bots, round 2 | 38.736 | 152.678 | 26.357 |
| 8 bots, round 3 | 43.653 | 166.791 | 28.072 |

These are **separate per-operation p99 distributions**. Higher lock acquisition times than locked execution suggest market serialization/lock contention is a worthwhile investigation target. They do not prove a direct causal contribution to Kafka projection lag, because the time series cover different operations and requests. All six cohorts used a deliberately single-node synthetic market; total service-level production p99 remains unproven.

The exact production-like transaction ordering is unchanged by this instrumentation. [Integration/fault recovery 45882111498](https://github.com/olabs123-hue/TradeLoop/actions/runs/45882111498), [integrated regression 45882111469](https://github.com/olabs123-hue/TradeLoop/actions/runs/45882111469), and [security gate 45882111475](https://github.com/olabs123-hue/TradeLoop/actions/runs/45882111475) passed.

**Next design task:** before removing global serialization, separate independent market/order sequencing from account funding and per-fill atomic ledger locking; add randomized reference replay and concurrent-balance tests to establish semantic equivalence. No lock removal, new market concurrency, or low-latency guarantee is claimed by this PR.

## Optional reusable PostgreSQL connections (experimental)

The authoritative `PostgresExchange` now accepts an **explicit, caller-owned** `connection_pool`. Without it, all existing endpoints, tests and trading commands retain the original one-connection-per-transaction behavior. The optional path acquires a checked-out connection for each transaction, still obtains `pg_advisory_xact_lock(834729152)` and holds it through the exact same atomic simulated order/ledger commit. Returning a connection to the pool is automatic on success, lock failures and transaction exceptions.

The disposable `tests.pg_bot_latency --pool` mode uses a small, bounded `psycopg_pool.ConnectionPool`, with a separate CI report containing its 4-bot, 32-fill primary/Kafka/projection reconciliation, including actual PostgreSQL connection and lock timings. The six-cohort default benchmark remains unchanged and is still run first. Unit tests check that pool checkouts are returned even if the transaction or market lock fails.

**This is an opt-in performance experiment, not a production connection management change.** One additional CI workload cannot prove a causal or sustained p99 improvement; the two modes are not paired and do not control background load. No general low-latency SLA, horizontal scalability, or production-safe custody is implied. The full trading gateway remains local-only.

## First optional pooled-connection CI acceptance — 26 November 2026

[GitHub Actions run 45882897290](https://github.com/olabs123-hue/TradeLoop/actions/runs/45882897290) passed both the standard six-cohort unpooled benchmark and one explicitly opt-in 4-bot pooled PostgreSQL market experiment. The pooled experiment processed **32 fictional fills**, fully reconciled every PostgreSQL/Kafka projected fill, and produced these one-run measurements:

| Metric | Observed result |
|---|---:|
| Order-return-to-projection p99 | **133.544 ms** |
| PostgreSQL pool checkout/connection p50 | **0.011 ms** |
| PostgreSQL pool checkout/connection p99 | **17.475 ms** |
| PostgreSQL market advisory lock wait p99 | **240.924 ms** |
| PostgreSQL execution under lock p99 | **18.484 ms** |
| Producer batch-flush p99 | **2.737 ms** |

The connection checkout median is small, but advisory-lock contention still dominates some *primary transaction* tails. These metrics are different operation distributions, and market transaction measurements are **not the same** as settlement projection lag. This was a **single pooled workload**, not a controlled matched comparison or sustained performance guarantee. The application integration suite [45882897285](https://github.com/olabs123-hue/TradeLoop/actions/runs/45882897285), crash/replay/ledger integration [45882897324](https://github.com/olabs123-hue/TradeLoop/actions/runs/45882897324) and local security gate [45882897225](https://github.com/olabs123-hue/TradeLoop/actions/runs/45882897225) all passed. The default connection behavior remains unpooled.

## Same-run ABBA pooled versus unpooled comparison

The disposable broker/database workflow now runs an **A–B–B–A** experiment after the normal six-cohort and pooled smoke tests. A uses the default per-transaction PostgreSQL connection. B uses an explicitly caller-owned bounded `psycopg_pool`. Four independent 4-bot cohorts execute 8 fictional fills per bot (128 total). Every run creates unique fictional accounts, waits for all historical Kafka/PG replay to reconcile before timing new orders, and verifies fill/ledger reconciliation afterward. Raw round-level stage p50/p99 values are retained, not just an average.

The ABBA ordering attempts to reduce **linear** runner warmup/order bias. It is not random assignment, does not eliminate CI noise, is not blinded, and is too small to prove statistical significance. The report includes both modes' per-round primary connection p50/p99, advisory-lock wait, locked execution and total transaction times, as well as **separate** end-to-end projected-fill p99 values. It may suggest whether connection reuse reduces connection checkout overhead without implying matching or ledger changes.

One GitHub Actions execution with these four cohorts does **not** prove sustained settlement performance, a causal low-latency speedup, production traffic scale, or a formal SLO. The experiment continues to gate on correctness, not on choosing a winner.

## ABBA comparison — verified 26 November 2026

[GitHub Actions run 45884785740](https://github.com/olabs123-hue/TradeLoop/actions/runs/45884785740) passed the 4-cohort same-run pooled-versus-unpooled experiment. All **128/128 fictional fills reconciled** after clean historical replay before each timed cohort:

| ABBA run | PG mode | End-to-end projected-fill p99 | PostgreSQL connection/checkout p50 |
|---|---|---:|---:|
| 1 | Unpooled | 39.608 ms | 7.630 ms |
| 2 | Pooled | 20.238 ms | 0.009 ms |
| 3 | Pooled | 17.322 ms | 0.010 ms |
| 4 | Unpooled | 36.313 ms | 7.859 ms |

Median of per-run connection/checkout p50: **7.745 ms unpooled versus 0.0095 ms pooled**, a difference of **7.7355 ms** using raw values (stored rounded as **7.736 ms**). The median of per-run settlement p99: **37.961 ms unpooled versus 18.780 ms pooled**. Both pooled settlement values were lower in this one controlled CI execution, **but there were only two short runs per mode**, no random assignment, no replicated hosts and no controlled sustained arrival distribution. This does **not** establish statistically significant improvement, general SLO or production throughput. The single global PostgreSQL advisory lock and exact ledger behavior remain unchanged.

[Integrated application run 45884786074](https://github.com/olabs123-hue/TradeLoop/actions/runs/45884786074) and [deployment security gate 45884785758](https://github.com/olabs123-hue/TradeLoop/actions/runs/45884785758) also passed. Default unpooled trading path remains unchanged.

## Reversed order cross-check: ABBA + BAAB

To challenge the first four-cohort pooling comparison, the recurring synthetic benchmark now executes **two opposite assignment blocks**: unpooled → pooled → pooled → unpooled, then pooled → unpooled → unpooled → pooled. Each of the eight independent fictional-account cohorts runs 4 bots × 8 trades, for **256 new fill observations** once successfully completed, after fully reconciling historical events. Each mode appears four times, distributed across early and late positions. Separate per-block connection checkout differences, settlement p99s and raw per-cohort timings are retained.

The extra reversal mitigates simple time-order bias but remains **one CI runner and one short experiment**, not an independent reproduction, statistically established improvement, sustained load or production latency target. Results must be read *after* the new workflow succeeds and not inferred from the previous four-cohort run.

## Reversed block verification — 26 November 2026

[GitHub Actions run 45885385469](https://github.com/olabs123-hue/TradeLoop/actions/runs/45885385469) passed the **ABBA + reversed BAAB** comparison. All **256/256 fictional fills reconciled** with clean historical baselines. Every cohort had four bots × eight trades, and all eight individual results are retained:

| Run | Mode | Settlement projection p99 | Primary connection/checkout p50 |
|---:|---|---:|---:|
| 1 | Unpooled | 39.132 ms | 7.490 ms |
| 2 | Pooled | 19.467 ms | 0.010 ms |
| 3 | Pooled | 17.713 ms | 0.011 ms |
| 4 | Unpooled | 37.036 ms | 7.756 ms |
| 5 | Pooled | 18.198 ms | 0.010 ms |
| 6 | Unpooled | 45.263 ms | 7.733 ms |
| 7 | Unpooled | 26.532 ms | 7.889 ms |
| 8 | Pooled | 18.737 ms | 0.011 ms |

Across the four samples per mode, the median *per-cohort* settlement p99 was **38.084 ms unpooled** vs **18.468 ms pooled**. The median *per-cohort* connection/checkout p50 was **7.745 ms unpooled** vs **0.011 ms pooled**. Both blocks separately showed lower connection-checkout median with pooling. This is evidence from a single passing synthetic runner, not a rigorous multi-host randomized performance trial; **production SLO and statistical significance are not proven**. Settlement p99s are per-cohort upper-tail statistics, not a single combined 256-fill percentile.

[Integrated application CI 45885385458](https://github.com/olabs123-hue/TradeLoop/actions/runs/45885385458) and [security gate 45885385446](https://github.com/olabs123-hue/TradeLoop/actions/runs/45885385446) passed. No live trading backend was deployed. The default app still uses the unpooled connection path; pooling remains explicitly opt-in.

## Short-duration paced settlement acceptance (new)

The daily disposable PostgreSQL-primary → Kafka → PostgreSQL-projection pipeline now includes six additional **closed-loop paced** experiments: three independent 4-bot cohorts and three independent 8-bot cohorts, each bot submitting twenty fictional fills with target **200 ms per-bot trade-start spacing**. Every timed cohort independently reconciles previous historical events before it starts, and all fills must settle and balance. This adds **720 reconciled fictional fills** when six rounds pass.

Individual end-to-end order-return-to-projection p99 values, the submission-duration observation and all raw run reports are preserved in `benchmark-results/pg-paced-settlement.json`. Each round must meet a plainly labeled **2,500 ms synthetic lab p99 budget** for that workflow to pass, and every cohort must reconcile completely. This is **not an open-loop load generator**; bot execution is sequential and if work exceeds the configured interval the bot falls behind schedule rather than generating external arrivals at a fixed rate. The test is only a few seconds per run, and even multiple passing runs cannot establish multi-hour sustained performance, a statistical service-level objective or a public trading backend.

## First verified paced experiment — 26 November 2026

[Six-cohort GitHub Actions run 45886578654](https://github.com/olabs123-hue/TradeLoop/actions/runs/45886578654) completed successfully with **720/720 synthetic fills fully reconciled** using the default 200 ms per-bot target spacing and 20 trades per bot:

| Bots | Round 1 p99 | Round 2 p99 | Round 3 p99 | Reconciled fills |
|---|---:|---:|---:|---:|
| 4 | 22.960 ms | 19.583 ms | 21.010 ms | 240 |
| 8 | 21.677 ms | 22.997 ms | 23.447 ms | 480 |

All six independently reconciled cohorts passed the **2,500 ms lab-only** per-round p99 gate. The original 288-fill burst acceptance and 256-fill reversed ABBA/BAAB comparison also completed on the same run without accounting failures. [Broker/PG integration 45886578640](https://github.com/olabs123-hue/TradeLoop/actions/runs/45886578640), [full application regression 45886578841](https://github.com/olabs123-hue/TradeLoop/actions/runs/45886578841) and [security 45886578702](https://github.com/olabs123-hue/TradeLoop/actions/runs/45886578702) passed.

Each bot waits until its *own* account setup is finished before beginning its paced trade schedule. This avoids attributing account seeding to the intended order-start interval. Because the next operation cannot be issued until the previous one returns, the test is **closed loop**, short and single host; it is not proof of a sustained fixed external arrival rate, public uptime or production SLO.
