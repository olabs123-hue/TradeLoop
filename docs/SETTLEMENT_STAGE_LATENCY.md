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
