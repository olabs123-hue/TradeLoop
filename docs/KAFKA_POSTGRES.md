# Kafka / PostgreSQL integration (optional development stack)

The integrated Exchange API settles trades atomically in SQLite and appends events to an outbox in the same transaction. `exchangeapp.outbox` publishes committed events to Redpanda/Kafka with stable IDs and waits for acknowledgments. `bridge.pg_projection` consumes that topic and applies **idempotent PostgreSQL ledger/account projections**, then commits consumer offsets. This gives a verified eventual-consistency path when run with an actual broker.

**Important:** PostgreSQL is currently a **secondary event-driven projection**, not the authoritative settlement database. We therefore do *not* claim Kafka-based settlement or production exactly-once delivery.

Run locally (requires Docker):

```bash
docker compose -f compose.full.yml up --build -d
# React terminal / API: http://127.0.0.1:8000
# PostgreSQL projection: localhost:5433
# Redpanda Kafka: localhost:9092
```

Exercise a trade in the UI. Then verify the projection (all fictional balances):

```bash
docker compose -f compose.full.yml exec postgres psql -U tradeloop -d tradeloop -c 'SELECT * FROM projected_accounts;'
docker compose -f compose.full.yml exec postgres psql -U tradeloop -d tradeloop -c 'SELECT COUNT(*) FROM processed_events;'
docker compose -f compose.full.yml exec postgres psql -U tradeloop -d tradeloop -c 'SELECT asset,SUM(delta) FROM projected_ledger GROUP BY asset;'
```

Failure boundaries:

- Broker/publisher unavailable: SQLite settlement succeeds; outbox stays pending and retries, so the projection is temporarily behind.
- Consumer dies after PostgreSQL commit before offset commit: Kafka redelivers; unique `stable_id` skips duplicate effects.
- Corrupt or out-of-order fill: consumer rejects without committing Kafka offset; manual intervention is required.
- Changing the DB cursor to skip events or using separate Kafka partitions removes ordering guarantees. Single instrument `SIM-USD` uses one key in one partition.
- This is not HA, encrypted multi-tenant trading, or an independently audited payments ledger.
