# TradeLoop — design and correctness boundaries

## Implemented matching rules
- Unique positive order IDs, positive limit-order price ticks, positive integer quantities.
- Highest bid / lowest ask first, FIFO within price, trades at resting maker price.
- Limit remainder rests GTC; market remainder is canceled IOC.
- Cancellations remove resting orders, and order IDs are never reused within a journal replay.

## Durable local journal (milestone 2)
- Single process holds a POSIX \`flock\` on the journal.
- Journal stores each order/cancel request as a strictly ordered, versioned TL1 text record with CRC32 checksum.
- The process **fsyncs** the complete record before applying the command in memory.
- Crash after sync but before apply is recovered by replay. Crash before acknowledgement may cause the same command to be replayed; callers must use stable IDs and idempotent retries.
- Recovery validates the full log sequence, checksum, types and numeric fields. Only a final incomplete line is truncated. Corrupt complete lines fail closed.
- Deterministic replay computes a non-cryptographic FNV-1a digest from command inputs, outcomes, trade IDs and full aggregated book levels. Tests compare 10 independent rebuilds of 2,000 seeded commands.
- No actual process kills, power-loss simulations or multi-node failover have yet been measured. The test simulates the crash window by journaling without applying.

## Unimplemented risks
- Parent directory metadata fsync after first creation, snapshots and compaction, disk quota protections, malicious corruption detection and multi-process replication.
- Matcher cannot yet guarantee no allocations, and order/position ownership and pre-trade collateral reservation do not exist.
- No Kafka transactional outbox, settlement or P&L. Balanced accounting cannot be claimed yet.
- No authenticated gateway, websocket UI, Prometheus or Grafana.
- No end-to-end performance metrics; current benchmark measures matcher.submit only.

## Milestone 3A: journal → deterministic event exporter → Kafka bridge

The C++ \`journal_events\` program obtains the journal's single-writer lock, replays commands through a fresh engine, and emits versioned JSONL events. \`command:<seq>\` identifies a persisted command and \`fill:<seq>:<index>\` identifies the fill index produced by that command; stable IDs allow a consumer to deduplicate repeated publishing. All events currently share one fixed Kafka partition key \`SIM-USD\`. The Python publisher uses Kafka idempotent-producer settings and waits for delivery callbacks. On publisher restart the entire journal is published again, which is *at-least-once publication* from a single journal lifetime. Producer idempotency alone does not deduplicate two independent playback sessions.

The SQLite demo consumer stores events under a unique event ID and commits its transaction **before** committing Kafka offsets. Replayed identical messages have no additional database effect. A duplicate ID with a different canonical payload fails closed. The inbox is **not** a settlement ledger and is not a production consumer. The local Docker broker, multi-process crash recovery, PostgreSQL, and end-to-end performance remain untested in CI.

The next design step is to establish stable symbol/account identity, an authenticated and risk-limited command gateway, and a durable producer watermark/outbox. A correct cash/inventory reservation model and ledger posting transaction must precede any claim about 'no money created or lost'.

**Claim discipline:** “local durable command journal and deterministic replay” is justified by current tests. “Exactly-once settlement,” “no lost trades,” and “zero ledger imbalance under crashes” are not yet justified.
