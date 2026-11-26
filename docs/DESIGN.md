# TradeLoop — design and correctness boundaries

## Implemented matching rules
- Unique positive order IDs, positive limit-order price ticks, positive integer quantities.
- Highest bid / lowest ask first, FIFO within price, trades at resting maker price.
- Limit remainder rests GTC; market remainder is canceled IOC.
- Cancellations remove resting orders, and order IDs are never reused within a journal replay.

## Durable local journal (milestone 2)
- Single process holds a POSIX `flock` on the journal.
- Journal stores each order/cancel request as a strictly ordered, versioned TL1 text record with CRC32 checksum.
- The process **fsyncs** the complete record before applying the command in memory.
- Crash after sync but before apply is recovered by replay. Crash before acknowledgement may cause the same command to be replayed; callers must use stable IDs and idempotent retries.
- Recovery validates the full log sequence, checksum, types and numeric fields. Only a final incomplete line is truncated. Corrupt complete lines fail closed.
- Deterministic replay computes a non-cryptographic FNV-1a digest from command inputs, outcomes, trade IDs and full aggregated book levels. Tests compare 10 independent rebuilds of 2,000 seeded commands.
- No actual process kills, power-loss simulations or multi-node failover have yet been measured. The test simulates the crash window by journaling without applying.

## Unimplemented risks
- Parent directory metadata fsync after first creation, snapshots and compaction, disk quota protections, malicious corruption detection and multi-process replication.
- Matcher cannot yet guarantee no allocations, and order/position ownership and pre-trade collateral reservation do not exist.
- No Kafka, transactional outbox, settlement or P&L. Balanced accounting cannot be claimed yet.
- No authenticated gateway, websocket UI, Prometheus or Grafana.
- No end-to-end performance metrics; current benchmark measures matcher.submit only.

## Next
1. Define a durable outbox / publication idempotency boundary and per-symbol sequence.
2. Integrate Kafka producer/consumer with verified ordering and after-persistence offset management.
3. Implement account ownership, cash/inventory reservation, PostgreSQL ledger and replay reconciler.
4. Add UI, chaos harness and reproducible end-to-end measurements.

**Claim discipline:** “local durable command journal and deterministic replay” is justified by current tests. “Exactly-once settlement,” “no lost trades,” and “zero ledger imbalance under crashes” are not yet justified.
