# TradeLoop design notes — milestone 1

## Scope

This is a **simulation**. It has no real money, exchange connectivity, accounts or live broker. The completed TradeLoop will connect a React order form, risk gateway, matching engine, durable order/fill event log, idempotent ledger, position projector, and realtime UI.

## Matching rules implemented

- Each order receives a unique, positive integer ID; rejected IDs are not reserved.
- Prices are **positive integer ticks**; volumes are **positive integer units** (no floating-point accounting).
- Bids sort by highest price then oldest arrival; asks by lowest price then oldest arrival.
- A limit buy matches asks at or below its price; a limit sell matches bids at or above its price.
- Executions occur at the resting **maker's** price, and may be partial.
- Unfilled **limit** quantity rests GTC; unfilled **market** quantity is canceled IOC.
- Cancellation only removes an existing resting order; the same order ID cannot be reused afterward.
- Trades have monotonically increasing IDs **within this engine process**.

## Known limitations

1. The matching engine is **in-memory only**; process restart loses its state. It is not crash-safe yet.
2. No durable admission, order journal, authorization, account owner, risk reservations, market-wide sequence IDs, fees, self-trade prevention, or settlement.
3. No heap-free critical path guarantee. Standard-library containers may allocate.
4. CLI benchmark measures only submit(), not a complete trading path.
5. One engine instance is single-threaded; gateway will serialize commands per symbol.
6. No future cash/notional arithmetic implemented.

## System integrity design before integration

- **Pre-trade reservation:** buy orders reserve worst-case cash and fees; sell orders reserve inventory. Concurrent orders must not overspend.
- **Command durability:** persist accepted order commands before matching or use a replayable command log partitioned by symbol. Publishing fills alone is insufficient to reconstruct open orders.
- **Output durability:** matching output must be journaled or atomically coordinated with replayable state. Add producer idempotency and sequence fencing.
- **Exactly-once effects:** in one DB transaction, enforce unique fill ID, balanced ledger lines, and updated projections. Commit Kafka offsets after DB commit; Kafka can redeliver.
- **Replay:** immutable, versioned input commands, deterministic ordering and fixed integer arithmetic. Hash canonical sorted state and compare multiple fresh rebuilds.
- **Chaos:** kill engine, consumer, producer and database at commit boundaries; verify recovered fills, balances and downtime.
- **Isolation:** balanced aggregate postings alone do not establish correct account limits or balances.

## Roadmap

1. Standalone C++17 matching engine, independent reference oracle, tests and engine-only benchmark.
2. Durable order-command journal and deterministic matcher replay.
3. Kafka events, FastAPI gateway and pre-trade risk reservations.
4. PostgreSQL settlement with idempotent ledger postings and invariant checks.
5. Positions, P&L and WebSocket updates.
6. React terminal, simulated trading accounts.
7. Fault-injection tests, replay state hashes, observability and load generator.

Do not claim end-to-end latency, no-allocation matching, exactly-once Kafka delivery or zero ledger imbalance until measured and verified.
