# TradeLoop — consumer and PostgreSQL restart chaos matrix (disposable CI)

This folder contains **additional optional fault experiments**. All simulated funds are fictional. Both scripts refuse to run without `TRADELOOP_DISPOSABLE_INTEGRATION=1`; PostgreSQL container-stop testing additionally requires the known localhost 5433 DSN.

## Kafka consumer death after database commit

`python -m tests.pg_consumer_crash run` creates a synthetic fill, publishes committed events to Kafka, and launches a separate consumer process. The child applies events in a separate PostgreSQL projection schema, then intentionally **SIGKILLs itself after applying a designated fill and before acknowledging its Kafka offset**.

The parent restarts the *same consumer group*, requires the committed fill event to be redelivered, verifies the projection's duplicate handler skips the second write, checks exactly four ledger entries, and reconciles all event IDs, balances, and fills against the PostgreSQL primary. It records time from the killed process to successful verification.

A single CI run is not a production recovery objective. Redelivery may be delayed until Kafka's consumer group session timeout; this is expected under a killed member and is not full high availability.

## PostgreSQL container stop and restart

`python -m tests.pg_container_restart` runs three controlled single-container PostgreSQL stop/restart cycles. It verifies that the database is unavailable after shutdown, then that previously *committed* fictional trades and their accounting state survive startup. A final deterministic command-replay audit must pass.

The timing metric includes intentional stop/start time and subsequent verification, **not** production RTO or an automatic failover SLA. This test does not kill the DB mid-COMMIT; separate experiments already kill the PostgreSQL client **before** commit and verify rollback, and `docs/RELEASE_READINESS.md` separately documents guarded lab standby promotion.

## Reproducibility

These steps are appended to `.github/workflows/integration.yml` after the existing broker-restart, concurrent-bot and client-process SIGKILL tests. Raw JSON reports are uploaded as CI artifacts when the corresponding commands succeed.

**Not proved:** no lost data after power failure, zero-downtime failover, production tenant isolation, network partitions, real brokerage custody, public deployment safety or consistent recovery time across hosts.

## PostgreSQL server killed with an uncommitted fill

`python -m tests.pg_midtx_server_kill` is an **additional disposable-only** experiment. It creates a fictional resting seller, then uses an instrumented test child to pause an authoritative `PostgresExchange.place` transaction *after* `settle` inserts the fill, ledger postings and outbox event but **before the surrounding transaction commits**. After the child prints a precommit marker, the parent sends Docker **SIGKILL to the PostgreSQL server container**. On restart, the independent transaction and all its writes must be absent; a retry with the identical request key must settle exactly one fill. Independent ledger invariants and deterministic command replay must still pass.

The exported JSON measures kill-to-verified-preserved-state and reports strict scope. This is a real PostgreSQL process-level kill with one in-flight simulated write, but **not** a physical power-loss, fsync storage, WAL archive/PITR, distributed lock, network partition or multi-node automatic failover test. Never translate the timing to production RTO.
