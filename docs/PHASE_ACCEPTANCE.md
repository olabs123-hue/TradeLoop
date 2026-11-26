# TradeLoop — six-phase engineering acceptance record (2026-11-26)

**Project boundary:** fictional-money engineering simulator. No public deployment, financial custody, or regulated trading claims. This document distinguishes an implemented component from a verifiable, production-scale achievement.

| Phase | Components built or extended | Verification | Outstanding work before target CV wording |
|---|---|---|---|
| 1. C++ matching | Original price-time engine; opt-in capacity reservation, reused trade buffers, FIFO node recycling; separate bounded preallocated engine with indexed cancellation | C++ reference tests + allocation profiles; successful experimental CI run [45857725538](https://github.com/olabs123-hue/TradeLoop/actions/runs/45857725538) | Fast indexed price-level matching at larger book sizes, sustained benchmark distributions, repeatable latency measurements and zero-allocation guarantee for a representative **production-like** critical path |
| 2. Kafka / PG settlement | PG-authoritative experimental simulation, committed outbox, at-least-once Kafka publication, idempotent PG projection and reconciliation checker | Live Kafka/PG test [45858207671](https://github.com/olabs123-hue/TradeLoop/actions/runs/45858207671) | Independently measured settlement lag p99 under specified bot concurrency; sustained load, per-user security and complete fault tolerance |
| 3. Chaos | Local parent/worker precommit SIGKILL, PG-primary SIGKILL, broker outage/restart and separate guarded PG promotion lab | Existing dedicated CI drills plus live integration (see docs/RELEASE_READINESS.md) | Repeated runs with a standardized failure matrix, workload active during all faults, recovery latency in seconds, disk/power/network partition exercises, documented RTO/RPO |
| 4. Event replay | Primary command replay audit; idempotent Kafka-fed projected ledger; new independent committed-event reducer for canonical accounts/orders/fills/ledger | Pure and live tests added (new event-reducer exact hash CI verification pending) | Full replay from retained Kafka records in a fresh environment, independent crash/recovery trials and repeated full-hash equivalence results |
| 5. Invariants | Exact four-posting checks, account conservation, reservation audit, missing/duplicate event reconciliation and mismatch detection | SQLite/PG tests; new PG comparison passes integration | Continuous operational alert rules, repeated detection/recovery experiments and independent accounting/security review |
| 6. Observability and release | Existing REST histograms and Grafana local dashboard; new loopback-only PG reconciliation exporter and example dashboard | Exporter unit tests added; integration and release checks | Kafka consumer offset/age lag metrics, trace IDs, secure dashboards, alerting, hosted read-only release candidate, deployment review |

## What a CI pass **does not** establish

- An isolated 0-allocation test only covers the measured call path and intercepted allocation functions; it does not prove the broader default engine or whole-platform order path has zero allocations.
- Engine p99 in microseconds must not be presented as full FastAPI, Kafka or PostgreSQL latency.
- Exactly-once **effects** in a deduplicated PostgreSQL projection are not exactly-once Kafka transport and do not prove real-money settlement safety.
- A process-kill test without time measurement does not justify a numeric recovery-time claim.
- Rebuilding ledger and accounts in a PostgreSQL projection is not equivalent to recreating a complete independent production cluster.
- Public internet deployment remains disallowed by the current release gate.

## Useful commands

```bash
# Build and test the C++ matcher and bounded experiments
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel 2
ctest --test-dir build --output-on-failure

# Local synthetic engine profiling (not end-to-end)
./build/engine_profile --orders 100000 --seed 4321
./build/bounded_mixed_profile

# Integration tests require the explicitly disposable PostgreSQL/Redpanda CI stack.
# Once Kafka is fully caught up and trade processing is quiescent:
TRADELOOP_PG_DSN='<local PG DSN>' python -m exchangeapp.pg_reconcile
# Optional host-native, loopback-only metrics endpoint:
TRADELOOP_PG_DSN='<local PG DSN>' python -m exchangeapp.pg_metrics --port 9108
```

The example Grafana JSON is at `monitoring/tradeloop-pg-reconciliation-dashboard.json` and a **host-native** Prometheus scrape example at `monitoring/prometheus-reconcile-host.yml`. The existing Docker Prometheus cannot scrape the host's loopback endpoint by default; do not assume this configuration is deployed or publicly accessible.

**CV acceptance rule:** Replace each `[X]` only with a numerical result backed by a passing, repeatable benchmark and a clear description of what was measured. Do not add the proposed Render URL until a deployment genuinely exists and is security-approved.
