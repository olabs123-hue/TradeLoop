# TradeLoop — six-phase engineering acceptance record (2026-11-26)

**Project boundary:** fictional-money engineering simulator. No public deployment, financial custody, or regulated trading claims. This document distinguishes an implemented component from a verifiable, production-scale achievement.

| Phase | Components built or extended | Verification | Outstanding work before target project summary wording |
|---|---|---|---|
| 1. C++ matching | Original price-time engine; opt-in capacity reservation, reused trade buffers, FIFO node recycling; separate bounded preallocated engine with indexed cancellation | C++ reference tests + allocation profiles; successful experimental CI run [45857725538](https://github.com/olabs123-hue/TradeLoop/actions/runs/45857725538) | Fixed-grid price-indexed prototype now exists and passes narrow tests; larger/adversarial order books, sustained p99, and a general production-like allocation guarantee remain unverified |
| 2. Kafka / PG settlement | PG-authoritative experimental simulation, committed outbox, at-least-once Kafka publication, idempotent PG projection and reconciliation checker | Live Kafka/PG test [45858207671](https://github.com/olabs123-hue/TradeLoop/actions/runs/45858207671) | A 4-bot × 8-trade short-lived lag benchmark now exists; measurements vary across CI runs, so sustained p99/SLO, per-user security and complete fault tolerance remain unverified |
| 3. Chaos | Local parent/worker precommit SIGKILL, PG-primary SIGKILL, broker outage/restart and separate guarded PG promotion lab | Existing dedicated CI drills plus live integration (see docs/RELEASE_READINESS.md) | Three additional precommit client-process SIGKILL checks now pass; workload active throughout all faults, recovery RTO, disk/power/network partitions and documented RTO/RPO remain outstanding |
| 4. Event replay | Primary command replay audit; idempotent Kafka-fed projected ledger; new independent committed-event reducer for canonical accounts/orders/fills/ledger | New independent event-reducer exact state hashes are verified in unit and live integration CI | Full replay from retained Kafka records in a fresh environment, independent crash/recovery trials and repeated full-hash equivalence results |
| 5. Invariants | Exact four-posting checks, account conservation, reservation audit, missing/duplicate event reconciliation and mismatch detection | SQLite/PG tests; new PG comparison passes integration | Opt-in alert rules added; hosted/sustained alert behavior, detection/repair experiments and independent accounting/security review still outstanding |
| 6. Observability and release | Existing REST histograms and Grafana local dashboard; new loopback-only PG reconciliation exporter and example dashboard | Exporter unit tests added; integration and release checks | Optional committed-offset lag gauge and local alert rules added; Kafka event-age lag, trace IDs, deployed secure dashboards, hosted read-only release candidate and independent deployment review outstanding |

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

**project summary acceptance rule:** Replace each `[X]` only with a numerical result backed by a passing, repeatable benchmark and a clear description of what was measured. Do not add the proposed Render URL until a deployment genuinely exists and is security-approved.

## Additional CI evidence

- [Experimental price-indexed C++ matcher: 5/5 tests passed](https://github.com/olabs123-hue/TradeLoop/actions/runs/45859383584), including 20,000 indexed submissions, 5,000 indexed cancellations, 10,000 fills and zero intercepted new/new[] calls in the restricted workload (submit p99 0.050 µs, cancel p99 0.031 µs).
- [Real broker restart, 4-bot projection benchmark and 3-client-kill matrix](https://github.com/olabs123-hue/TradeLoop/actions/runs/45859101005): broker restarted and reconciled, synthetic projection caught up, no partial ledger mutations after 3 SIGKILLs. The bot p99 from this run was ~7,998 ms: **do not** imply a stable low-latency SLO from a small variable CI test.
- Optional Kafka committed-offset lag gauge is distinct from outbox backlog and measured event age. The exporter is local-only and not deployed.

## Additional fault evidence — verified disposable integration

[GitHub Actions run 45860389108](https://github.com/olabs123-hue/TradeLoop/actions/runs/45860389108) passed the extra controlled fault drills:

- **Consumer crash:** Actual SIGKILL of the Kafka consumer after a PostgreSQL projected fill had committed but before Kafka offset acknowledgement; the identical consumer group redelivered the target fill and the idempotent projector skipped the second ledger write. Exactly four postings remained and the PostgreSQL primary/projection reconciliation passed. The post-kill verification interval was **5.980 s**, including group rebalance and checks. It is **not** production RTO.
- **Database stop/restart:** Three intentionally stopped and restarted PostgreSQL container cycles, with preserved committed state hashes, balanced ledgers and deterministic replay. Stop-to-verified-restoration times were **0.931 s**, **0.878 s**, **0.876 s** in this one disposable CI runner. No in-progress PostgreSQL COMMIT was killed, and there was no automatic leader promotion.
- **Other existing drills:** Primary client SIGKILL-before-commit rollback, single-broker outage/restart, separate guarded standby-promotion lab and event replay remain independently documented. These tests do not establish a full production failure matrix or a general recovery SLA.

The extra scripts and exact limitations are in [CHAOS_MATRIX.md](CHAOS_MATRIX.md). All public-internet and real-money restrictions remain unchanged.
