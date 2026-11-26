# Recurring reliability acceptance — CI laboratory scope

This project contains **simulated trades only**. Requirements 3, 4 and 6 are measured by reproducible disposable CI jobs, not an internet-facing trading backend.

## Requirement 3: settlement effects and measured latency

The existing 4-bot and 8-bot benchmark runs **three independent rounds each**, reconciles every PostgreSQL primary account/fill/ledger against the Kafka projection and separates pre-run historical replay. `tools.settlement_lab_acceptance` now requires exactly six complete unmodified rounds (288 fills total), no clamped negative timings, a fully reconciled prior-history baseline, and truthful per-round p99 values. A **2,500 ms experimental p99 budget** is explicitly checked for every round and failures make the CI gate red. This is an internal synthetic target, not a customer or production service-level objective.

## Requirement 4: crash and recoverability verification

`tools.chaos_lab_acceptance` accepts only the already-verified eight-event fault matrix: three precommit child SIGKILLs, one Kafka consumer SIGKILL between committed PG projection and Kafka offset ACK, one PostgreSQL server SIGKILL midtransaction, and three controlled database restarts. It checks **separate** lab verification budgets of 5 seconds for post-kill client audits, 20 seconds for consumer redelivery/reconciliation, and 30 seconds for each PostgreSQL rollback or controlled restart. Every mode must retain every trial. The clocks have **different start/end definitions**; the test does not imply a uniform RTO or automatic high availability. Integrity is always checked before timing verdicts.

Requirement 5's 25 verified deterministic committed-event reconstructions and matching state hashes continue to run in the main integration workflow.

## Requirement 6: recurring monitoring checks

The previously verified real local Prometheus/Grafana Docker stack, alert rule unit tests, reconciliation exporter scrapes and fail-closed accounting checks are retained. New GitHub Actions schedules (UTC) trigger these independent jobs:

| Job | Schedule | What it tests |
|---|---|---|
| `observability.yml` | Every 6 hours, at minute 15 | Real local demo + Prometheus/Grafana stack and alert behavior |
| `integration.yml` | Daily 03:00 UTC | PostgreSQL/Redpanda integration, 25 deterministic replays, eight faults and per-mode lab recovery budget |
| `settlement-repeatability.yml` | Daily 03:30 UTC | Six repeated bot cohorts, idempotent ledger reconciliation and experimental p99 gate |

GitHub schedules can be delayed, disabled or skipped by the platform; failed jobs need a maintainer to review the run. **Scheduled CI is not continuous 24/7 hosted monitoring or automatic production paging.** The full trading API, broker and database remain local-only. The read-only portfolio preview is a distinct static Render service and is not evidence of backend uptime.

## Why scope matters

These additional gates are designed to detect regressions and make missed objectives visible, rather than changing test thresholds until the run becomes green. Even a passing scheduled pipeline does not demonstrate sustained production latency, a formal RTO/RPO, real-trading compliance, multi-node failover or always-on public monitoring. Do not use these numbers outside their CI laboratory qualifiers in a CV.
