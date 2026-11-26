# PostgreSQL outbox: batched acknowledgement safety

The PostgreSQL-authoritative outbox publisher now queues up to `max_events` events, then waits for **one Kafka producer flush per batch**, instead of flushing after every individual event.

Kafka delivery callbacks record success or failure **for each source event**. The PostgreSQL publisher cursor advances only to the **highest contiguous successfully acknowledged event**. If any record is rejected, times out, or was never queued, the publisher raises an error and leaves that event and every later event eligible for redelivery. Previously acknowledged later events may be redelivered; the independent PostgreSQL projection suppresses duplicate ledger postings using stable event IDs.

Unit tests cover full ACK, failure at the first/middle record, queue exceptions after a successful prefix, and empty batches. The live PostgreSQL/Redpanda integration checks still have to pass before the implementation is accepted.

## Performance and correctness limits

Batching reduces per-event Kafka flush and publisher-cursor database transaction overhead, which may improve throughput or lag for batches under sufficient traffic. **No latency reduction is claimed until a comparable live end-to-end benchmark passes.** Single-key, single-partition event ordering is assumed by the current experimental deployment. This does not establish exactly-once Kafka transport, cross-region recovery, automatic broker failover, or safe real-money operation.

The PostgreSQL primary is still serialized by one global advisory lock. The full trading platform is not approved for public deployment.

## First live comparative evidence (26 November 2026)

[GitHub Actions run 45870375094](https://github.com/olabs123-hue/TradeLoop/actions/runs/45870375094) passed all six repeated synthetic PostgreSQL/Redpanda cohorts after the batched outbox change, with **288/288 fictional fills fully reconciled**:

| Bot cohort | Batched publisher three-run p99 values |
|---|---|
| 4 bots × 8 trades each | 520.624, 3,914.209, 9,917.836 ms |
| 8 bots × 8 trades each | 1,332.280, 1,345.322, 1,704.478 ms |

For comparison, the preceding nonbatched CI run 45869729991 measured 4-bot p99s of 475.072, 902.934 and 7,025.832 ms, and 8-bot p99s of 18,054.759, 1,196.365 and 22,962.617 ms. **These are unpaired, noisy, short CI runs**, with changing event histories and scheduling, and cannot establish a causal or sustained performance gain from batching. In particular, the 4-bot cohort became slower on the later two runs, while 8-bot tails became less variable. Do not claim a universal speedup.

[Full broker/PG integration, crash redelivery and replay run 45870375028](https://github.com/olabs123-hue/TradeLoop/actions/runs/45870375028), integrated tests 45870375029 and the local deployment security gate all passed with batching enabled.

**The real remaining latency bottleneck requires tracing and controlled load shaping before any production p99 target is defensible.**
