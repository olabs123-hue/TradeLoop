# PostgreSQL outbox: batched acknowledgement safety

The PostgreSQL-authoritative outbox publisher now queues up to `max_events` events, then waits for **one Kafka producer flush per batch**, instead of flushing after every individual event.

Kafka delivery callbacks record success or failure **for each source event**. The PostgreSQL publisher cursor advances only to the **highest contiguous successfully acknowledged event**. If any record is rejected, times out, or was never queued, the publisher raises an error and leaves that event and every later event eligible for redelivery. Previously acknowledged later events may be redelivered; the independent PostgreSQL projection suppresses duplicate ledger postings using stable event IDs.

Unit tests cover full ACK, failure at the first/middle record, queue exceptions after a successful prefix, and empty batches. The live PostgreSQL/Redpanda integration checks still have to pass before the implementation is accepted.

## Performance and correctness limits

Batching reduces per-event Kafka flush and publisher-cursor database transaction overhead, which may improve throughput or lag for batches under sufficient traffic. **No latency reduction is claimed until a comparable live end-to-end benchmark passes.** Single-key, single-partition event ordering is assumed by the current experimental deployment. This does not establish exactly-once Kafka transport, cross-region recovery, automatic broker failover, or safe real-money operation.

The PostgreSQL primary is still serialized by one global advisory lock. The full trading platform is not approved for public deployment.
