# Persistent matcher mirror (experimental)

The default TradeLoop SQLite and PostgreSQL trading flows **remain unchanged** and transaction-safe. For research into a long-running C++ matching worker, `exchangeapp.matcher_mirror.CommittedMatcherMirror` starts one `matching_session --interactive` subprocess and feeds it only commands visible **after the authoritative SQLite database commits**.

- Processes newly committed commands without restarting/replaying the entire history on every sync.
- Detects worker process death and rebuilds from the committed command journal.
- Detects changed historical records (for example, a restored database) and rebuilds the mirror.
- Uses explicit per-request line flushing and a response timeout.
- Validates matching outcomes against the canonical batch replay after place, match, cancellation, rollback and worker kill.

This is deliberately a **read-only observer**. It never submits orders or posts fills, and it is not connected to the live API. A persistent matcher may be ahead of a transaction that rolls back if allowed to execute uncommitted commands; connecting it safely will require commit fencing, recovery sequencing and a revised transactional workflow. The mirror only supports the SQLite command journal, not the PostgreSQL-primary mode.

Run the tests after building the C++ binaries: `python -m pytest tests/test_matcher_mirror.py -q`. Do not claim full-platform throughput or production HA gains from this experiment.

## Verified baseline and performance

The mirror is covered by `tests/test_matcher_mirror.py` for deterministic order/cancel parity, rollback omission, killed-worker recovery and rebuilt history. The [paired benchmark workflow](https://github.com/olabs123-hue/TradeLoop/actions/runs/45848906758) checks all last-command outcomes against fresh-process replay and stores results as a machine-readable artifact. On 120 commands, the median total was **30.717 ms** for the long-running mirror and **141.721 ms** for the repeated fresh processes (**4.614x**) across 3 independent trials. Both versions match results exactly.

Do not put this figure on a project summary as order-processing throughput, Kafka end-to-end latency, or PostgreSQL settlement speed. The mirror is intentionally disconnected from production order admission and settlement.
