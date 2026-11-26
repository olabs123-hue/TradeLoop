# Persistent matcher mirror (experimental)

The default TradeLoop SQLite and PostgreSQL trading flows **remain unchanged** and transaction-safe. For research into a long-running C++ matching worker, `exchangeapp.matcher_mirror.CommittedMatcherMirror` starts one `matching_session --interactive` subprocess and feeds it only commands visible **after the authoritative SQLite database commits**.

- Processes newly committed commands without restarting/replaying the entire history on every sync.
- Detects worker process death and rebuilds from the committed command journal.
- Detects changed historical records (for example, a restored database) and rebuilds the mirror.
- Uses explicit per-request line flushing and a response timeout.
- Validates matching outcomes against the canonical batch replay after place, match, cancellation, rollback and worker kill.

This is deliberately a **read-only observer**. It never submits orders or posts fills, and it is not connected to the live API. A persistent matcher may be ahead of a transaction that rolls back if allowed to execute uncommitted commands; connecting it safely will require commit fencing, recovery sequencing and a revised transactional workflow. The mirror only supports the SQLite command journal, not the PostgreSQL-primary mode.

Run the tests after building the C++ binaries: `python -m pytest tests/test_matcher_mirror.py -q`. Do not claim full-platform throughput or production HA gains from this experiment.
