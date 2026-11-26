# Transaction-fenced local C++ matcher — experimental opt-in

The opt-in `FencedSQLiteExchange` keeps a **private** C++17 matching process running while the original authoritative SQLite `BEGIN IMMEDIATE` write transaction serializes order admission and simulated settlement. For each order it verifies that the warm worker matches the committed command prefix, applies only one speculative command, and commits the matching result, balanced ledger entries and outbox atomically in SQLite. **If any operation fails or commit fails, the warm process is killed and the next transaction rebuilds from committed commands.**

This makes an in-process, single-host optimization possible *without allowing a stale speculative book to continue after rollback*. Other application processes are serialized through the SQLite file lock and synchronize their separate warm workers before matching. Tests compare exact canonical state hashes, assert no double settlement under concurrent writers, check cancellation, worker SIGKILL, precommit process SIGKILL, rollback recovery and the full local HTTP/API flow.

The **default SQLite Exchange and PostgreSQL primary modes are unchanged**. This is an educational local-only experiment; there is no external lease service, distributed fencing, remote C++ matcher, automatic multi-host failover or production security guarantee.

Run locally with:

```bash
docker compose -f compose.demo.yml -f compose.fenced.yml up --build -d fenced-demo
# http://127.0.0.1:8012
```

This service uses its own local Docker volume, so it won't modify your default demo's SQLite database. It is **fictional-money only** and must never be exposed publicly.

For tests, build `matching_session`, then run `python -m pytest tests/test_fenced_sqlite.py -q`. The PostgreSQL-primary mode continues to use the original transaction-local replay strategy.

**Known limits:** The matcher is an in-memory child process with no authentication. It is not a separate durable microservice. Changes after a commit made by other processes are detected by committed-history prefix comparison. A previous worker might temporarily hold speculative state inside an in-progress SQLite transaction, but that state is private and cannot settle anything outside that transaction. If the parent process terminates abnormally, a new parent reconstructs state from the database. The system still needs proper platform security and sustained load measurements.

## Paired local settlement evidence

GitHub Actions [45850164651](https://github.com/olabs123-hue/TradeLoop/actions/runs/45850164651) measured 40 fictional trades across 3 paired trials: **254.048 ms median** with the original replay-per-request matcher and **149.115 ms** for the opt-in warm mode (**1.704× ratio**). All accounting, final hashes and deterministic replay results matched. This is not a broker/PG/network throughput benchmark or a distributed transaction guarantee.
