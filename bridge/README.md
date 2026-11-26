# Milestone 3A — Kafka journal-event bridge (development prototype)

The **local command journal is authoritative**. The \`journal_events\` C++ process validates and replays it through the C++ engine, emitting deterministic JSONL \`OrderProcessed\`, \`OrderCanceled\`, and \`Fill\` events. The Python publisher sends the events to a Kafka-compatible broker using a single partition key, with delivery acknowledgments and idempotent-producer configuration. Since the publisher can replay the entire journal, it has **at-least-once publication effects** and downstream consumers **must** deduplicate \`event_id\`.

The SQLite inbox consumer is a *demonstration* of a unique-key, commit-before-Kafka-offset approach. It is NOT a settlement ledger, Kafka transaction coordinator, production consumer, account risk service, or a guarantee of no missing trades.

## Local run (requires Docker and Python)

\`\`\`bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel
ctest --test-dir build --output-on-failure
python3 -m unittest discover -s tests -p 'test_*.py' -v
./build/journal_demo /tmp/tradeloop-broker-demo.journal
./build/journal_events /tmp/tradeloop-broker-demo.journal
python3 -m bridge.publish --journal /tmp/tradeloop-broker-demo.journal --dry-run

docker compose -f compose.kafka.yml up -d
# Create the single-partition topic (or verify it exists):
docker compose -f compose.kafka.yml exec redpanda rpk topic create tradeloop.events.v1 -p 1 -r 1
python3 -m venv .venv && . .venv/bin/activate
pip install -r bridge/requirements.txt
python -m bridge.publish --journal /tmp/tradeloop-broker-demo.journal
python -m bridge.consume --db /tmp/tradeloop-demo-inbox.sqlite3
\`\`\`

Re-run the publisher in another terminal. The topic will contain replayed messages. The SQLite inbox stores only **one record per stable \`event_id\`** even if Kafka redelivers messages; it rejects conflicting bodies with the same ID. For this prototype all records use one \`SIM-USD\` Kafka partition key, preserving their export order within a single publisher run.

## Correctness boundaries

- The journal export is a **snapshot**, not a tailing process. New commands require re-export and re-publish. Asynchronous live gateway matching is not implemented.
- The C++ journal is single-writer locked. Do not run a writer alongside an exporter; its lock fails closed.
- The publisher **does not** coordinate Kafka and journal writes atomically. On restart it republishes all messages; database consumers deduplicate using event IDs.
- The SQLite inbox is not the double-entry ledger, and nothing here proves financial balance or exactly-once trade settlement.
- The broker is a single-node development container. No production replication, TLS, authentication, high availability or disaster recovery.
- Consumer group offsets and inbox writes are separate commits; replay after database commit is safe because of the unique ID and canonical payload check.
- Event IDs are \`command:<seq>\` or \`fill:<seq>:<index>\`. They are unique **only within one journal lifetime**. Reinitializing the journal with the same name would reuse IDs. Multi-account/multi-symbol support requires durable global stream IDs.
- CI runs mock delivery, exporter replay and idempotent-inbox tests **without a running Kafka broker**. Run the documented Docker smoke test separately before claiming live Kafka integration.
