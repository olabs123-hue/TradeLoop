# Local monitoring supervision — bounded reliability experiment

TradeLoop's PostgreSQL-primary reconciliation exporter is **loopback-only**.
This is a local diagnostic capability, not an internet monitoring service or production exchange.

## Start the supervised watcher

At the repository root, create a private local directory and start the exporter:

```bash
mkdir -p ./local-watchdog-events
chmod 700 ./local-watchdog-events
python -m exchangeapp.pg_metrics --dsn "$TRADELOOP_PG_DSN" \
  --schema tradeloop_primary_projection --port 9108
```

In another terminal, run the supervisor with absolute paths:

```bash
python -m monitoring.supervised_watchdog \
  --url http://127.0.0.1:9108/metrics \
  --events-path "$(pwd)/local-watchdog-events/alerts.jsonl" \
  --pid-log "$(pwd)/local-watchdog-events/processes.jsonl" \
  --interval 5 --max-crashes 3
```

With `--duration 0` (default), the supervisor keeps running **only while this host process remains alive**. It restarts a crashed child within a finite crash budget and rotates a healthy watcher after its one-hour run. If the crash budget is exceeded, it fails closed.

Two consecutive unhealthy samples fire an alert and two healthy samples resolve it. Each firing/resolution transition is appended to a local mode-0600 JSONL file and fsynced. No email, SMS, webhook or other external notification is sent. An unreachable metrics exporter is unhealthy.

To use `--max-kafka-lag N`, start the exporter with its Kafka bootstrap/group settings so the Kafka committed-offset lag metric is present. Absent required metrics fail closed.

## Verify process restart

```bash
python -m unittest tests.test_supervised_watchdog -v
```

The integration test runs a real local watcher against a closed loopback port, waits for its alert, sends **SIGKILL** to the child, and checks that a new child starts and produces another local alert. It also checks the log's restricted file permissions. GitHub CI independently tests Prometheus/Grafana and the PostgreSQL/Kafka integration path.

## Strict limits

- No OS/host-level service manager, Docker database/broker failover, persistent notification queue, remote delivery, or multi-node HA is installed.
- The supervisor stops if its own process or host stops, or if the crash restart budget is exhausted.
- JSONL is local **alert-event recording**, not proof an operator received a notification.
- No 24/7 uptime, production SLA or publicly exposed trade service is established.
- All trading data is fictional. Keep the exporter and demo loopback-only.
