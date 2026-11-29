# Local observability stack — actual service acceptance

This optional test uses the real fictional TradeLoop demo API, Prometheus and Grafana in Docker Compose. It is **not a public internet deployment** and must not be used as a real-money trading/settlement monitoring claim.

## Start locally

```bash
docker compose -f compose.full.yml -f compose.observability.yml up -d --build demo prometheus grafana
python -m tests.observability_stack_live
docker compose -f compose.full.yml -f compose.observability.yml down -v
```

The working dashboard is available only on the host at `http://127.0.0.1:3000` while local containers are running. Prometheus is at `http://127.0.0.1:9091`. The disposable Grafana fixture has a hard-coded development-only administrator password—**never expose the container on any public interface**. Use a separate, secret-managed, authenticated installation for production.

## CI acceptance

`.github/workflows/observability.yml` checks that the demo, Prometheus and Grafana port mappings bind only to `127.0.0.1`, builds and starts the real containers, waits for a successful `up{job="tradeloop-demo"} == 1` scrape, queries the Grafana API for the provisioned `tradeloop-demo` dashboard and its five expected panels, and checks that the real demo exposes order request latency histogram, settled-fill counters, resting-order gauge and outbox gauge. The workflow uploads a JSON evidence artifact and tears down the stack.

The existing `tests/pg_metrics_live.py` separately verifies the PostgreSQL reconciliation exporter in live integration CI, including repeated scrapes, no missing fills/ledger imbalances, and 503/up-zero on unavailable projections. The new dashboard acceptance verifies the **demo metrics dashboard**; it does not yet connect the PostgreSQL projection exporter to the same Docker Prometheus instance or demonstrate a continuously hosted monitoring service.

**project summary claim boundary:** You may say you built and tested local Prometheus/Grafana monitoring with latency, activity and errors. Do not claim a production 24/7 observability deployment, hosted alerts, or end-to-end Kafka settlement SLO without those real deployments and measurements.
