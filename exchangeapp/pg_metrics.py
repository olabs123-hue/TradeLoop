"""Loopback-only Prometheus gauges for local PostgreSQL reconciliation.

This does not measure Kafka consumer offsets or end-to-end event age.
Do not publish this endpoint on public interfaces.
"""
from __future__ import annotations

import argparse
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from .pg_reconcile import check

FIELDS = {
    "ok": "Snapshot account/fill/event reconciliation passed (1 yes, 0 no)",
    "primary_fills": "Number of authoritative PostgreSQL simulated fills",
    "projected_fills": "Number of simulated fills in Kafka-fed projection",
    "pending_publisher_events": "Committed primary events not ACKed by publisher",
    "missing_event_ids": "Committed primary event IDs absent from projection inbox",
    "extra_event_ids": "Projection event IDs absent from primary outbox",
    "account_mismatches": "Accounts with mismatched balances or missing projection",
    "missing_fill_ids": "Authoritative fills absent from projection",
    "extra_fill_ids": "Projected fill IDs absent from primary",
    "invalid_ledger_fills": "Projected fills with incorrect four-entry ledger postings",
    "mismatched_fill_contents": "Projected fills with mismatching buyer/seller/price/quantity",
}


def format_metrics(report: dict, kafka_lag: int | None = None) -> str:
    lines = [
        "# HELP tradeloop_pg_reconcile_up Last reconciliation query succeeded",
        "# TYPE tradeloop_pg_reconcile_up gauge",
        "tradeloop_pg_reconcile_up 1",
    ]
    for field, description in FIELDS.items():
        value = report[field]
        if type(value) not in (int, bool):
            raise ValueError("invalid reconciliation metric: " + field)
        metric = "tradeloop_pg_reconcile_" + field
        lines.extend([
            "# HELP " + metric + " " + description,
            "# TYPE " + metric + " gauge",
            metric + " " + str(int(value)),
        ])
    if kafka_lag is not None:
        if type(kafka_lag) is not int or kafka_lag < 0:
            raise ValueError("invalid Kafka offset lag")
        lines.extend([
            "# HELP tradeloop_kafka_projection_offset_lag Pending broker records beyond committed consumer group offset",
            "# TYPE tradeloop_kafka_projection_offset_lag gauge",
            "tradeloop_kafka_projection_offset_lag " + str(kafka_lag),
        ])
    return "\n".join(lines) + "\n"


def handler(dsn: str, schema: str, kafka_bootstrap: str = "", kafka_group: str = ""):
    class ReconciliationHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path != "/metrics":
                self.send_error(404)
                return
            try:
                offset_lag = None
                if kafka_bootstrap:
                    from .kafka_lag import read_group_lag
                    offset_lag = read_group_lag(kafka_bootstrap, kafka_group, "tradeloop.pgprimary.v1")
                body = format_metrics(check(dsn, schema), offset_lag).encode("utf-8")
                status = 200
            except Exception:
                # No credentials/exception details disclosed to HTTP clients.
                body = (
                    "# HELP tradeloop_pg_reconcile_up Last reconciliation query succeeded\n"
                    "# TYPE tradeloop_pg_reconcile_up gauge\n"
                    "tradeloop_pg_reconcile_up 0\n"
                ).encode("utf-8")
                status = 503
            self.send_response(status)
            self.send_header("Content-Type", "text/plain; version=0.0.4")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        def log_message(self, format, *args):
            # Avoid leaking HTTP query or database information into logs.
            return
    return ReconciliationHandler


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dsn", default=os.environ.get("TRADELOOP_PG_DSN"))
    parser.add_argument("--schema", default="tradeloop_primary_projection")
    parser.add_argument("--port", type=int, default=9108)
    parser.add_argument("--kafka-bootstrap", default="")
    parser.add_argument("--kafka-group", default="tradeloop-pg-projection-v1")
    args = parser.parse_args()
    if not args.dsn:
        parser.error("TRADELOOP_PG_DSN or --dsn is required")
    if not 1024 <= args.port <= 65535:
        parser.error("port must be 1024..65535")
    # Bind hard-coded loopback only, never 0.0.0.0.
    server = ThreadingHTTPServer(("127.0.0.1", args.port), handler(args.dsn,args.schema, args.kafka_bootstrap, args.kafka_group))
    print("Local reconciliation metrics: http://127.0.0.1:%d/metrics" % args.port)
    server.serve_forever()


if __name__ == "__main__":
    main()
