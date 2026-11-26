"""Read-only reconciliation of the experimental PostgreSQL primary and Kafka projection.

Run only when the Kafka consumer has caught up and trading is quiescent.
A report is evidence of the observed snapshot, not production exactly-once delivery,
bounded settlement lag, or cross-cluster disaster recovery.
"""
from __future__ import annotations

import argparse
import json
import os
import re
from dataclasses import asdict, dataclass

import psycopg
from psycopg import sql

SCHEMA_RE = re.compile(r"[a-z][a-z0-9_]{0,50}\Z")


@dataclass
class Reconciliation:
    ok: bool
    primary_fills: int
    projected_fills: int
    primary_events: int
    processed_events: int
    primary_cursor: int
    pending_publisher_events: int
    missing_event_ids: int
    extra_event_ids: int
    account_mismatches: int
    missing_fill_ids: int
    extra_fill_ids: int
    invalid_ledger_fills: int
    mismatched_fill_contents: int


def check(dsn: str, projection_schema: str = "tradeloop_primary_projection") -> dict:
    if not SCHEMA_RE.fullmatch(projection_schema):
        raise ValueError("invalid projection schema")
    # Both primary and projection must be queried on the same connection, but
    # the independent consumer may advance between SELECTs. Use repeatable read.
    with psycopg.connect(dsn, autocommit=False) as conn:
        with conn.transaction():
            conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            name = sql.Identifier(projection_schema)
            def projected(statement):
                return conn.execute(sql.SQL(statement).format(schema=name)).fetchall()
            primary_accounts = {
                row[0]: (row[1], row[2])
                for row in conn.execute("SELECT id,cash,inventory FROM public.accounts").fetchall()
            }
            mirror_accounts = {
                row[0]: (row[1], row[2])
                for row in projected(
                    "SELECT id,cash,inventory FROM {schema}.projected_accounts"
                )
            }
            primary_fills = {
                row[0]: (row[1], row[2], row[3], row[4])
                for row in conn.execute(
                    "SELECT id,buyer,seller,price,quantity FROM public.fills"
                ).fetchall()
            }
            mirror_fills = {
                row[0]: (row[1], row[2], row[3], row[4])
                for row in projected(
                    "SELECT id,buyer,seller,price,quantity FROM {schema}.projected_fills"
                )
            }
            event_ids = {
                row[0] for row in conn.execute("SELECT stable_id FROM public.events").fetchall()
            }
            processed_ids = {
                row[0] for row in projected(
                    "SELECT stable_id FROM {schema}.processed_events"
                )
            }
            incorrect = projected("""
                SELECT f.id
                FROM {schema}.projected_fills f
                LEFT JOIN {schema}.projected_ledger l ON l.fill_id=f.id
                GROUP BY f.id,f.buyer,f.seller,f.price,f.quantity
                HAVING COUNT(l.fill_id)<>4
                OR COALESCE(SUM(l.delta) FILTER (WHERE l.asset='CASH'),0)<>0
                OR COALESCE(SUM(l.delta) FILTER (WHERE l.asset='ASSET'),0)<>0
                OR COUNT(*) FILTER (WHERE l.account=f.buyer
                                     AND l.asset='CASH'
                                     AND l.delta=-(f.price*f.quantity))<>1
                OR COUNT(*) FILTER (WHERE l.account=f.seller
                                     AND l.asset='CASH'
                                     AND l.delta=(f.price*f.quantity))<>1
                OR COUNT(*) FILTER (WHERE l.account=f.buyer
                                     AND l.asset='ASSET'
                                     AND l.delta=f.quantity)<>1
                OR COUNT(*) FILTER (WHERE l.account=f.seller
                                     AND l.asset='ASSET'
                                     AND l.delta=-f.quantity)<>1
            """)
            cursor_row = conn.execute(
                "SELECT event_id FROM public.pg_publisher_cursor WHERE name='kafka'"
            ).fetchone()
            cursor = int(cursor_row[0]) if cursor_row else 0
            pending = conn.execute(
                "SELECT COUNT(*) FROM public.events WHERE id>%s", (cursor,)
            ).fetchone()[0]
            wrong_accounts = sum(
                primary_accounts.get(account) != balance
                for account, balance in mirror_accounts.items()
            ) + len(primary_accounts.keys() - mirror_accounts.keys())
            wrong_fills = sum(
                primary_fills.get(fill_id) != fill
                for fill_id, fill in mirror_fills.items()
            )
            missing_fills = len(primary_fills.keys() - mirror_fills.keys())
            missing = event_ids - processed_ids
            extra = processed_ids - event_ids
            result = Reconciliation(
                ok=False,
                primary_fills=len(primary_fills),
                projected_fills=len(mirror_fills),
                primary_events=len(event_ids),
                processed_events=len(processed_ids),
                primary_cursor=cursor,
                pending_publisher_events=pending,
                missing_event_ids=len(missing),
                extra_event_ids=len(extra),
                account_mismatches=wrong_accounts,
                missing_fill_ids=missing_fills,
                extra_fill_ids=len(mirror_fills.keys() - primary_fills.keys()),
                invalid_ledger_fills=len(incorrect),
                mismatched_fill_contents=wrong_fills,
            )
            result.ok = not any((
                result.pending_publisher_events,
                result.missing_event_ids,
                result.extra_event_ids,
                result.account_mismatches,
                result.mismatched_fill_contents,
                result.missing_fill_ids,
                result.extra_fill_ids,
                result.invalid_ledger_fills,
            ))
            report = asdict(result)
            report["scope"] = (
                "one repeatable-read PostgreSQL snapshot, quiescent primary/projection; "
                "does not measure Kafka offset lag, timings or production HA"
            )
            return report


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dsn", default=os.environ.get("TRADELOOP_PG_DSN"))
    parser.add_argument("--projection-schema", default="tradeloop_primary_projection")
    args = parser.parse_args()
    if not args.dsn:
        parser.error("TRADELOOP_PG_DSN or --dsn is required")
    result = check(args.dsn, args.projection_schema)
    print(json.dumps(result, indent=2, sort_keys=True))
    raise SystemExit(0 if result["ok"] else 1)


if __name__ == "__main__":
    main()
