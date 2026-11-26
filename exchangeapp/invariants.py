"""Independent read-only invariant audit for the local simulated exchange.

This is not proof of Kafka delivery or PostgreSQL projection consistency.
"""
from __future__ import annotations
from collections import defaultdict


def audit(exchange):
    errors = []
    with exchange.tx() as db:
        accounts = exchange.rows(db, "SELECT * FROM accounts ORDER BY id")
        orders = exchange.rows(db, "SELECT * FROM orders ORDER BY id")
        fills = exchange.rows(db, "SELECT * FROM fills ORDER BY id")
        ledger = exchange.rows(db, "SELECT * FROM ledger ORDER BY fill_id,account,asset")
        commands = exchange.rows(db, "SELECT * FROM commands ORDER BY seq")
        events = exchange.rows(db, "SELECT * FROM events ORDER BY id")

    order_by_id = {row['id']: row for row in orders}
    expected = {}
    for fill in fills:
        fid = fill['id']
        maker = order_by_id.get(fill['maker'])
        taker = order_by_id.get(fill['taker'])
        if not maker or not taker:
            errors.append(f"fill {fid}: missing order reference")
            continue
        buyer, seller = fill['buyer'], fill['seller']
        if buyer == seller or {maker['side'], taker['side']} != {'buy', 'sell'}:
            errors.append(f"fill {fid}: invalid counterparties")
        if buyer != (maker['account'] if maker['side'] == 'buy' else taker['account']):
            errors.append(f"fill {fid}: wrong buyer")
        if seller != (maker['account'] if maker['side'] == 'sell' else taker['account']):
            errors.append(f"fill {fid}: wrong seller")
        qty, price = fill['quantity'], fill['price']
        if qty <= 0 or price <= 0:
            errors.append(f"fill {fid}: nonpositive quantity or price")
            continue
        if price != maker['limit_price']:
            errors.append(f"fill {fid}: not maker price")
        cost = qty * price
        for account, asset, delta in (
            (buyer, 'CASH', -cost), (seller, 'CASH', cost),
            (buyer, 'ASSET', qty), (seller, 'ASSET', -qty)
        ):
            expected[(fid, account, asset)] = delta

    actual = {(row['fill_id'], row['account'], row['asset']): row['delta']
              for row in ledger}
    if actual != expected:
        for key in sorted(set(actual) | set(expected)):
            if actual.get(key) != expected.get(key):
                errors.append(f"ledger entry mismatch: {key}")

    cash_delta = defaultdict(int)
    inventory_delta = defaultdict(int)
    for row in ledger:
        (cash_delta if row['asset'] == 'CASH' else inventory_delta)[row['account']] += row['delta']
    cash_reserved = defaultdict(int)
    inventory_reserved = defaultdict(int)
    for order in orders:
        remaining = order['remaining']
        if remaining < 0 or remaining > order['quantity']:
            errors.append(f"order {order['id']}: invalid remaining quantity")
        if order['status'] == 'open':
            if remaining <= 0:
                errors.append(f"order {order['id']}: open without quantity")
            if order['side'] == 'buy':
                cash_reserved[order['account']] += remaining * order['limit_price']
            else:
                inventory_reserved[order['account']] += remaining
        elif remaining != 0:
            errors.append(f"order {order['id']}: terminal status with quantity")

    for account in accounts:
        name = account['id']
        if account['cash'] != account['seed_cash'] + cash_delta[name]:
            errors.append(f"account {name}: cash does not reconcile")
        if account['inventory'] != account['seed_inventory'] + inventory_delta[name]:
            errors.append(f"account {name}: inventory does not reconcile")
        if account['cash_locked'] != cash_reserved[name]:
            errors.append(f"account {name}: cash reservation mismatch")
        if account['inventory_locked'] != inventory_reserved[name]:
            errors.append(f"account {name}: inventory reservation mismatch")

    submitted = [row for row in commands if row['kind'] == 'N']
    if len(submitted) != len(orders):
        errors.append("order-command count mismatch")
    for row in submitted:
        order = order_by_id.get(row['order_id'])
        if order is None:
            errors.append(f"command {row['seq']}: missing order")
        elif (row['side'], row['price'], row['quantity']) != (
            'B' if order['side'] == 'buy' else 'S', order['limit_price'], order['quantity']
        ):
            errors.append(f"command {row['seq']}: mismatched order data")

    expected_event_ids = (
        {f"account:{row['id']}" for row in accounts}
        | {f"order:{row['id']}" for row in orders}
        | {f"fill:{row['id']}" for row in fills}
        | {f"cancel:{row['order_id']}" for row in commands if row['kind'] == 'C'}
    )
    if {row['stable_id'] for row in events} != expected_event_ids:
        errors.append("committed event outbox does not match commands and fills")

    return {
        'ok': not errors,
        'errors': errors,
        'accounts_checked': len(accounts),
        'orders_checked': len(orders),
        'fills_checked': len(fills),
        'ledger_entries_checked': len(ledger),
        'commands_checked': len(commands),
        'outbox_events_checked': len(events),
        'scope': 'authoritative local SQLite simulation only; no Kafka/PG replication assertion',
    }
