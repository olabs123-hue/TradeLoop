"""Deterministically reconstruct the fictional exchange state from committed events.

This is an *independent event reducer*, not a replay of the C++ command journal.
The event log writes FillSettled before OrderPlaced for a crossing taker;
we therefore accumulate orders/fills first and derive final positions afterward.
"""
from __future__ import annotations

import hashlib
import json
from collections import defaultdict


class ReplayError(ValueError):
    pass


def rebuild(event_rows):
    accounts = {}
    orders = {}
    fills = {}
    cancellations = set()
    seen_keys = set()
    for event in event_rows:
        kind = event["kind"]
        stable = event.get("stable_id", event.get("event_id"))
        if not isinstance(stable, str) or not stable or stable in seen_keys:
            raise ReplayError("missing/duplicate stable event ID")
        seen_keys.add(stable)
        payload = event["payload"]
        p = json.loads(payload) if isinstance(payload, str) else payload
        if not isinstance(p, dict):
            raise ReplayError("invalid event payload")
        if kind == "AccountSeeded":
            account = p["account"]
            cash, inv = p["cash"], p["inventory"]
            if account in accounts or min(cash, inv) < 0:
                raise ReplayError("duplicate or invalid account")
            accounts[account] = {
                "id": account, "cash": cash, "inventory": inv,
                "cash_locked": 0, "inventory_locked": 0,
                "seed_cash": cash, "seed_inventory": inv,
            }
        elif kind == "OrderPlaced":
            order_id = p["id"]
            if order_id in orders:
                raise ReplayError("duplicate order")
            orders[order_id] = {
                "id": order_id, "account": p["account"], "side": p["side"],
                "limit_price": p["price"], "quantity": p["quantity"],
                "remaining": p["quantity"], "status": "open",
            }
        elif kind == "OrderCanceled":
            order_id = p["id"]
            if order_id in cancellations:
                raise ReplayError("duplicate cancellation")
            cancellations.add(order_id)
        elif kind == "FillSettled":
            fill_id = p["id"]
            if fill_id in fills:
                raise ReplayError("duplicate fill")
            fills[fill_id] = {field: p[field] for field in (
                "id", "maker", "taker", "buyer", "seller", "price", "quantity"
            )}
        else:
            raise ReplayError("unknown event kind " + str(kind))

    consumed = defaultdict(int)
    ledger = []
    for fill in sorted(fills.values(), key=lambda f: f["id"]):
        maker, taker = fill["maker"], fill["taker"]
        qty, price = fill["quantity"], fill["price"]
        buyer, seller = fill["buyer"], fill["seller"]
        if (maker not in orders or taker not in orders or
            buyer not in accounts or seller not in accounts or
            buyer == seller or qty <= 0 or price <= 0):
            raise ReplayError("missing or invalid fill reference")
        m, t = orders[maker], orders[taker]
        if m["side"] == t["side"]:
            raise ReplayError("same-side fill")
        if set((m["account"], t["account"])) != set((buyer,seller)):
            raise ReplayError("fill account disagreement")
        if not (m["limit_price"] == price and
                (m["side"] == "buy" and m["limit_price"] >= t["limit_price"] or
                 m["side"] == "sell" and m["limit_price"] <= t["limit_price"])):
            raise ReplayError("maker-price or crossing discrepancy")
        cost = price * qty
        accounts[buyer]["cash"] -= cost
        accounts[buyer]["inventory"] += qty
        accounts[seller]["cash"] += cost
        accounts[seller]["inventory"] -= qty
        consumed[maker] += qty
        consumed[taker] += qty
        ledger.extend([
            {"fill_id":fill["id"],"account":buyer,"asset":"CASH","delta":-cost},
            {"fill_id":fill["id"],"account":seller,"asset":"CASH","delta":cost},
            {"fill_id":fill["id"],"account":buyer,"asset":"ASSET","delta":qty},
            {"fill_id":fill["id"],"account":seller,"asset":"ASSET","delta":-qty},
        ])
    for order in orders.values():
        spent = consumed[order["id"]]
        qty = order["quantity"]
        if qty <= 0 or spent > qty or order["account"] not in accounts:
            raise ReplayError("invalid order remaining")
        order["remaining"] = qty - spent
        order["status"] = ("canceled" if order["id"] in cancellations else
                           "filled" if not order["remaining"] else "open")
        if order["status"] == "canceled":
            order["remaining"] = 0
        if order["status"] == "open":
            a = accounts[order["account"]]
            if order["side"] == "buy":
                a["cash_locked"] += order["remaining"] * order["limit_price"]
            elif order["side"] == "sell":
                a["inventory_locked"] += order["remaining"]
            else:
                raise ReplayError("unknown order side")
    if any(order_id not in orders for order_id in cancellations):
        raise ReplayError("unknown cancelled order")
    if any(min(a["cash"],a["inventory"]) < 0 or
           a["cash_locked"] > a["cash"] or
           a["inventory_locked"] > a["inventory"] for a in accounts.values()):
        raise ReplayError("invalid account balances/reservations")
    if sum(a["cash"] for a in accounts.values()) != sum(a["seed_cash"] for a in accounts.values()):
        raise ReplayError("cash conservation")
    if sum(a["inventory"] for a in accounts.values()) != sum(a["seed_inventory"] for a in accounts.values()):
        raise ReplayError("inventory conservation")
    mark = fills[max(fills)]["price"] if fills else 100
    for a in accounts.values():
        a["available_cash"] = a["cash"] - a["cash_locked"]
        a["available_inventory"] = a["inventory"] - a["inventory_locked"]
        a["equity_at_mark"] = a["cash"] + mark * a["inventory"]
        a["pnl_at_mark"] = a["equity_at_mark"] - (a["seed_cash"] + 100*a["seed_inventory"])
    canonical = {
        "accounts": sorted(accounts.values(), key=lambda a:a["id"]),
        "orders": sorted(orders.values(), key=lambda o:o["id"]),
        "fills": sorted(fills.values(), key=lambda f:f["id"]),
        "ledger": sorted(ledger,key=lambda x:(x["fill_id"],x["asset"],x["account"])),
    }
    digest = hashlib.sha256(json.dumps(
        canonical, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")).hexdigest()
    return {"state_hash": digest, "canonical": canonical,
            "events":len(seen_keys), "orders":len(orders), "fills":len(fills)}
