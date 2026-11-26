"""Event log replay must reconstruct orders, balances and ledger independently."""
import copy
import json
from pathlib import Path
import pytest
from exchangeapp.core import Exchange
from exchangeapp.event_replay import rebuild, ReplayError

MATCHER = str(Path(__file__).resolve().parents[1] / "build" / "matching_session")

def test_event_stream_recreates_canonical_state(tmp_path):
    exchange = Exchange(str(tmp_path / "replay.sqlite3"), MATCHER)
    exchange.seed("Buyer", 5000, 0)
    exchange.seed("Seller", 0, 10)
    exchange.place("Seller", "sell-1", "sell", 100, 5)
    exchange.place("Buyer", "buy-1", "buy", 101, 2)
    state = exchange.state()
    result = rebuild(state["events"])
    assert result["state_hash"] == state["state_hash"]
    assert result["canonical"] == {key:state[key] for key in (
        "accounts","orders","fills","ledger"
    )}
    exchange.cancel("Seller", 1)
    state = exchange.state()
    assert rebuild(state["events"])["state_hash"] == state["state_hash"]


def test_replay_rejects_missing_and_duplicate_event_ids(tmp_path):
    exchange = Exchange(str(tmp_path / "replay.sqlite3"), MATCHER)
    exchange.seed("Buyer", 5000, 0)
    exchange.seed("Seller", 0, 10)
    exchange.place("Seller", "sell-1", "sell", 100, 3)
    exchange.place("Buyer", "buy-1", "buy", 102, 1)
    events = exchange.state()["events"]
    with pytest.raises(ReplayError, match="duplicate stable"):
        rebuild(events + [copy.deepcopy(events[-1])])
    reduced = [e for e in events if e["kind"] != "OrderPlaced"]
    with pytest.raises(ReplayError, match="missing or invalid fill reference"):
        rebuild(reduced)


def test_replay_detects_tampered_fill_price(tmp_path):
    exchange = Exchange(str(tmp_path / "replay.sqlite3"), MATCHER)
    exchange.seed("Buyer", 5000, 0)
    exchange.seed("Seller", 0, 10)
    exchange.place("Seller", "sell-1", "sell", 100, 3)
    exchange.place("Buyer", "buy-1", "buy", 102, 1)
    events = copy.deepcopy(exchange.state()["events"])
    fill = next(e for e in events if e["kind"] == "FillSettled")
    payload = json.loads(fill["payload"])
    payload["price"] += 1
    fill["payload"] = json.dumps(payload)
    with pytest.raises(ReplayError, match="maker-price"):
        rebuild(events)
