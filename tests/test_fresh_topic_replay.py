"""Fast, broker-free checks for fresh-topic reconciliation guardrails."""
import copy
import pytest

from tests.pg_fresh_topic_replay import validate_rebuilt


def fixture():
    events = [
        {"stable_id": "a", "kind": "AccountSeeded", "payload": {"account": "Buyer", "cash": 500, "inventory": 0}},
        {"stable_id": "b", "kind": "AccountSeeded", "payload": {"account": "Seller", "cash": 0, "inventory": 5}},
    ]
    from exchangeapp.event_replay import rebuild
    r = rebuild(events)
    return {**r["canonical"], "state_hash": r["state_hash"], "events": events, "fills": []}


def test_complete_fresh_topic_matches_authoritative_state():
    state = fixture()
    assert validate_rebuilt(state, list(reversed(state["events"])))["state_hash"] == state["state_hash"]


def test_missing_event_fails_closed():
    state = fixture()
    with pytest.raises(AssertionError, match="missing or duplicated"):
        validate_rebuilt(state, state["events"][:1])


def test_duplicate_event_fails_closed():
    state = fixture()
    with pytest.raises(AssertionError, match="missing or duplicated"):
        validate_rebuilt(state, state["events"] + state["events"][-1:])


def test_mutated_event_fails_closed():
    state = fixture()
    mutated = copy.deepcopy(state["events"])
    mutated[0]["payload"]["cash"] += 1
    with pytest.raises(AssertionError, match="payload mismatch"):
        validate_rebuilt(state, mutated)


def test_authoritative_hash_mismatch_fails_closed():
    state = fixture()
    state["state_hash"] = "0" * 64
    with pytest.raises(AssertionError, match="diverged"):
        validate_rebuilt(state, state["events"])
