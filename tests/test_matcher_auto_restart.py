"""Match-child restart policy is bounded and cannot replay a committed trade."""
from __future__ import annotations

import json
import subprocess
from types import SimpleNamespace

import pytest

from exchangeapp.core import Exchange, TradingError


def matcher_with_mode(retries):
    m = object.__new__(Exchange)
    m.binary = "/synthetic/compiled-matcher"
    m.matcher_retries = retries
    m.rows = lambda db, sql: []
    return m


CMD = {"kind": "N", "order_id": 1, "side": "B", "price": 100, "quantity": 1}


def test_optin_one_retry_after_child_failure(monkeypatch):
    calls = []
    def run(args, **kwargs):
        calls.append((args, kwargs["input"]))
        if len(calls) == 1:
            raise subprocess.CalledProcessError(137, args)
        return SimpleNamespace(stdout=json.dumps({"accepted": True, "trades": [], "resting": 1}) + "\n")
    monkeypatch.setattr(subprocess, "run", run)
    result = matcher_with_mode(1).matcher(None, CMD)
    assert result["accepted"] is True
    assert len(calls) == 2 and calls[0] == calls[1]


def test_retry_disabled_fail_closed(monkeypatch):
    calls = []
    def fail(*args, **kwargs):
        calls.append(1)
        raise subprocess.CalledProcessError(137, args)
    monkeypatch.setattr(subprocess, "run", fail)
    with pytest.raises(TradingError) as exc:
        matcher_with_mode(0).matcher(None, CMD)
    assert exc.value.status == 503 and len(calls) == 1


def test_repeated_child_failure_never_loops_indefinitely(monkeypatch):
    calls = []
    def fail(*args, **kwargs):
        calls.append(1)
        raise subprocess.CalledProcessError(137, args)
    monkeypatch.setattr(subprocess, "run", fail)
    with pytest.raises(TradingError) as exc:
        matcher_with_mode(1).matcher(None, CMD)
    assert exc.value.status == 503 and len(calls) == 2


def test_successful_but_corrupt_output_is_not_retried(monkeypatch):
    calls = []
    def invalid(*args, **kwargs):
        calls.append(1)
        return SimpleNamespace(stdout="{invalid json}\n")
    monkeypatch.setattr(subprocess, "run", invalid)
    with pytest.raises(TradingError) as exc:
        matcher_with_mode(1).matcher(None, CMD)
    assert exc.value.status == 503 and len(calls) == 1


def test_matching_retries_range_restricted(tmp_path):
    # Constructor validates before touching the compiled binary or database.
    for value in (-1, 2, True, "1"):
        with pytest.raises(ValueError, match="matcher_retries"):
            Exchange(str(tmp_path / "ignored.sqlite"), matcher_retries=value)

def test_bounded_wrapper_identity_restricted_to_disposable_retry(tmp_path, monkeypatch):
    from exchangeapp.pg_core import PostgresExchange
    wrapper = tmp_path / "fake-wrapper"
    wrapper.write_text("not a real executable")
    for opt_in, retry in ((None, 1), ("1", 0), (None, 0)):
        if opt_in is None:
            monkeypatch.delenv("TRADELOOP_DISPOSABLE_INTEGRATION", raising=False)
        else:
            monkeypatch.setenv("TRADELOOP_DISPOSABLE_INTEGRATION", opt_in)
        with pytest.raises(ValueError, match="disposable integration"):
            PostgresExchange("postgresql://invalid-host/tradeloop",
                             str(wrapper), matcher_retries=retry,
                             matcher_mode="bounded")


def test_forbidden_wrapper_mode_is_rejected_before_db_contact(tmp_path, monkeypatch):
    from exchangeapp.pg_core import PostgresExchange
    wrapper = tmp_path / "fake-wrapper"
    wrapper.write_text("not a real executable")
    monkeypatch.setenv("TRADELOOP_DISPOSABLE_INTEGRATION", "1")
    with pytest.raises(ValueError, match="disposable integration"):
        PostgresExchange("postgresql://invalid-host/tradeloop",
                         str(wrapper), matcher_retries=1,
                         matcher_mode="legacy")
