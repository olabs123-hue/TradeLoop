"""Fail-closed checks for disposable PostgreSQL restart controller."""
import pytest

from tests import pg_auto_restart_lab as lab


@pytest.mark.parametrize("dsn", [
    "postgresql://tradeloop:tradeloop@remote.example:5433/tradeloop",
    "postgresql://tradeloop:tradeloop@localhost:5432/tradeloop",
    "postgresql://other:pass@localhost:5433/tradeloop",
    "postgresql://tradeloop:tradeloop@localhost:5433/production",
])
def test_refuse_non_disposable_target(dsn, monkeypatch):
    monkeypatch.setenv("TRADELOOP_DISPOSABLE_INTEGRATION", "1")
    with pytest.raises(RuntimeError, match="disposable local"):
        lab.require_disposable(dsn)


def test_requires_explicit_disposable_opt_in(monkeypatch):
    monkeypatch.delenv("TRADELOOP_DISPOSABLE_INTEGRATION", raising=False)
    with pytest.raises(RuntimeError, match="explicit disposable"):
        lab.require_disposable("postgresql://tradeloop:tradeloop@localhost:5433/tradeloop")


def test_unarmed_controller_never_restarts_database(tmp_path, monkeypatch):
    monkeypatch.setattr(lab, "require_disposable", lambda _: None)
    monkeypatch.setattr(lab, "available", lambda: False)
    commands = []
    monkeypatch.setattr(lab.subprocess, "run", lambda *a, **kw: commands.append(a))
    with pytest.raises(RuntimeError, match="observe healthy"):
        lab.worker(tmp_path / "ready", tmp_path / "report")
    assert not commands
    assert not (tmp_path / "ready").exists()


def test_controller_detects_outage_and_restarts_existing_service(tmp_path, monkeypatch):
    monkeypatch.setattr(lab, "require_disposable", lambda _: None)
    states = iter([True, False, False, True])
    monkeypatch.setattr(lab, "available", lambda: next(states))
    monkeypatch.setattr(lab.time, "sleep", lambda _: None)
    commands = []
    monkeypatch.setattr(lab.subprocess, "run",
                        lambda cmd, **kw: commands.append((cmd, kw)))
    lab.worker(tmp_path / "ready", tmp_path / "report", timeout=5)
    import json
    record = json.loads((tmp_path / "report").read_text())
    assert record["controller_started_existing_local_postgres"] is True
    assert len(commands) == 1
    assert commands[0][0] == lab.COMPOSE + ["up", "-d", "postgres"]
    assert record["production_high_availability_proven"] is False
