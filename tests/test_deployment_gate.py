"""Regression checks for loopback binding and no declared public deployment."""
from pathlib import Path
import pytest
from tools.deployment_gate import inspect_compose, audit

ROOT=Path(__file__).resolve().parents[1]
MATCHER=str(ROOT/"build"/"matching_session")

def test_all_tracked_compose_bind_only_localhost():
    result=audit(ROOT)
    assert result["files_checked"]>=5
    assert result["safe_local_port_bindings"], result["violations"]

def test_public_port_mapping_is_blocked(tmp_path):
    x=tmp_path/"compose.bad.yml"
    x.write_text('services:\n  bad:\n    ports: ["8000:8000"]\n')
    assert "not loopback-only" in inspect_compose(x)[0]
    x.write_text('services:\n  bad:\n    ports: ["0.0.0.0:8000:8000"]\n')
    assert "not loopback-only" in inspect_compose(x)[0]
    x.write_text('services:\n  bad:\n    ports: ["127.0.0.1:8000:8000"]\n')
    assert inspect_compose(x)==[]

def test_refuse_public_deployment_environment(tmp_path,monkeypatch):
    from exchangeapp.api import create_app
    monkeypatch.setenv("TRADELOOP_PUBLIC_DEPLOYMENT","true")
    with pytest.raises(RuntimeError,match="public deployment"):
        create_app(str(tmp_path/"exchange.sqlite3"),MATCHER)
