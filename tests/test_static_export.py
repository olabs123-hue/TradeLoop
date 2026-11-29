"""Static bundle must be portable, fictional and contain no active endpoints."""
from pathlib import Path

import pytest

from portfolio_preview.export_static import ExportError, build


def test_static_export_has_only_two_files_and_relative_links(tmp_path):
    target = tmp_path / "export"
    result = build(target)
    assert result["mode"] == "static-only-fictional-snapshot"
    assert result["files"] == ["index.html", "snapshot.json"]
    assert sorted(p.name for p in target.iterdir()) == ["index.html", "snapshot.json"]
    document = (target / "index.html").read_text()
    payload = (target / "snapshot.json").read_text()
    assert 'href="snapshot.json"' in document
    assert 'href="/api/preview"' not in document
    assert "READ-ONLY" in document
    assert 'href="#main"' in document
    assert 'aria-label="TradeLoop architecture"' in document
    assert "Synthetic resting and completed orders" in document
    assert "Fictional executed trade" in document
    assert "prefers-reduced-motion" in document
    assert "docs/MEASUREMENTS_HISTORY.md" in document
    assert "docs/PHASE_ACCEPTANCE.md" in document
    assert "actions/runs/45859383584" in document
    assert "actions/runs/45859859261" in document
    assert "actions/runs/45860886900" in document
    assert "DemoBuyer" in payload
    assert "<script" not in document.lower()
    assert "<form" not in document.lower()
    assert "ws://" not in document.lower()
    assert "wss://" not in document.lower()
    assert "/api/orders" not in document
    assert "TRADELOOP_DEMO_TOKEN" not in document
    assert "postgresql://" not in document.lower()
    assert "postgresql://" not in payload.lower()


def test_existing_directory_cannot_bundle_stale_files(tmp_path):
    target = tmp_path / "site"
    target.mkdir()
    (target / "credentials.txt").write_text("private")
    with pytest.raises(ExportError, match="output directory must be empty"):
        build(target)
    assert sorted(p.name for p in target.iterdir()) == ["credentials.txt"]


def test_rebuild_is_deterministic(tmp_path):
    a, b = tmp_path / "a", tmp_path / "b"
    first = build(a)
    second = build(b)
    assert first == second
    assert (a / "index.html").read_bytes() == (b / "index.html").read_bytes()
    assert (a / "snapshot.json").read_bytes() == (b / "snapshot.json").read_bytes()
