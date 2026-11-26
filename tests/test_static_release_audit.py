"""Regression tests for offline, non-deploying static preview release audit."""
from pathlib import Path

import pytest

from portfolio_preview.export_static import build
from portfolio_preview.release_audit import StaticAuditError, audit


def site(tmp_path):
    target = tmp_path / "site"
    build(target)
    return target


def test_known_export_passes_offline_audit(tmp_path):
    report = audit(site(tmp_path))
    assert report["status"] == "pass"
    assert report["files"] == ["index.html", "snapshot.json"]
    assert report["deployment_performed"] is False
    assert report["scripts"] == report["forms"] == report["active_api_endpoints"] == 0
    assert len(report["snapshot_sha256"]) == 64
    assert len(report["html_sha256"]) == 64


@pytest.mark.parametrize("injected", [
    '<script>alert(1)</script>',
    '<form method="POST"></form>',
    '<a href="https://evil.example/collect">click</a>',
    '<a href="javascript:alert(1)">click</a>',
    '<img src="https://evil.example/tracker.png">',
    '<meta http-equiv="refresh" content="0;url=https://evil.example">',
    '<a onclick="alert(1)" href="#main">click</a>',
    '<iframe src="https://evil.example"></iframe>',
])
def test_active_and_external_content_fails_closed(tmp_path, injected):
    target = site(tmp_path)
    index = target / "index.html"
    index.write_text(index.read_text() + injected)
    with pytest.raises(StaticAuditError):
        audit(target)


def test_secret_and_mutation_route_markers_are_rejected(tmp_path):
    target = site(tmp_path)
    file = target / "index.html"
    file.write_text(file.read_text() + "<!-- /api/orders -->")
    with pytest.raises(StaticAuditError, match="credential marker"):
        audit(target)


def test_extra_files_and_symlinks_are_rejected(tmp_path):
    target = site(tmp_path)
    (target / "env.txt").write_text("SECRET")
    with pytest.raises(StaticAuditError, match="exactly"):
        audit(target)
    (target / "env.txt").unlink()
    (target / "link.txt").symlink_to(target / "index.html")
    with pytest.raises(StaticAuditError, match="symlinks"):
        audit(target)


def test_broken_skip_link_and_unknown_relative_links_fail(tmp_path):
    target = site(tmp_path)
    index = target / "index.html"
    index.write_text(index.read_text().replace('href="#main"', 'href="#missing"'))
    with pytest.raises(StaticAuditError):
        audit(target)
