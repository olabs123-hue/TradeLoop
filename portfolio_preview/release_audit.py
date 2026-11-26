"""Fail-closed offline review of TradeLoop's static portfolio preview.

This is an artifact contents audit, NOT a penetration test, external TLS review
or permission to publish. The audited directory must contain only two files.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import urlparse

FILES = {"index.html", "snapshot.json"}
ALLOWED_HOSTS = {"github.com"}
ACTIVE_ELEMENTS = {"script", "iframe", "form", "object", "embed", "applet", "video", "audio"}
FORBIDDEN_ATTRIBUTES = {"srcdoc", "formaction"}
REQUIRED_TEXT = (
    "READ-ONLY",
    "NO LIVE TRADING",
    "fictional",
    "Verified engineering experiments",
    "No production SLO",
)
DANGEROUS_TEXT = (
    "TRADELOOP_DEMO_TOKEN",
    "TRADELOOP_PG_DSN",
    "postgresql://",
    "/api/orders",
    "/api/accounts",
    "localhost:",
    "127.0.0.1:",
    "ws://",
    "wss://",
)


class StaticAuditError(ValueError):
    pass


class MarkupReview(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.ids: set[str] = set()
        self.links: list[str] = []
        self.errors: list[str] = []
        self.title = False
        self.main_count = 0

    def handle_starttag(self, tag, attrs):
        self._check(tag, attrs)

    def handle_startendtag(self, tag, attrs):
        self._check(tag, attrs)

    def _check(self, tag, attrs):
        if tag in ACTIVE_ELEMENTS:
            self.errors.append("active element: " + tag)
        if tag == "main":
            self.main_count += 1
        values = dict(attrs)
        if tag == "meta" and values.get("http-equiv", "").lower() == "refresh":
            self.errors.append("redirecting meta refresh")
        if tag == "base":
            self.errors.append("base URL not allowed")
        if "id" in values:
            if values["id"] in self.ids:
                self.errors.append("duplicate document ID")
            self.ids.add(values["id"])
        for key, value in attrs:
            if key.startswith("on") or key in FORBIDDEN_ATTRIBUTES:
                self.errors.append("active HTML attribute: " + key)
            if key in {"href", "src", "action"}:
                if value is None:
                    self.errors.append("empty link attribute")
                else:
                    self.links.append(value)
            if key == "style" and value and re.search(r"@import|url\s*\(", value, re.I):
                self.errors.append("network-capable inline styling")


def audit(directory: Path) -> dict:
    if not directory.is_dir():
        raise StaticAuditError("static artifact directory does not exist")
    if any(p.is_symlink() or not p.is_file() for p in directory.iterdir()):
        raise StaticAuditError("symlinks and nested folders are prohibited")
    if {p.name for p in directory.iterdir()} != FILES:
        raise StaticAuditError("expected exactly index.html and snapshot.json")
    page_bytes = (directory / "index.html").read_bytes()
    fixture_bytes = (directory / "snapshot.json").read_bytes()
    if len(page_bytes) > 160_000 or len(fixture_bytes) > 32_000:
        raise StaticAuditError("unusual static artifact file size")
    page = page_bytes.decode("utf-8")
    fixture = json.loads(fixture_bytes)
    if fixture.get("mode") != "synthetic-snapshot" or fixture.get("schema_version") != 1:
        raise StaticAuditError("unapproved fixture mode")
    if not all(marker in page for marker in REQUIRED_TEXT):
        raise StaticAuditError("required fictional-data disclosure or evidence missing")
    if any(marker.lower() in page.lower() or marker.lower() in fixture_bytes.decode("utf-8").lower()
           for marker in DANGEROUS_TEXT):
        raise StaticAuditError("unexpected endpoint or credential marker in artifact")

    review = MarkupReview()
    review.feed(page)
    review.close()
    if review.main_count != 1 or not review.title:
        # Title is checked by a direct predictable document marker.
        if "<title>TradeLoop" not in page or review.main_count != 1:
            raise StaticAuditError("missing one main landmark or title")
    if review.errors:
        raise StaticAuditError("; ".join(review.errors))
    if 'href="#main"' not in page or "main" not in review.ids:
        raise StaticAuditError("missing working skip link")
    if review.links.count("snapshot.json") != 1:
        raise StaticAuditError("expected exactly one local JSON fixture link")

    for link in review.links:
        parsed = urlparse(link)
        if parsed.scheme == "https":
            if parsed.netloc != "github.com" or not parsed.path.startswith("/olabs123-hue/TradeLoop"):
                raise StaticAuditError("unapproved external link: " + link)
        elif parsed.scheme or parsed.netloc:
            raise StaticAuditError("URL scheme not allowed: " + link)
        elif link not in ("snapshot.json", "#main"):
            raise StaticAuditError("unexpected relative link: " + link)

    cash = sum(p["delta"] for p in fixture["ledger"] if p["asset"] == "CASH")
    assets = sum(p["delta"] for p in fixture["ledger"] if p["asset"] == "ASSET")
    if cash or assets or len(fixture["ledger"]) != 4 or len(fixture["fills"]) != 1:
        raise StaticAuditError("synthetic accounting fixture inconsistent")
    return {
        "status": "pass",
        "scope": "offline two-file fixture and HTML content audit only",
        "files": sorted(FILES),
        "html_sha256": hashlib.sha256(page_bytes).hexdigest(),
        "snapshot_sha256": hashlib.sha256(fixture_bytes).hexdigest(),
        "external_links": len([s for s in review.links if s.startswith("https://")]),
        "scripts": 0,
        "forms": 0,
        "active_api_endpoints": 0,
        "deployment_performed": False,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--directory", type=Path, default=Path("dist/portfolio-preview"))
    args = parser.parse_args()
    print(json.dumps(audit(args.directory), sort_keys=True, indent=2))


if __name__ == "__main__":
    main()
