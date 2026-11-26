"""Build a portable static preview artifact, without operating any web service.

Usage: python -m portfolio_preview.export_static --output dist/portfolio-preview
Outputs only index.html and snapshot.json, both derived from the checked-in
fictional fixture. Does not connect to the exchange, database, Kafka or network.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
from pathlib import Path

from .app import _load_snapshot, _page


class ExportError(ValueError):
    pass


def build(output: Path) -> dict:
    snapshot = _load_snapshot()
    payload = (json.dumps(snapshot, sort_keys=True, indent=2, ensure_ascii=True) + "\n").encode("utf-8")
    canonical = json.dumps(snapshot, separators=(",", ":"), sort_keys=True).encode("utf-8")
    html = _page(snapshot, hashlib.sha256(canonical).hexdigest())
    # The live-only route does not exist on a static host. Keep both links local
    # and predictable, so the export also works from a file:// URL.
    old_link = 'href="/api/preview"'
    if html.count(old_link) != 1:
        raise ExportError("unexpected dynamic API link in source")
    html = html.replace(old_link, 'href="snapshot.json"')
    lowered = html.lower()
    if any(s in lowered for s in ("<script", "<iframe", "<form", "ws://", "wss://")):
        raise ExportError("active elements prohibited in static build")
    if re.search(r'(?:src|href)\s*=\s*["\'](?:javascript:|data:)', lowered):
        raise ExportError("active URL prohibited")
    output.mkdir(parents=True, exist_ok=True)
    # Fail closed on a nonempty directory, preventing stale or secret files
    # being accidentally included in the uploaded artifact.
    if any(output.iterdir()):
        raise ExportError("output directory must be empty")
    index = output / "index.html"
    fixture = output / "snapshot.json"
    index.write_text(html, encoding="utf-8")
    fixture.write_bytes(payload)
    if sorted(p.name for p in output.iterdir()) != ["index.html", "snapshot.json"]:
        raise ExportError("unexpected output files")
    return {
        "files": ["index.html", "snapshot.json"],
        "snapshot_sha256": hashlib.sha256(payload).hexdigest(),
        "html_sha256": hashlib.sha256(index.read_bytes()).hexdigest(),
        "mode": "static-only-fictional-snapshot",
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, default=Path("dist/portfolio-preview"))
    args = parser.parse_args()
    print(json.dumps(build(args.output), indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
