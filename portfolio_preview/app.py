"""Standalone read-only portfolio snapshot, not the trading gateway.

This app NEVER imports exchangeapp.api, initializes an Exchange, opens a database,
accepts user data, or serves the state of any real simulation account.
It must NOT be conflated with an approved public internet deployment.
"""
from __future__ import annotations

import hashlib
import html
import json
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse

SNAPSHOT_PATH = Path(__file__).with_name("synthetic_snapshot.json")


def _load_snapshot() -> dict:
    data = json.loads(SNAPSHOT_PATH.read_text(encoding="utf-8"))
    if data.get("mode") != "synthetic-snapshot" or data.get("schema_version") != 1:
        raise RuntimeError("unexpected preview fixture")
    accounts = data["accounts"]
    fills = data["fills"]
    postings = data["ledger"]
    if len(accounts) != 2 or len(fills) != 1 or len(postings) != 4:
        raise RuntimeError("unexpected preview accounting fixture")
    if sum(a["cash"] for a in accounts) != sum(a["seed_cash"] for a in accounts):
        raise RuntimeError("preview cash conservation failed")
    if sum(a["inventory"] for a in accounts) != sum(a["seed_inventory"] for a in accounts):
        raise RuntimeError("preview inventory conservation failed")
    fill = fills[0]
    if sum(x["delta"] for x in postings if x["asset"] == "CASH") != 0:
        raise RuntimeError("preview ledger CASH imbalance")
    if sum(x["delta"] for x in postings if x["asset"] == "ASSET") != 0:
        raise RuntimeError("preview ledger ASSET imbalance")
    if {p["account"] for p in postings} != {a["id"] for a in accounts}:
        raise RuntimeError("preview ledger accounts mismatch")
    if any(p["fill_id"] != fill["id"] for p in postings):
        raise RuntimeError("preview ledger fill mismatch")
    return data


def _page(snapshot: dict, digest: str) -> str:
    esc = lambda s: html.escape(str(s), quote=True)
    orders = "".join(
        "<tr><td>" + esc(o["id"]) + "</td><td>" + esc(o["side"].upper()) +
        "</td><td>" + esc(o["limit_price"]) + "</td><td>" +
        esc(o["remaining"]) + "</td><td>" + esc(o["status"]) + "</td></tr>"
        for o in snapshot["orders"]
    )
    balances = "".join(
        "<tr><td>" + esc(a["id"]) + "</td><td>" + esc(a["cash"]) +
        "</td><td>" + esc(a["inventory"]) + "</td></tr>"
        for a in snapshot["accounts"]
    )
    fills = "".join(
        "<tr><td>" + esc(f["id"]) + "</td><td>" + esc(f["buyer"]) +
        " / " + esc(f["seller"]) + "</td><td>" + esc(f["price"]) +
        "</td><td>" + esc(f["quantity"]) + "</td></tr>"
        for f in snapshot["fills"]
    )
    # No JavaScript, remote fonts, external assets, cookies or web sockets.
    return """<!doctype html>
<html lang="en"><head><meta charset="utf-8"/>
<meta name="viewport" content="width=device-width,initial-scale=1"/>
<title>TradeLoop — Fictional Trading Snapshot</title>
<style>
:root{font-family:system-ui,-apple-system,sans-serif;color-scheme:dark}
body{background:#0c1526;color:#e7eefb;margin:0;line-height:1.6}
main{max-width:1060px;margin:auto;padding:36px 22px 64px}
h1{font-size:clamp(2rem,5vw,3rem);line-height:1.12;margin:.3em 0}
h2{font-size:1.2rem;margin:0 0 13px}
.muted{color:#b0bfd6}.top{display:flex;justify-content:space-between;gap:18px;flex-wrap:wrap}
.kicker{letter-spacing:.14em;text-transform:uppercase;font-size:.8rem;color:#74d0f1}
.tag{border:1px solid #637895;border-radius:24px;padding:6px 13px;color:#d9e6fb;white-space:nowrap;align-self:start}
.cards{display:grid;grid-template-columns:repeat(auto-fit,minmax(160px,1fr));gap:16px;margin:30px 0}
.card,.section{background:#17253b;border:1px solid #33445d;border-radius:16px;padding:20px}
.big{font-size:2.1rem;font-weight:750;line-height:1.2;margin:8px 0}
.sections{display:grid;grid-template-columns:repeat(auto-fit,minmax(320px,1fr));gap:18px}
table{width:100%;border-collapse:collapse;font-size:.94rem}
th{text-align:left;color:#a9bdd5;font-weight:600}
td,th{padding:11px 8px;border-bottom:1px solid #34445d}
.table-wrap{overflow:auto}
a{color:#8ed9ff;text-underline-offset:3px}a:focus-visible{outline:3px solid #8ed9ff;outline-offset:4px;border-radius:3px}
.skip{position:absolute;left:-100vw;top:8px;padding:10px;background:#fff;color:#000;z-index:5}.skip:focus{left:12px}
.arch{list-style:none;display:flex;gap:10px;flex-wrap:wrap;margin:0;padding:0}.arch li{background:#223553;border:1px solid #4a6385;border-radius:10px;padding:11px 13px;flex:1 1 145px}
.proof{padding-left:20px}.proof li{margin-bottom:9px}footer{margin-top:25px;color:#b0bfd6;font-size:.9rem}
@media(prefers-reduced-motion:reduce){*,*:before,*:after{scroll-behavior:auto!important;animation:none!important;transition:none!important}}
</style></head><body><a class="skip" href="#main">Skip to main content</a><main id="main">
<div class="top"><div><div class="kicker">TradeLoop / Portfolio demo</div>
<h1>Inside a trading &amp; settlement simulator</h1>
<p class="muted">A frozen, synthetic snapshot illustrating price-time matching and balanced ledger postings.</p></div>
<div class="tag">READ-ONLY · NO LIVE TRADING</div></div>
<div class="cards"><div class="card"><div class="muted">Instrument</div>
<div class="big">""" + esc(snapshot["instrument"]) + """</div></div>
<div class="card"><div class="muted">Simulated fills</div><div class="big">""" + esc(len(snapshot["fills"])) + """</div></div>
<div class="card"><div class="muted">Ledger entries</div><div class="big">""" + esc(len(snapshot["ledger"])) + """</div></div>
<div class="card"><div class="muted">Ledger balance</div><div class="big">0 net</div></div></div>
<section class="section" aria-labelledby="architecture-title" style="margin-bottom:18px">
<h2 id="architecture-title">How the actual simulator is designed</h2>
<p class="muted">This diagram describes the repository's local engineering system, not a running backend behind this page.</p>
<ol class="arch" aria-label="TradeLoop architecture">
<li><strong>React + TypeScript</strong><div class="muted">Order-entry terminal</div></li>
<li><strong>FastAPI</strong><div class="muted">Simulated admission and risk checks</div></li>
<li><strong>C++17</strong><div class="muted">Price-time matching</div></li>
<li><strong>PostgreSQL</strong><div class="muted">Opt-in transactional fictional ledger</div></li>
<li><strong>Kafka / Redpanda</strong><div class="muted">At-least-once events and idempotent projection</div></li>
</ol></section>
<div class="sections">
<section class="section"><h2>Orders</h2><div class="table-wrap"><table><caption class="muted">Synthetic resting and completed orders</caption><thead>
<tr><th>ID</th><th>Side</th><th>Limit</th><th>Remaining</th><th>Status</th></tr></thead><tbody>""" + orders + """</tbody></table></div></section>
<section class="section"><h2>Fills</h2><div class="table-wrap"><table><caption class="muted">Fictional executed trade</caption><thead>
<tr><th>ID</th><th>Counterparties</th><th>Price</th><th>Qty</th></tr></thead><tbody>""" + fills + """</tbody></table></div></section>
<section class="section"><h2>Fictional balances</h2><div class="table-wrap"><table><caption class="muted">Synthetic balances after one trade</caption><thead>
<tr><th>Account</th><th>Cash</th><th>Units</th></tr></thead><tbody>""" + balances + """</tbody></table></div></section>
<section class="section"><h2>Technical evidence</h2><p>This display does not execute orders.
Matching, durability, Kafka delivery and replay are covered separately by reproducible CI tests.</p>
<p><a href="/api/preview">View sanitized fixture JSON</a></p>
<p><a href="https://github.com/olabs123-hue/TradeLoop">Explore the complete source code</a></p>
<p><a href="https://github.com/olabs123-hue/TradeLoop/blob/main/docs/MEASUREMENTS_HISTORY.md">Read measured results and supporting evidence</a></p>
<p><a href="https://github.com/olabs123-hue/TradeLoop/blob/main/docs/PHASE_ACCEPTANCE.md">Review verification and limitations by phase</a></p>
</section>
</div><section class="section" aria-labelledby="proof-title" style="margin-top:18px"><h2 id="proof-title">Verified engineering experiments</h2>
<p class="muted">Independent automated runs, not metrics generated by this static page or public deployment service.</p>
<ul class="proof"><li><a href="https://github.com/olabs123-hue/TradeLoop/actions/runs/45859383584">Matching engine tests and restricted allocation benchmark</a></li>
<li><a href="https://github.com/olabs123-hue/TradeLoop/actions/runs/45859859261">Kafka / PostgreSQL integration and reconciliation</a></li>
<li><a href="https://github.com/olabs123-hue/TradeLoop/actions/runs/45860886900">Disposable crash, rollback and recovery experiments</a></li></ul>
<p class="muted">No production SLO or audit certification is claimed. Zero intercepted C++ allocation calls applies only to a separate bounded matching prototype under its specified synthetic test.</p>
</section><footer>All balances and identities are fictional. No registration, funding,
order submission, WebSocket access, broker connection, or database connection.
Fixture SHA-256: <code>""" + esc(digest[:16]) + """…</code>.</footer>
</main></body></html>"""


def create_preview_app() -> FastAPI:
    snapshot = _load_snapshot()
    encoded = json.dumps(snapshot, separators=(",", ":"), sort_keys=True).encode()
    digest = hashlib.sha256(encoded).hexdigest()
    page = _page(snapshot, digest)
    app = FastAPI(
        title="TradeLoop — Static Fictional Snapshot",
        openapi_url=None, docs_url=None, redoc_url=None,
    )

    @app.middleware("http")
    async def security_headers(request: Request, call_next):
        response = await call_next(request)
        response.headers["Content-Security-Policy"] = (
            "default-src 'none'; style-src 'unsafe-inline'; "
            "connect-src 'none'; img-src 'none'; frame-ancestors 'none'; "
            "base-uri 'none'; form-action 'none'"
        )
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["X-Frame-Options"] = "DENY"
        response.headers["Referrer-Policy"] = "no-referrer"
        response.headers["Cache-Control"] = "no-store"
        return response

    @app.get("/", include_in_schema=False)
    def home():
        return HTMLResponse(page)

    @app.get("/health", include_in_schema=False)
    def health():
        return {"status": "ok", "mode": "static-fictional-snapshot"}

    @app.get("/api/preview", include_in_schema=False)
    def preview():
        return JSONResponse(json.loads(encoded))

    return app


app = create_preview_app()
