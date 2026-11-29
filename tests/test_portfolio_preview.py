"""The isolated portfolio preview must never expose an order API."""
from fastapi.testclient import TestClient
from portfolio_preview.app import create_preview_app

def test_preview_is_static_and_read_only():
    app = create_preview_app()
    client = TestClient(app)
    fixture = client.get("/api/preview")
    assert fixture.status_code == 200
    assert fixture.json()["mode"] == "synthetic-snapshot"
    assert len(fixture.json()["ledger"]) == 4
    assert client.get("/health").json()["mode"] == "static-fictional-snapshot"
    html = client.get("/")
    assert html.status_code == 200
    assert "READ-ONLY" in html.text
    assert "DemoBuyer" in html.text
    assert "<script" not in html.text.lower()
    assert 'href="#main"' in html.text
    assert 'aria-label="TradeLoop architecture"' in html.text
    assert "Verified engineering experiments" in html.text
    assert "docs/MEASUREMENTS_HISTORY.md" in html.text
    assert html.headers["x-frame-options"] == "DENY"
    assert "frame-ancestors 'none'" in html.headers["content-security-policy"]
    assert html.headers["cache-control"] == "no-store"

def test_mutations_and_real_exchange_endpoints_are_inaccessible():
    client = TestClient(create_preview_app())
    for route in (
        "/api/accounts", "/api/orders", "/api/orders/1/cancel",
        "/api/auth/register", "/api/auth/login", "/api/demo/chaos-audit",
        "/api/state", "/metrics", "/docs", "/openapi.json",
        "/api/replay-audit", "/api/invariant-audit",
    ):
        assert client.get(route).status_code == 404, route
        assert client.post(route, json={"account":"Evil","cash":9999}).status_code == 404, route
    assert client.post("/api/preview",json={}).status_code == 405
    assert client.post("/",json={}).status_code == 405
    assert client.put("/api/preview",json={}).status_code == 405
    assert client.delete("/api/preview").status_code == 405
    # Exactly three explicit GET routes: no mounted assets or WebSocket.
    routes = {(route.path, tuple(sorted(route.methods or ())))
              for route in client.app.routes}
    assert routes == {
        ("/", ("GET",)),
        ("/health", ("GET",)),
        ("/api/preview", ("GET",)),
    }

def test_balanced_synthetic_fixture():
    data = TestClient(create_preview_app()).get("/api/preview").json()
    for asset in ("CASH","ASSET"):
        assert sum(post["delta"] for post in data["ledger"]
                   if post["asset"] == asset) == 0
    accounts = data["accounts"]
    assert sum(a["cash"] for a in accounts) == sum(a["seed_cash"] for a in accounts)
    assert sum(a["inventory"] for a in accounts) == sum(a["seed_inventory"] for a in accounts)
