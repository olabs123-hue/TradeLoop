# TradeLoop static portfolio preview — local demonstration only

This is a **separate, static, GET-only FastAPI application** for presenting fictional snapshots to recruiters. It does not import or initialize `exchangeapp.api`, the actual trading engine, or PostgreSQL/SQLite brokers; it cannot accept orders, deposits, registration or WebSocket connections.

## Local preview

```bash
python -m pip install fastapi==0.115.6 uvicorn==0.32.1
python -m uvicorn portfolio_preview.app:app --host 127.0.0.1 --port 8765
# open http://127.0.0.1:8765
```

Routes: `GET /` serves a small HTML dashboard; `GET /api/preview` returns an immutable, synthetic demo fixture; `GET /health` reports whether the fixture passed startup validation. No OpenAPI, Swagger UI, login, user-input routes, sockets, admin API, telemetry, or remote dependencies are enabled. An explicit Content Security Policy disables script, connections and framing. This is not a substitute for a reverse-proxy/firewall review.

The sample snapshot illustrates two fictional accounts, one fill, four balancing cash/asset ledger entries and one remaining seller quantity. The fixture is deliberately hand-curated (not a running backend or live market feed); the application validates simple cash/inventory conservation and both asset ledgers on import. It does not claim the deployed state is the output of an actual order execution or reproducible live settlement.

Run `python -m pytest tests/test_portfolio_preview.py -q` to verify read-only routes, security headers, mock financial invariants and absence of trading endpoints.

## Important release restriction

**Do not deploy to Render or another public host yet.** The full trading gateway explicitly blocks public deployments and is unaffected by this preview. Although this isolated app has a smaller attack surface, publishing any new service requires a specific configuration/security review, including host routing, TLS, user tracking, abusive requests and information disclosure, plus a tested staging URL. The requested `tradeloop-olabs123.onrender.com` address has not been provisioned or verified.

CV: use the GitHub repository; do not list the preview as live until a separately approved deployment is actually accessible and checked.
