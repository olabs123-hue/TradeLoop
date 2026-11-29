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

project summary: use the GitHub repository; do not list the preview as live until a separately approved deployment is actually accessible and checked.

## Portable static preview artifact (new, not deployed)

The alternative `portfolio_preview.export_static` builds **only two files** using the checked-in fictional fixture. The result has **no FastAPI process, order endpoints, database service, JavaScript, WebSockets, or remote assets at runtime**:

```bash
python -m pip install fastapi==0.115.6
python -m portfolio_preview.export_static --output dist/portfolio-preview
# Open dist/portfolio-preview/index.html locally.
# The "View sanitized fixture JSON" link resolves to snapshot.json.
```

The builder validates the snapshot, uses a deterministic output, rejects nonempty output directories (preventing accidentally packaging leftover secrets), verifies the original dynamic link is replaced with a relative static link, and checks for active HTML elements and JavaScript/data URLs. A separate regression suite verifies the exact two-file output and deterministic contents.

`.github/workflows/portfolio-preview.yml` runs those checks and uploads `tradeloop-static-preview` as a GitHub Actions **downloadable workflow artifact**, with a 30-day retention. An artifact is **not a public website**. GitHub Pages deployment, Render provisioning, custom domains, server access and production-style request handling have deliberately not been enabled.

This static build reduces the operational attack surface compared with hosting FastAPI, but further review is still necessary before an optional public static publication; in particular, evaluate content disclosure, GitHub Pages visibility, branding/claims, HTTPS and repository policy. No approval to deploy the trading exchange is implied.

## Recruiter-facing architecture and evidence presentation

The isolated HTML preview now includes a text-based architecture walkthrough (React/TypeScript terminal, FastAPI gateway, C++17 matcher, optional PostgreSQL primary and Kafka/Redpanda projection) and direct links to the actual matching, integration and crash/recovery GitHub Actions runs. The linked measurements apply to their explicitly scoped experiments, **not** to this static fixture.

Accessibility additions include a keyboard-visible skip link, visible focus outlines, semantic table captions, a labeled architecture sequence and reduced-motion styling. There is no client-side JavaScript, user tracking, live data connection or new write endpoint. Both the local FastAPI view and exported static HTML are checked in CI.

Before publishing to any public site, separately verify hosting permissions and security controls. This upgrade changes neither the trading gateway nor its explicit public-deployment restriction.

## Prepublication offline release audit

For the exported two-file preview, run:

```bash
python -m portfolio_preview.export_static --output dist/portfolio-preview
python -m portfolio_preview.release_audit --directory dist/portfolio-preview
```

The release auditor fails on unexpected files or symlinks, script/form/iframe elements, inline event handlers, remote images or unapproved external hosts, live trading API paths, credential markers, broken skip links, missing simulation disclosures, or an unbalanced synthetic ledger. It reports SHA-256 fingerprints for `index.html` and `snapshot.json`. The CI preview workflow runs this audit **before** uploading the artifact.

**Limitations:** This is a source/artifact inspection only; it does not check hosting provider settings, deployed HTTP response headers, TLS configuration, caching, origin restrictions, content-security policy at the web server, external link availability or abuse prevention. It is not a penetration test and does not authorize publication. The artifact is still available through GitHub Actions, and the full trading gateway must not be exposed publicly.

## Desktop/mobile browser quality gate (offline)

The preview workflow now runs a second, isolated Chromium job to render the **exported static files**, rather than testing only the HTML source. `tools/preview_browser_smoke.py` opens `file://` snapshots in desktop (1440×900) and mobile (390×844) viewports. It blocks and records HTTP(S) network requests, checks that the main title and supporting engineering evidence appear, verifies three accessible data tables and the keyboard skip link, confirms no page-level horizontal overflow, and opens the exported local JSON fixture link. The job preserves `desktop.png` and `mobile.png` as downloadable GitHub Actions artifacts for manual visual inspection.

This is an automated visual smoke test, not a complete WCAG audit or proof that the design has no contrast/readability defects. It does not test a hosted URL, web server headers, HTTPS, CDN controls or full keyboard-only navigation. **No deployment is performed.**
