# TradeLoop read-only recruiter preview — deployment runbook

The TradeLoop trading application is **not approved for public hosting**. This deployment publishes only two **offline, fictional** files, `index.html` and `snapshot.json`. The snapshot contains no actual customers, account API, matching process, database, Kafka client, cookies, forms, JavaScript, WebSocket, or credentials.

## Current observed state (15 December 2026)

- Render workspace: **My Workspace**, static-site service `tradeloop-olabs123`, service ID `srv-dc47hidg1s2s73dib3jg`.
- Service URL: `https://tradeloop-olabs123.onrender.com`.
- Connected GitHub repository: `olabs123-hue/TradeLoop`, branch `main`. **Automatic deployments are disabled.**
- The service's stored build command includes `python3 -m pip install --user fastapi==0.115.6` and is obsolete. The only recorded deployment, from **26 November 2026**, had Render status `build_failed`. This is **not proof of a working publicly hosted preview**.
- The GitHub project has a separate static artifact exporter and offline release audit. Running these successfully in CI does **not** publish anything to Render.

## Correct Render static-site configuration

In [the existing Render service dashboard](https://dashboard.render.com/static/srv-dc47hidg1s2s73dib3jg), under **Settings**, configure:

| Setting | Value |
|---|---|
| Service type | Static Site (leave unchanged) |
| Repository | `olabs123-hue/TradeLoop` |
| Branch | `main` |
| Root directory | repository root (leave blank) |
| Build command | `bash scripts/build_render_preview.sh` |
| Publish directory | `dist/portfolio-preview` |
| Automatic deploy | Off, unless deliberately enabled after safety review |

**Why this matters:** the former build command used `pip install --user`, which is unsuitable for the configured Render build environment. The script uses Render's normal environment, creates a fresh output directory, generates only the two fictional files, and runs a fail-closed static release audit before publishing.

## Before deploying

1. Verify the GitHub Actions `TradeLoop static portfolio preview security tests` workflow passes on the merged commit and the uploaded preview artifact contains only `index.html` and `snapshot.json`.
2. Update the **existing Render service's** build command in its Settings panel. The GitHub repository **cannot** update this setting by merely committing a script; automatic deploy is disabled.
3. Trigger a **manual deploy** from the correct current `main` commit after the build command is saved. Never deploy the authenticated/unauthenticated trading API publicly as a workaround.

## After deploying: acceptance checklist

- Render marks the current deployment `live` (not `build_failed`), with a commit SHA matching the intended `main` commit.
- Browser GET `/` returns a working HTML page containing `READ-ONLY`, `NO LIVE TRADING`, fictional data disclosures and engineering evidence.
- Browser GET `/snapshot.json` returns JSON with `mode: synthetic-snapshot` and the fictional ledger, and all postings remain balanced.
- No active order, account, user-registration, Kafka, WebSocket or payment endpoints are reachable through the static site.
- Recheck mobile layout and visible external links. A green CI test or Render deployment status alone does not verify this entire public acceptance checklist.

Do not place the hosted URL on your CV or claim an online interactive exchange until these checks have been completed; even when published, call it a **read-only fictional project preview**, not a live trading terminal.

## Local reproducibility

```bash
bash scripts/build_render_preview.sh
python3 -m http.server 8088 --directory dist/portfolio-preview
# Open http://127.0.0.1:8088
```

The command installs a pinned FastAPI dependency into the current Python environment; a clean virtual environment is recommended for local use. The GitHub Actions workflow runs the exact same build script and independently checks and audits its output.

## Bloomberg CV boundaries

The strongest evidence lives in `MEASUREMENTS.md`: the bounded preallocated C++ matcher showed median 3.306 μs **matching-only submit p99** and 433,575 **matching-only** submissions/s over its documented synthetic trials. The multi-component PostgreSQL/Kafka paced experiment reconciled 720 synthetic fills; the fault-injection test covered 60 lab trials. Do **not** describe any of these as live public platform throughput, production latency SLOs, or actual-money transactions.

The default integrated demo uses SQLite; the opt-in PostgreSQL-authoritative and Kafka projection mode is a separate experiment. Avoid collapsing those components into a single unqualified deployment claim.
