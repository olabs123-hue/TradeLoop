#!/usr/bin/env bash
# Build the explicitly read-only TradeLoop portfolio preview for Render.
# This does not start the exchange, API, database or message broker.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

# Build must be reproducible in Render's managed Python environment.
# Do not use pip --user: Render's Python environment disallows this flag.
python3 -m pip install fastapi==0.115.6

# Reject stale build products; exporter independently requires a blank directory.
rm -rf dist/portfolio-preview
python3 -m portfolio_preview.export_static --output dist/portfolio-preview
python3 -m portfolio_preview.release_audit --directory dist/portfolio-preview

# Fail if anything else would be published.
test "$(find dist/portfolio-preview -maxdepth 1 -type f | wc -l | tr -d ' ')" = "2"
test "$(find dist/portfolio-preview -mindepth 1 -maxdepth 1 -type d | wc -l | tr -d ' ')" = "0"
echo "PASS: exactly index.html and snapshot.json; audited, fictional, read-only preview"
