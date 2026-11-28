# Isolated local multi-symbol TradeLoop simulator

This is an **opt-in, fictional-money, SQLite-only** multi-symbol example. It is not the default `/api/orders` interface, not a shared-wallet multi-asset exchange, and not public or production-deployed. The existing PostgreSQL-primary/Kafka lab remains a separate, single-book experiment.

Each configured uppercase symbol has its **own persistent SQLite database** with an independent C++ matcher invocation, order-ID sequence, accounts, price collar, command history, fills, ledger, replay and invariant audit. Identical numeric order IDs in different symbols are therefore safe and never interchangeable.

## Start

Compile the native engines and install API dependencies, then create a local directory:

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel 2
python -m pip install -r exchangeapp/requirements.txt
mkdir -p .local-symbol-sessions
chmod 700 .local-symbol-sessions
export TRADELOOP_MULTI_ROOT="$(pwd)/.local-symbol-sessions"
export TRADELOOP_SYMBOL_BANDS='{"ALFA":{"reference_tick":100,"radius_ticks":10},"BETA":{"reference_tick":200,"radius_ticks":10}}'
uvicorn exchangeapp.api_symbols:make_app --factory --host 127.0.0.1 --port 8015
```

Each symbol's price collar is a **reference price ± N integer ticks**, supplied as `reference_tick` and `radius_ticks`. A direct `[low_tick,high_tick]` pair is also accepted for deterministic lab fixtures. The resulting book width must not exceed 4096 positive ticks.\n\nUse `/api/symbols` to inspect the two configured bands. For example, `POST /api/markets/ALFA/accounts` seeds a fictional account only in ALFA, `POST /api/markets/ALFA/orders` submits an ALFA order, and `POST /api/markets/ALFA/orders/{order_id}/cancel?account=buyer` cancels it. BETA has its own equivalent endpoints, accounts, IDs and money. Use `/api/markets/ALFA/replay-audit` and `/api/markets/ALFA/invariant-audit` to verify one symbol.

An order outside that symbol's band fails with HTTP 422 `price outside band` before matcher/ledger mutation. The band is fixed at first use and stored in that symbol's SQLite database. Restarting with a different band for an existing database refuses startup; create a deliberately new, isolated session instead. Valid symbols are uppercase ASCII letter followed by up to 11 uppercase alphanumeric characters; 1–16 symbols are supported in this opt-in local service, each with 1–4096 positive integer tick prices.

The optional `TRADELOOP_DEMO_TOKEN` protects all routes in this new demo API with an exact Bearer token. Keep access bound to `127.0.0.1`; do not use a public reverse proxy or public deployment flags. Local logins/accounts have **no production user authentication**.

## How the preallocated sparse order index works

An external positive 64-bit order ID hashes into a preallocated open-addressed table with no allocations during `submit_into`/`cancel`. Each key is retained after cancel/fill so an ID cannot be reused within the session; its table value points to a resting slot or an empty sentinel. Resting slots recycle independently from IDs. The executable caps **distinct accepted IDs at 100,000 per C++ session** and rejects further IDs without touching the order book. SQLite/PostgreSQL persistence supports signed 64-bit IDs and currently guards command history at 3,000 commands per persistent demo session.

## Tests

```bash
python -m pytest tests/test_symbol_sessions.py tests/test_bounded_default_api.py -q
ctest --test-dir build --output-on-failure
python -m benchmarks.default_bounded_5run --binary build/bounded_matching_session
```

Integration acceptance asserts ALFA and BETA cannot cross-match, their identical order IDs do not collide, their ledgers remain independent, per-symbol band rejection rolls back cleanly, and both event replays/invariant checks pass.

**Strict limitations:** independent per-symbol cash/inventory balances (no global portfolio wallet or transfers between symbols); no PostgreSQL/Kafka multi-symbol authoritative events, global cross-market risk, unbounded resting capacity, automatic session rotation, production market-data feeds, public trading or HA. The allocation benchmark covers only C++ matching operations on the preallocated bounded matcher.
