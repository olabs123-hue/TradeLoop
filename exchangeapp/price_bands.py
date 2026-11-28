"""Single-symbol SIM price collar for the bounded local trading simulator.

The present app has one order book, not a multi-symbol exchange. A new
symbol requires its own persistent book and session before it can be enabled.
The exact same two integer limits are passed to the bounded C++ process.
"""
from __future__ import annotations

import os

MAX_GRID_TICKS = 4096
MAX_SESSION_UNIQUE_IDS = 100000
MAX_RESTING = 512
DEFAULT_SYMBOL = "SIM"


def configured_band(symbol: str = DEFAULT_SYMBOL) -> tuple[int, int]:
    if symbol != DEFAULT_SYMBOL:
        raise ValueError("unsupported symbol; only SIM is configured")
    try:
        low = int(os.getenv("TRADELOOP_PRICE_LOW", "1"))
        high = int(os.getenv("TRADELOOP_PRICE_HIGH", "4096"))
    except ValueError as exc:
        raise ValueError("invalid SIM price band configuration") from exc
    if low < 1 or high < low or high - low >= MAX_GRID_TICKS:
        raise ValueError("SIM price band must contain 1..4096 positive ticks")
    return low, high


def is_bounded_binary(binary: str) -> bool:
    from pathlib import Path
    return Path(binary).name == "bounded_matching_session"


def validate_limit_price(price: int, symbol: str = DEFAULT_SYMBOL) -> None:
    low, high = configured_band(symbol)
    if not low <= price <= high:
        raise ValueError("price outside band")
