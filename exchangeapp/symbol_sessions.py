"""Opt-in local multi-symbol simulator with STRICTLY isolated books and ledgers.

Each symbol gets a separate SQLite file, independent order ID sequence,
account balances, command history and price collar. No shared cash wallet,
cross-symbol matching, shared Kafka topic or production trade routing.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import re

from .core import Exchange
from .price_bands import validate_band_pair, is_bounded_binary

SYMBOL = re.compile(r"^[A-Z][A-Z0-9]{0,11}$")


def parse_symbol_bands(raw: str) -> dict[str,tuple[int,int]]:
    try:
        document=json.loads(raw)
    except (ValueError, TypeError) as exc:
        raise ValueError("symbol bands must be valid JSON") from exc
    if not isinstance(document,dict) or not 1 <= len(document) <= 16:
        raise ValueError("configure between 1 and 16 symbols")
    result={}
    for name, limits in document.items():
        if not isinstance(name,str) or not SYMBOL.fullmatch(name):
            raise ValueError("invalid uppercase symbol")
        if isinstance(limits,dict):
            if set(limits) != {"reference_tick","radius_ticks"}:
                raise ValueError("symbol collar needs reference_tick and radius_ticks")
            ref, radius = limits["reference_tick"], limits["radius_ticks"]
            if type(ref) is not int or type(radius) is not int or radius < 0:
                raise ValueError("invalid reference/radius ticks")
            result[name]=validate_band_pair(ref-radius, ref+radius)
        elif isinstance(limits,list) and len(limits)==2:
            result[name]=validate_band_pair(*limits)
        else:
            raise ValueError("each symbol needs [low,high] or reference +/- radius")
    return result


class IsolatedSymbolSessions:
    def __init__(self, root: str | Path, bands: dict[str,tuple[int,int]],
                 matcher: str | None = None):
        self.root=Path(root).resolve()
        if not self.root.is_dir():
            raise ValueError("isolated symbol session directory must already exist")
        if not isinstance(bands,dict) or not 1 <= len(bands) <= 16:
            raise ValueError("invalid symbol session count")
        self.bands={}
        self.sessions={}
        for symbol, band in bands.items():
            if not isinstance(symbol,str) or not SYMBOL.fullmatch(symbol):
                raise ValueError("invalid uppercase symbol")
            if not isinstance(band,tuple) or len(band)!=2:
                raise ValueError("invalid symbol band")
            self.bands[symbol]=validate_band_pair(*band)
        binary = str(matcher or os.getenv(
            "TRADELOOP_MATCHER", "./build/bounded_matching_session"))
        if not is_bounded_binary(binary):
            raise ValueError("isolated multi-symbol API requires bounded matcher")
        # Each independent Exchange owns a separate persistent book/ledger.
        # Do not use the same SQLite file for two configured symbols.
        for symbol in sorted(self.bands):
            name=f"symbol_{symbol}.sqlite3"
            target=self.root / name
            if target.is_symlink():
                raise ValueError("symbol database must not be a symlink")
            self.sessions[symbol]=Exchange(
                str(target), binary, price_band=self.bands[symbol])

    def exchange(self,symbol: str) -> Exchange:
        if symbol not in self.sessions:
            raise ValueError("unknown configured symbol")
        return self.sessions[symbol]

    def status(self):
        return {
            "symbols": {s:{"low_tick":b[0],"high_tick":b[1]}
                        for s,b in self.bands.items()},
            "book_isolation": "one SQLite command history and ledger per symbol",
            "cross_symbol_balances": False,
            "public_trading_enabled": False,
        }
