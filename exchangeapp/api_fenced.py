"""Explicit local-only opt-in API for the transaction-fenced warm matcher."""
import os
from .api import create_app

if os.environ.get("TRADELOOP_PUBLIC_DEPLOYMENT","").lower() in ("1","true","yes","on"):
    raise RuntimeError("Fenced matcher demo is localhost-only")
app=create_app(fenced_matcher=True)
