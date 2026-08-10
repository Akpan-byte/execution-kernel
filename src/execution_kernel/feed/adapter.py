# CHANGE_SUMMARY
# 2026-08-09  kilo
#   - Created execution_kernel.feed.adapter re-export stub.
# WHY: Keeps the canonical MarketDataAdapter ABC in interfaces.py.

"""Market data adapter entry point."""

from __future__ import annotations

from execution_kernel.interfaces import MarketDataAdapter

__all__ = ["MarketDataAdapter"]
