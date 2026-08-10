# CHANGE_SUMMARY
# 2026-08-09  kilo
#   - Created execution_kernel.strategy.adapter re-export stub.
# WHY: Keeps the canonical StrategyAdapter ABC in interfaces.py.

"""Strategy adapter entry point."""

from __future__ import annotations

from execution_kernel.interfaces import StrategyAdapter, StrategyContext

__all__ = ["StrategyAdapter", "StrategyContext"]
