# CHANGE_SUMMARY
# 2026-08-09  kilo
#   - Implemented RiskCapacity logic

"""Capacity / sizing rules enforcement."""

from __future__ import annotations

from dataclasses import dataclass, field

@dataclass(slots=True)
class RiskCapacity:
    """Enforces max-contracts and per-symbol/per-strategy capacity limits."""

    kernel_id: str = ""
    max_contracts_per_symbol: dict[str, int] = field(default_factory=dict)
    max_contracts_global: int = 20
    _current_exposure: dict[str, int] = field(default_factory=dict)

    def check_capacity(self, symbol: str, qty: int) -> tuple[bool, str]:
        current = self._current_exposure.get(symbol, 0)
        
        limit_for_symbol = self.max_contracts_per_symbol.get(symbol)
        if limit_for_symbol is not None and (current + qty) > limit_for_symbol:
            return False, f"Exceeds per-symbol limit of {limit_for_symbol}"
            
        total_exposure = sum(self._current_exposure.values())
        if total_exposure + qty > self.max_contracts_global:
            return False, f"Exceeds global limit of {self.max_contracts_global}"
            
        return True, ""

    def record_fill(self, symbol: str, qty: int, is_closing: bool) -> None:
        current = self._current_exposure.get(symbol, 0)
        if is_closing:
            self._current_exposure[symbol] = max(0, current - qty)
        else:
            self._current_exposure[symbol] = current + qty

    def current_exposure(self, symbol: str) -> int:
        return self._current_exposure.get(symbol, 0)

__all__ = ["RiskCapacity"]
