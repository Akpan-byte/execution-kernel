# CHANGE_SUMMARY
# 2026-08-09  opencode
#   - Added WiringRegistry: mapping of strategy tag -> accounts/symbols with
#     an enabled flag, plus subscription of concrete StrategyAdapter instances.
#   - Hook/unhook toggle a strategy on/off for an account; the runner consumes
#     the active wiring to decide which adapters receive bars.
# WHY: Phase 10 — the operator needs to attach/detach strategies to accounts
#      and enable/disable slots without deleting wiring state.

"""Strategy-to-account wiring registry."""

from __future__ import annotations

from dataclasses import dataclass

__all__ = ["Wiring", "WiringRegistry"]


@dataclass(frozen=True, slots=True)
class Wiring:
    """One wired (strategy_tag, account_id, symbol) triple."""

    strategy_tag: str
    account_id: str
    symbol: str
    enabled: bool = True

    @property
    def key(self) -> str:
        """Unique composite key for a wiring triple."""
        return f"{self.strategy_tag}:{self.account_id}:{self.symbol}"


class WiringRegistry:
    """Tracks which strategies run on which account/symbol and their state."""

    def __init__(self) -> None:
        self._wires: dict[str, Wiring] = {}
        self._adapters: dict[str, list[object]] = {}

    def hook(
        self, strategy_tag: str, account_id: str, symbol: str, adapter: object | None = None
    ) -> Wiring:
        """Wire a strategy to an account/symbol (idempotent), attaching an adapter."""
        wiring = Wiring(strategy_tag=strategy_tag, account_id=account_id, symbol=symbol)
        self._wires[wiring.key] = wiring
        if adapter is not None:
            self._adapters[wiring.key] = [adapter]
        return wiring

    def unhook(self, strategy_tag: str, account_id: str, symbol: str) -> bool:
        """Remove a wiring; returns False if nothing was wired."""
        key = f"{strategy_tag}:{account_id}:{symbol}"
        if key not in self._wires:
            return False
        del self._wires[key]
        self._adapters.pop(key, None)
        return True

    def set_enabled(self, strategy_tag: str, account_id: str, symbol: str, enabled: bool) -> bool:
        """Enable or disable a wired slot without deleting it."""
        key = f"{strategy_tag}:{account_id}:{symbol}"
        existing = self._wires.get(key)
        if existing is None:
            return False
        self._wires[key] = Wiring(
            strategy_tag=existing.strategy_tag,
            account_id=existing.account_id,
            symbol=existing.symbol,
            enabled=enabled,
        )
        return True

    def get(self, strategy_tag: str, account_id: str, symbol: str) -> Wiring | None:
        """Return the wiring for a triple, or None if not wired."""
        return self._wires.get(f"{strategy_tag}:{account_id}:{symbol}")

    def active(self) -> list[Wiring]:
        """All enabled wirings (the set the runner should honour)."""
        return [w for w in self._wires.values() if w.enabled]

    def all(self) -> list[Wiring]:
        """Every wiring, enabled or not, sorted by key."""
        return sorted(self._wires.values(), key=lambda w: w.key)

    def adapters_for(self, wiring: Wiring) -> list[object]:
        """Return the adapters subscribed to a wiring (usually one)."""
        return list(self._adapters.get(wiring.key, []))

    def strategy_tags(self) -> list[str]:
        """Unique strategy tags across all wirings, sorted."""
        return sorted({w.strategy_tag for w in self._wires.values()})
