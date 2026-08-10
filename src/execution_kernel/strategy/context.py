# CHANGE_SUMMARY
# 2026-08-09  opencode
#   - Added concrete StrategyContext implementation for use by strategy
#     adapters at runtime (slot position lookups backed by the kernel). The
#     ABC lives in interfaces.py; this is the live wiring.
# WHY: Phase 8/9 — adapters need a real context object so on_bar/on_quote
#      handlers can query their slot state when deciding to emit commands.

"""Concrete strategy context bound to the execution kernel."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from execution_kernel.interfaces import StrategyContext


@dataclass(frozen=True, slots=True)
class KernelContext(StrategyContext):
    """StrategyContext backed by a live :class:`ExecutionKernel`."""

    slot_id: str
    _slots: dict[str, Any] = None  # type: ignore[assignment]

    async def get_position(self) -> Any:
        """Return the current position for this slot, if any."""
        slot = self._slots.get(self.slot_id) if self._slots else None
        if slot is None:
            return None
        return {
            "side": slot.side.value if slot.side else None,
            "qty": slot.qty,
            "avg_entry": slot.avg_entry,
            "realized_pnl": slot.realized_pnl,
        }

    async def get_orders(self) -> list[Any]:
        """Return working orders attributed to this slot (stub)."""
        return []


__all__ = ["KernelContext"]

