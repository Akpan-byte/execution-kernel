# CHANGE_SUMMARY
# 2026-08-09  kilo
#   - Implemented PositionManager tracking position slots and accumulating fills.

"""Position lifecycle manager."""

from __future__ import annotations

from dataclasses import dataclass, field
from execution_kernel.types import FillEvent, PositionSnapshot, Direction, OrderSide

@dataclass(slots=True)
class PositionSlot:
    """State for a single strategy position slot."""
    slot_id: str
    symbol: str
    side: Direction | None = None
    qty: int = 0
    avg_entry: float = 0.0
    realized_pnl: float = 0.0
    fills: list[FillEvent] = field(default_factory=list)


@dataclass(slots=True)
class PositionManager:
    """Manages position slots and PnL."""

    kernel_id: str = ""
    _slots: dict[str, PositionSlot] = field(default_factory=dict)

    def get_slot(self, slot_id: str) -> PositionSlot | None:
        """Return the slot state if it exists."""
        return self._slots.get(slot_id)

    def all_slots(self) -> list[PositionSlot]:
        """Return all tracked slots."""
        return list(self._slots.values())

    def on_fill(self, fill: FillEvent) -> None:
        """Update slot qty, average price, and realized PnL from a new fill."""
        slot_id = fill.tags.get("slot_id")
        if not slot_id:
            return

        slot = self._slots.get(slot_id)
        if not slot:
            slot = PositionSlot(slot_id=slot_id, symbol=fill.symbol or str(fill.contract_id or ""))
            self._slots[slot_id] = slot

        slot.fills.append(fill)

        fill_qty = fill.qty
        fill_price = fill.price
        fill_is_buy = fill.is_buy

        if slot.qty == 0:
            slot.side = Direction.LONG if fill_is_buy else Direction.SHORT
            slot.qty = fill_qty
            slot.avg_entry = fill_price
        else:
            is_same_side = (slot.side == Direction.LONG and fill_is_buy) or (slot.side == Direction.SHORT and not fill_is_buy)
            if is_same_side:
                new_qty = slot.qty + fill_qty
                slot.avg_entry = (slot.avg_entry * slot.qty + fill_price * fill_qty) / new_qty
                slot.qty = new_qty
            else:
                if fill_qty <= slot.qty:
                    # Closing partial or full
                    pnl_per_unit = (fill_price - slot.avg_entry) if slot.side == Direction.LONG else (slot.avg_entry - fill_price)
                    slot.realized_pnl += pnl_per_unit * fill_qty
                    slot.qty -= fill_qty
                    if slot.qty == 0:
                        slot.side = None
                        slot.avg_entry = 0.0
                else:
                    # Closing full and reversing
                    pnl_per_unit = (fill_price - slot.avg_entry) if slot.side == Direction.LONG else (slot.avg_entry - fill_price)
                    slot.realized_pnl += pnl_per_unit * slot.qty
                    reversed_qty = fill_qty - slot.qty
                    slot.side = Direction.LONG if fill_is_buy else Direction.SHORT
                    slot.qty = reversed_qty
                    slot.avg_entry = fill_price

    def on_position_snapshot(self, snap: PositionSnapshot) -> None:
        """Reconcile internal slot state against broker truth."""
        # For now, simplistic reconciliation: if snapshot is for a tracked slot symbol,
        # we could check if it drifts. But the requirement is just to reconcile slot vs broker truth.
        # It's tricky to map a single snapshot to a specific slot_id without tags.
        # Assuming broker snapshot overrides if there's only one slot for the symbol.
        
        # We will iterate through slots with this symbol. 
        # If there's exactly one slot with this symbol, we can update it if it drifts.
        matching_slots = [s for s in self._slots.values() if s.symbol == (snap.symbol or str(snap.contract_id or ""))]
        if len(matching_slots) == 1:
            slot = matching_slots[0]
            slot.qty = snap.size
            slot.avg_entry = snap.average_price
            slot.side = snap.direction
            if slot.qty == 0:
                slot.side = None
                slot.avg_entry = 0.0


__all__ = ["PositionManager", "PositionSlot"]
