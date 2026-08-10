# CHANGE_SUMMARY
# 2026-08-09  kilo
#   - Implemented PositionManager tracking position slots and accumulating fills.
# 2026-08-10  qa-agent
#   - Refactored long lines and hoisted pnl_per_unit to satisfy ruff E501.
#   - Clarified on_position_snapshot docstring and extracted snap_symbol helper.
# WHY: Lint cleanliness; no semantic change.

"""Position lifecycle manager."""

from __future__ import annotations

from dataclasses import dataclass, field

from execution_kernel.types import Direction, FillEvent, PositionSnapshot


@dataclass(slots=True)
class PositionSlot:
    """State for a single strategy position slot.

    CHANGE_SUMMARY
    2026-08-10  swarm_impl
      - Added optional ``account_id`` so reconciliation can attribute internal
        slots to accounts without building fake proxy objects.
    WHY: ReconcilerActor builds PositionSlot views from kernel strategy slots;
         carrying the account id keeps discrepancy attribution broker-consistent.
    """

    slot_id: str
    symbol: str
    side: Direction | None = None
    qty: int = 0
    avg_entry: float = 0.0
    realized_pnl: float = 0.0
    fills: list[FillEvent] = field(default_factory=list)
    account_id: str = ""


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
            slot = PositionSlot(
                slot_id=slot_id,
                symbol=fill.symbol or str(fill.contract_id or ""),
            )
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
            long_and_buy = slot.side == Direction.LONG and fill_is_buy
            short_and_sell = slot.side == Direction.SHORT and not fill_is_buy
            is_same_side = long_and_buy or short_and_sell
            if is_same_side:
                new_qty = slot.qty + fill_qty
                slot.avg_entry = (
                    slot.avg_entry * slot.qty + fill_price * fill_qty
                ) / new_qty
                slot.qty = new_qty
            else:
                if slot.side == Direction.LONG:
                    pnl_per_unit = fill_price - slot.avg_entry
                else:
                    pnl_per_unit = slot.avg_entry - fill_price
                if fill_qty <= slot.qty:
                    # Closing partial or full
                    slot.realized_pnl += pnl_per_unit * fill_qty
                    slot.qty -= fill_qty
                    if slot.qty == 0:
                        slot.side = None
                        slot.avg_entry = 0.0
                else:
                    # Closing full and reversing
                    slot.realized_pnl += pnl_per_unit * slot.qty
                    reversed_qty = fill_qty - slot.qty
                    slot.side = Direction.LONG if fill_is_buy else Direction.SHORT
                    slot.qty = reversed_qty
                    slot.avg_entry = fill_price

    def on_position_snapshot(self, snap: PositionSnapshot) -> None:
        """Reconcile internal slot state against broker truth.

        Because a broker snapshot does not carry a slot_id, we only override
        state when exactly one tracked slot maps to the snapshot symbol.
        """
        snap_symbol = snap.symbol or str(snap.contract_id or "")
        matching_slots = [s for s in self._slots.values() if s.symbol == snap_symbol]
        if len(matching_slots) == 1:
            slot = matching_slots[0]
            slot.qty = snap.size
            slot.avg_entry = snap.average_price
            slot.side = snap.direction
            if slot.qty == 0:
                slot.side = None
                slot.avg_entry = 0.0


__all__ = ["PositionManager", "PositionSlot"]
