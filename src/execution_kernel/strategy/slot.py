# CHANGE_SUMMARY
# 2026-08-09  kilo
#   - Created execution_kernel.strategy.slot stub.
# WHY: StrategySlot is the state machine for one (account, symbol, tag) tuple.
#
# 2026-08-09  opencode
#   - Replaced the frozen dataclass stub with a real slot state machine.
#   - Added explicit states (FLAT, ENTERING, WORKING, FLATTENING, EXITED),
#     position qty/avg-entry tracking, pending action count, and a guard that
#     rejects orders when a slot is already in a pending transition.
# 2026-08-09  opencode
#   - Added abort_entry_attempt() and abort_flatten_attempt() so the kernel can
#     roll back slot state when a broker placement/close fails, preventing the
#     slot from being stuck ENTERING or permanently busy.
# 2026-08-10  qa-agent
#   - Fixed realized-PnL sign for short positions in mark_entry_acked(): exits
#     now use direction.sign so short profits are credited correctly.
#   - Made abort_flatten_attempt() reset FLATTENING -> WORKING so callers do not
#     have to mutate _state directly.
# WHY: Short PnL was direction-inverted, and flatten-failure rollback should be
#      encapsulated in the slot state machine.

"""Strategy slot state machine.

A ``StrategySlot`` is the per-(account, symbol, strategy_tag) unit of state.
The kernel routes every :class:`StrategyCommand` through its owning slot, and
the slot rejects commands that would violate the lifecycle (e.g. a second
entry while an entry is still in flight).
"""

from __future__ import annotations

from dataclasses import dataclass

from execution_kernel.types import Direction, Side


class SlotState(str):
    """Canonical slot lifecycle states."""

    FLAT = "FLAT"
    ENTERING = "ENTERING"
    WORKING = "WORKING"
    FLATTENING = "FLATTENING"
    EXITED = "EXITED"


@dataclass(slots=True)
class StrategySlot:
    """State machine for one (account, symbol, strategy_tag) tuple."""

    slot_id: str
    account_id: str = ""
    symbol: str = ""
    strategy_tag: str = ""
    side: Direction | None = None
    qty: int = 0
    avg_entry: float = 0.0
    realized_pnl: float = 0.0
    _state: str = SlotState.FLAT
    _pending_actions: int = 0

    @property
    def state(self) -> str:
        return self._state

    @property
    def has_position(self) -> bool:
        return self.qty > 0 and self.side is not None

    @property
    def is_busy(self) -> bool:
        return self._pending_actions > 0

    def mark_entry_sent(self) -> bool:
        if self._state != SlotState.FLAT:
            return False
        self._state = SlotState.ENTERING
        self._pending_actions += 1
        return True

    def mark_entry_acked(self, side: Side, qty: int, price: float) -> None:
        direction = Direction.from_side(side)
        if self.qty == 0:
            self.side = direction
            self.qty = qty
            self.avg_entry = price
        else:
            same_side = (
                (self.side == Direction.LONG and direction == Direction.LONG)
                or (self.side == Direction.SHORT and direction == Direction.SHORT)
            )
            if same_side:
                new_qty = self.qty + qty
                self.avg_entry = (self.avg_entry * self.qty + price * qty) / new_qty
                self.qty = new_qty
            else:
                closing_qty = min(qty, self.qty)
                # Direction-aware PnL: long exit profits when price > avg_entry;
                # short exit profits when price < avg_entry.
                assert self.side is not None
                self.realized_pnl += self.side.sign * (price - self.avg_entry) * closing_qty
                self.qty = max(0, self.qty - qty)
                if self.qty == 0:
                    self.side = None
                    self.avg_entry = 0.0

        self._pending_actions = max(0, self._pending_actions - 1)
        if self.qty > 0 and self.side is not None:
            self._state = SlotState.WORKING
        elif self.qty == 0:
            self._state = SlotState.FLAT

    def mark_flatten_sent(self) -> bool:
        if not self.has_position:
            return False
        if self._state != SlotState.WORKING:
            return False
        self._state = SlotState.FLATTENING
        self._pending_actions += 1
        return True

    def mark_flatten_complete(self, realized_pnl: float = 0.0) -> None:
        self.realized_pnl += realized_pnl
        self.side = None
        self.qty = 0
        self.avg_entry = 0.0
        self._pending_actions = max(0, self._pending_actions - 1)
        self._state = SlotState.FLAT

    def can_enter(self) -> bool:
        return self._state == SlotState.FLAT and not self.is_busy

    def can_flatten(self) -> bool:
        return self.has_position and self._state == SlotState.WORKING and not self.is_busy

    def abort_entry_attempt(self) -> None:
        """Roll back an entry transition when the broker rejects/drops it."""
        if self._state == SlotState.ENTERING:
            self._state = SlotState.FLAT
        self._pending_actions = max(0, self._pending_actions - 1)

    def abort_flatten_attempt(self) -> None:
        """Roll back state and pending-action count when a flatten request fails."""
        if self._state == SlotState.FLATTENING:
            self._state = SlotState.WORKING
        self._pending_actions = max(0, self._pending_actions - 1)

    def to_dict(self) -> dict[str, object]:
        return {
            "slot_id": self.slot_id,
            "account_id": self.account_id,
            "symbol": self.symbol,
            "strategy_tag": self.strategy_tag,
            "state": self._state,
            "side": self.side.value if self.side else None,
            "qty": self.qty,
            "avg_entry": self.avg_entry,
            "realized_pnl": self.realized_pnl,
            "pending_actions": self._pending_actions,
        }


__all__ = ["SlotState", "StrategySlot"]
