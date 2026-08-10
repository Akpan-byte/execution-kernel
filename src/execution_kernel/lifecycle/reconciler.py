# CHANGE_SUMMARY
# 2026-08-10  qa-agent
#   - Fixed mypy variable-shadowing error in ``reconcile_positions`` by renaming
#     the broker-loop variable.
#   - Added a class docstring to ``ReconcileDiscrepancy``.
#   - Hardened direction comparison: ``None`` internal sides are now surfaced as
#     a direction mismatch instead of silently passing.
#   - Filled in the missing ``account_id`` for internal-only position
#     discrepancies when the slot carries one.
# 2026-08-09  kilo
#   - Implemented Reconciler

"""Broker-vs-internal reconciliation engine."""

from __future__ import annotations

from dataclasses import dataclass

from execution_kernel.lifecycle.position_manager import PositionSlot
from execution_kernel.types import PositionSnapshot, WorkingOrder


@dataclass(frozen=True, slots=True)
class ReconcileDiscrepancy:
    """One diff between the kernel's internal view and broker-reported truth."""

    slot_id: str | None
    symbol: str
    account_id: str
    discrepancy_type: str  # 'POSITION_QTY', 'POSITION_DIRECTION', 'MISSING_ORDER', 'GHOST_POSITION'
    internal_value: str
    broker_value: str


@dataclass(slots=True)
class Reconciler:
    """Reconciles internal kernel state against broker truth."""

    kernel_id: str = ""
    _last_reconcile_ts: float = 0.0

    def reconcile_positions(
        self,
        internal_slots: list[PositionSlot],
        broker_snapshots: list[PositionSnapshot],
    ) -> list[ReconcileDiscrepancy]:
        """Compare internal slots vs broker truth. Return discrepancies."""
        discrepancies = []

        # Build map of broker snapshots by symbol
        broker_map = {}
        for snap in broker_snapshots:
            sym = snap.symbol or str(snap.contract_id or "")
            broker_map[sym] = snap

        # Build map of internal slots by symbol
        internal_map = {}
        for internal_slot in internal_slots:
            if internal_slot.qty > 0:
                internal_map[internal_slot.symbol] = internal_slot

        # 1. Check broker positions (Ghost positions or mismatch)
        for sym, snap in broker_map.items():
            if snap.size == 0:
                continue
            matched_slot = internal_map.get(sym)
            if matched_slot is None:
                discrepancies.append(
                    ReconcileDiscrepancy(
                        slot_id=None,
                        symbol=sym,
                        account_id=str(snap.account_id),
                        discrepancy_type="GHOST_POSITION",
                        internal_value="0",
                        broker_value=str(snap.size),
                    )
                )
            else:
                if matched_slot.qty != snap.size:
                    discrepancies.append(
                        ReconcileDiscrepancy(
                            slot_id=matched_slot.slot_id,
                            symbol=sym,
                            account_id=str(snap.account_id),
                            discrepancy_type="POSITION_QTY",
                            internal_value=str(matched_slot.qty),
                            broker_value=str(snap.size),
                        )
                    )
                else:
                    internal_dir = (
                        matched_slot.side.name
                        if matched_slot.side is not None
                        else str(matched_slot.side)
                    )
                    broker_dir = (
                        snap.direction.name
                        if snap.direction is not None
                        else str(snap.direction)
                    )
                    if internal_dir != broker_dir:
                        discrepancies.append(
                            ReconcileDiscrepancy(
                                slot_id=matched_slot.slot_id,
                                symbol=sym,
                                account_id=str(snap.account_id),
                                discrepancy_type="POSITION_DIRECTION",
                                internal_value=internal_dir,
                                broker_value=broker_dir,
                            )
                        )

        # 2. Check internal positions missing from broker
        for sym, internal_slot in internal_map.items():
            if sym not in broker_map or broker_map[sym].size == 0:
                account_id = str(getattr(internal_slot, "account_id", "") or "")
                discrepancies.append(
                    ReconcileDiscrepancy(
                        slot_id=internal_slot.slot_id,
                        symbol=sym,
                        account_id=account_id,
                        discrepancy_type="POSITION_QTY",
                        internal_value=str(internal_slot.qty),
                        broker_value="0",
                    )
                )

        return discrepancies

    def reconcile_orders(
        self,
        internal_orders: list[WorkingOrder],
        broker_orders: list[WorkingOrder],
    ) -> list[ReconcileDiscrepancy]:
        """Compare internal working orders vs broker truth. Return discrepancies."""
        discrepancies = []
        internal_ids = {str(o.order_id) for o in internal_orders}
        for b_order in broker_orders:
            if str(b_order.order_id) not in internal_ids:
                discrepancies.append(
                    ReconcileDiscrepancy(
                        slot_id=None,
                        symbol=b_order.symbol or str(b_order.contract_id or ""),
                        account_id=str(b_order.account_id),
                        discrepancy_type="MISSING_ORDER",
                        internal_value="Missing",
                        broker_value=str(b_order.order_id),
                    )
                )
        return discrepancies


__all__ = ["Reconciler", "ReconcileDiscrepancy"]
