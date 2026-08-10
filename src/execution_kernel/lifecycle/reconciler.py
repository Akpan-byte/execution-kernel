# CHANGE_SUMMARY
# 2026-08-09  kilo
#   - Implemented Reconciler

"""Broker-vs-internal reconciliation engine."""

from __future__ import annotations

from dataclasses import dataclass

from execution_kernel.types import PositionSnapshot, WorkingOrder
from execution_kernel.lifecycle.position_manager import PositionSlot


@dataclass(frozen=True, slots=True)
class ReconcileDiscrepancy:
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
        for slot in internal_slots:
            if slot.qty > 0:
                internal_map[slot.symbol] = slot
                
        # 1. Check broker positions (Ghost positions or mismatch)
        for sym, snap in broker_map.items():
            if snap.size == 0:
                continue
            slot = internal_map.get(sym)
            if not slot:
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
                if slot.qty != snap.size:
                    discrepancies.append(
                        ReconcileDiscrepancy(
                            slot_id=slot.slot_id,
                            symbol=sym,
                            account_id=str(snap.account_id),
                            discrepancy_type="POSITION_QTY",
                            internal_value=str(slot.qty),
                            broker_value=str(snap.size),
                        )
                    )
                elif slot.side and snap.direction and slot.side.name != snap.direction.name:
                    discrepancies.append(
                        ReconcileDiscrepancy(
                            slot_id=slot.slot_id,
                            symbol=sym,
                            account_id=str(snap.account_id),
                            discrepancy_type="POSITION_DIRECTION",
                            internal_value=slot.side.name,
                            broker_value=snap.direction.name,
                        )
                    )

        # 2. Check internal positions missing from broker
        for sym, slot in internal_map.items():
            if sym not in broker_map or broker_map[sym].size == 0:
                discrepancies.append(
                    ReconcileDiscrepancy(
                        slot_id=slot.slot_id,
                        symbol=sym,
                        account_id="", # Unknown if broker has no snapshot
                        discrepancy_type="POSITION_QTY",
                        internal_value=str(slot.qty),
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
