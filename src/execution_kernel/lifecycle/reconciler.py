# CHANGE_SUMMARY
# 2026-08-10  swarm_impl
#   - Implemented two-way reconciliation with automatic fix application.
#   - Added STALE_INTERNAL_ORDER discrepancy for orders tracked locally but
#     absent from the broker.
#   - Added apply_fixes() to flatten ghost positions, cancel unknown broker
#     orders, remove stale internal orders, and enforce an emergency-flatten
#     cooldown.
#   - Added per-discrepancy signature tracking so phantom/duplicate discrepancies
#     do not trigger repeated fix attempts within the cooldown window.
# WHY: The previous reconciler only reported drift; live prop accounts require
#      the kernel to repair drift automatically (or skip it safely when cooling
#      down) so ghost positions and orphan orders cannot accumulate.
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

import time
from dataclasses import dataclass, field
from typing import Any

from execution_kernel.lifecycle.position_manager import PositionSlot
from execution_kernel.types import PositionSnapshot, WorkingOrder


@dataclass(frozen=True, slots=True)
class ReconcileDiscrepancy:
    """One diff between the kernel's internal view and broker-reported truth."""

    slot_id: str | None
    symbol: str
    account_id: str
    # 'POSITION_QTY', 'POSITION_DIRECTION', 'MISSING_ORDER',
    # 'GHOST_POSITION', 'STALE_INTERNAL_ORDER'
    discrepancy_type: str
    internal_value: str
    broker_value: str


@dataclass(frozen=True, slots=True)
class ReconcileFixResult:
    """Result of an attempted reconciliation fix."""

    discrepancy: ReconcileDiscrepancy
    action_taken: str
    success: bool
    error_message: str | None = None


@dataclass(slots=True)
class Reconciler:
    """Reconciles internal kernel state against broker truth and repairs drift."""

    kernel_id: str = ""
    _last_reconcile_ts: float = 0.0
    emergency_flatten_cooldown_seconds: float = 60.0
    _last_fix_ts: dict[str, float] = field(default_factory=dict)
    _applied_signatures: set[str] = field(default_factory=set)

    def reconcile_positions(
        self,
        internal_slots: list[PositionSlot],
        broker_snapshots: list[PositionSnapshot],
    ) -> list[ReconcileDiscrepancy]:
        """Compare internal slots vs broker truth. Return discrepancies."""
        discrepancies: list[ReconcileDiscrepancy] = []

        # Build map of broker snapshots by symbol
        broker_map: dict[str, PositionSnapshot] = {}
        for snap in broker_snapshots:
            sym = snap.symbol or str(snap.contract_id or "")
            broker_map[sym] = snap

        # Build map of internal slots by symbol
        internal_map: dict[str, PositionSlot] = {}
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
        discrepancies: list[ReconcileDiscrepancy] = []
        internal_ids = {str(o.order_id) for o in internal_orders}
        broker_ids = {str(o.order_id) for o in broker_orders}

        # Broker orders the kernel does not know about.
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

        # Internal orders the broker no longer reports.
        for i_order in internal_orders:
            order_id = str(i_order.order_id)
            if order_id not in broker_ids:
                discrepancies.append(
                    ReconcileDiscrepancy(
                        slot_id=i_order.slot_id,
                        symbol=i_order.symbol or str(i_order.contract_id or ""),
                        account_id=str(i_order.account_id),
                        discrepancy_type="STALE_INTERNAL_ORDER",
                        internal_value=order_id,
                        broker_value="Missing",
                    )
                )

        return discrepancies

    def _discrepancy_signature(self, disc: ReconcileDiscrepancy) -> str:
        """Stable signature used to dedupe repeated fixes."""
        return (
            f"{disc.account_id}:{disc.symbol}:"
            f"{disc.discrepancy_type}:{disc.internal_value}:{disc.broker_value}"
        )

    def _is_cooling_down(self, key: str) -> bool:
        """Return True if a fix for ``key`` was recently applied."""
        last = self._last_fix_ts.get(key)
        if last is None:
            return False
        return time.monotonic() - last < self.emergency_flatten_cooldown_seconds

    async def apply_fixes(
        self,
        discrepancies: list[ReconcileDiscrepancy],
        adapter: Any,
        order_manager: Any,
    ) -> list[ReconcileFixResult]:
        """Repair discrepancies via broker RPCs and internal book updates.

        Fixes are deduplicated by signature and throttled by
        ``emergency_flatten_cooldown_seconds`` so phantom/duplicate discrepancies
        cannot spam flatten or cancel requests against a live account.
        """
        results: list[ReconcileFixResult] = []
        for disc in discrepancies:
            sig = self._discrepancy_signature(disc)
            if sig in self._applied_signatures or self._is_cooling_down(sig):
                results.append(
                    ReconcileFixResult(
                        discrepancy=disc,
                        action_taken="SKIPPED_COOLDOWN",
                        success=True,
                    )
                )
                continue

            result = await self._apply_one_fix(disc, adapter, order_manager)
            if result.success:
                self._applied_signatures.add(sig)
                self._last_fix_ts[sig] = time.monotonic()
            results.append(result)
        return results

    async def _apply_one_fix(
        self,
        disc: ReconcileDiscrepancy,
        adapter: Any,
        order_manager: Any,
    ) -> ReconcileFixResult:
        """Apply a single reconciliation fix."""
        if disc.discrepancy_type == "GHOST_POSITION":
            return await self._fix_ghost_position(disc, adapter)
        if disc.discrepancy_type == "MISSING_ORDER":
            return await self._fix_missing_order(disc, adapter)
        if disc.discrepancy_type == "STALE_INTERNAL_ORDER":
            return self._fix_stale_internal_order(disc, order_manager)
        return ReconcileFixResult(
            discrepancy=disc,
            action_taken="NOOP",
            success=True,
        )

    async def _fix_ghost_position(
        self, disc: ReconcileDiscrepancy, adapter: Any
    ) -> ReconcileFixResult:
        """Flatten a broker position the kernel does not track."""
        try:
            close = await adapter.close_position(disc.account_id, disc.symbol)
            if close.success:
                return ReconcileFixResult(
                    discrepancy=disc,
                    action_taken="FLATTEN",
                    success=True,
                    error_message=None,
                )
            return ReconcileFixResult(
                discrepancy=disc,
                action_taken="FLATTEN",
                success=False,
                error_message=close.error_message or "close_position failed",
            )
        except Exception as exc:  # noqa: BLE001
            return ReconcileFixResult(
                discrepancy=disc,
                action_taken="FLATTEN",
                success=False,
                error_message=str(exc),
            )

    async def _fix_missing_order(
        self, disc: ReconcileDiscrepancy, adapter: Any
    ) -> ReconcileFixResult:
        """Cancel a broker working order the kernel does not track."""
        try:
            cancel = await adapter.cancel_order(disc.broker_value)
            if cancel.success:
                return ReconcileFixResult(
                    discrepancy=disc,
                    action_taken="CANCEL",
                    success=True,
                    error_message=None,
                )
            return ReconcileFixResult(
                discrepancy=disc,
                action_taken="CANCEL",
                success=False,
                error_message=cancel.error_message or "cancel_order failed",
            )
        except Exception as exc:  # noqa: BLE001
            return ReconcileFixResult(
                discrepancy=disc,
                action_taken="CANCEL",
                success=False,
                error_message=str(exc),
            )

    def _fix_stale_internal_order(
        self, disc: ReconcileDiscrepancy, order_manager: Any
    ) -> ReconcileFixResult:
        """Remove an internal working order that the broker no longer reports."""
        try:
            removed = order_manager.remove_working_order(disc.internal_value)
            return ReconcileFixResult(
                discrepancy=disc,
                action_taken="REMOVE_INTERNAL_ORDER",
                success=removed,
                error_message=None if removed else "order not found in internal book",
            )
        except Exception as exc:  # noqa: BLE001
            return ReconcileFixResult(
                discrepancy=disc,
                action_taken="REMOVE_INTERNAL_ORDER",
                success=False,
                error_message=str(exc),
            )


__all__ = ["Reconciler", "ReconcileDiscrepancy", "ReconcileFixResult"]
