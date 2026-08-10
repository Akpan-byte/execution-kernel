# CHANGE_SUMMARY
# 2026-08-10  swarm_impl
#   - Fixed ``PositionSlot`` import: it lives in
#     ``execution_kernel.lifecycle.position_manager``, not ``types``.
# WHY: The actor failed to import because ``PositionSlot`` was removed from
#      ``types`` when the position-manager module became its canonical home.
#
# 2026-08-10  swarm_impl
#   - Created ReconcilerActor: applies broker-truth fixes instead of only
#     reporting discrepancies.
#   - Supports ghost-position flatten, missing-order cancel, internal-position
#     flatten, emergency-flatten cooldown, and phantom-duplicate fill ignore.
# 2026-08-10  swarm_impl
#   - Added ``STALE_INTERNAL_ORDER`` handling in ``apply_fix()`` and the
#     ``_remove_stale_internal_order`` helper so stale internal working orders
#     are removed from the order manager when the broker no longer reports them.
# WHY: The reconciler previously returned deltas only; the actor repairs drift
#      autonomously while guarding against flapping flatten loops. Stale internal
#      orders were detected but never repaired.

"""Reconciler actor that detects discrepancies and applies broker-truth fixes."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from execution_kernel.lifecycle.position_manager import PositionManager, PositionSlot
from execution_kernel.lifecycle.reconciler import ReconcileDiscrepancy, Reconciler
from execution_kernel.types import (
    CancelResult,
    CloseResult,
    FillEvent,
)

if TYPE_CHECKING:
    from execution_kernel.kernel import ExecutionKernel
    from execution_kernel.strategy.slot import StrategySlot


class FixAction:
    """Canonical names for reconciler fix outcomes."""

    GHOST_FLATTEN = "GHOST_FLATTEN"
    MISSING_ORDER_CANCEL = "MISSING_ORDER_CANCEL"
    INTERNAL_FLATTEN = "INTERNAL_FLATTEN"
    EMERGENCY_FLATTEN = "EMERGENCY_FLATTEN"
    PHANTOM_DUPLICATE_IGNORE = "PHANTOM_DUPLICATE_IGNORE"
    NOOP = "NOOP"


@dataclass(frozen=True, slots=True)
class FixResult:
    """Outcome of applying one reconciler fix."""

    action: str
    success: bool
    discrepancy_type: str = ""
    symbol: str = ""
    account_id: str = ""
    order_id: str | None = None
    closed_qty: int = 0
    emergency: bool = False
    error_message: str | None = None


@dataclass(slots=True)
class ReconcilerActor:
    """Actor that reconciles kernel state against broker truth and repairs drift.

    The actor is intentionally decoupled from the kernel at import time: it
    receives the kernel instance at runtime so the kernel can instantiate it
    without a circular import.
    """

    kernel: ExecutionKernel | None = None
    reconciler: Reconciler = field(default_factory=Reconciler)
    emergency_flatten_window_seconds: float = 60.0
    emergency_flatten_threshold: int = 3
    _fix_timestamps: dict[str, list[float]] = field(default_factory=dict, repr=False)

    # -----------------------------------------------------------------------
    # Reconciliation entry points
    # -----------------------------------------------------------------------

    async def reconcile_and_fix(
        self,
    ) -> tuple[list[ReconcileDiscrepancy], list[FixResult]]:
        """Reconcile every registered account and apply fixes.

        Returns a tuple of (discrepancies_observed, fixes_applied).
        """
        if self.kernel is None:
            return [], []

        all_discrepancies: list[ReconcileDiscrepancy] = []
        all_fixes: list[FixResult] = []
        for account_id in self.kernel.registry.account_ids():
            discrepancies, fixes = await self.reconcile_account(account_id)
            all_discrepancies.extend(discrepancies)
            all_fixes.extend(fixes)
        return all_discrepancies, all_fixes

    async def reconcile_account(
        self, account_id: str
    ) -> tuple[list[ReconcileDiscrepancy], list[FixResult]]:
        """Reconcile one account and apply fixes.

        Returns a tuple of (discrepancies_observed, fixes_applied).
        """
        if self.kernel is None:
            return [], []

        adapter = self.kernel.registry.get_adapter(account_id)
        if adapter is None:
            return [], []

        # Retry position reads briefly: TopstepX position snapshots can lag
        # behind fill events, and a premature empty read creates false discrepancies.
        broker_positions: list[Any] = []
        last_position_error: Exception | None = None
        for _ in range(10):
            try:
                broker_positions = await adapter.get_positions(account_id)
                break
            except Exception as exc:  # noqa: BLE001
                last_position_error = exc
                await asyncio.sleep(0.5)
        else:
            if last_position_error is not None:
                return [], [
                    FixResult(
                        action=FixAction.NOOP,
                        success=False,
                        discrepancy_type="BROKER_READ_ERROR",
                        symbol="",
                        account_id=account_id,
                        error_message=f"Position read failed: {last_position_error}",
                    )
                ]

        broker_orders = await adapter.get_orders(account_id)

        internal_slots = self._position_views_for_account(account_id)
        discrepancies = self.reconciler.reconcile_positions(
            internal_slots, broker_positions
        )

        internal_orders = self.kernel.order_manager.working_orders_for(account_id)
        discrepancies.extend(
            self.reconciler.reconcile_orders(internal_orders, broker_orders)
        )

        fixes = []
        for discrepancy in discrepancies:
            fixes.append(await self.apply_fix(discrepancy))
        return discrepancies, fixes

    # -----------------------------------------------------------------------
    # Fix application
    # -----------------------------------------------------------------------

    async def apply_fix(self, discrepancy: ReconcileDiscrepancy) -> FixResult:
        """Apply the appropriate fix for a single discrepancy.

        Ghost positions are flattened at the broker. Missing broker orders are
        cancelled. Internal positions that the broker does not acknowledge are
        cleared. Repeated fixes inside the emergency window trip the account
        kill switch.
        """
        if self.kernel is None:
            return self._noop(
                discrepancy, "ReconcilerActor is not bound to a kernel"
            )

        account_id = discrepancy.account_id
        symbol = discrepancy.symbol
        adapter = self.kernel.registry.get_adapter(account_id)
        if adapter is None:
            return self._noop(discrepancy, f"No adapter bound for {account_id}")

        dtype = discrepancy.discrepancy_type

        if dtype == "GHOST_POSITION":
            return await self._flatten_ghost_position(
                account_id, symbol, adapter, discrepancy
            )

        if dtype == "MISSING_ORDER":
            return await self._cancel_missing_order(
                account_id, adapter, discrepancy
            )

        if dtype in {"POSITION_QTY", "POSITION_DIRECTION"}:
            return await self._realign_position(
                account_id, symbol, adapter, discrepancy
            )

        if dtype == "STALE_INTERNAL_ORDER":
            return self._remove_stale_internal_order(account_id, discrepancy)

        return self._noop(discrepancy, f"Unhandled discrepancy type: {dtype}")

    async def _flatten_ghost_position(
        self,
        account_id: str,
        symbol: str,
        adapter: Any,
        discrepancy: ReconcileDiscrepancy,
    ) -> FixResult:
        """Flatten a broker position the kernel is not tracking."""
        kernel = self.kernel
        assert kernel is not None
        close: CloseResult = await adapter.close_position(account_id, symbol)
        if close.success:
            self._clear_internal_slot(account_id, symbol)
        self._record_fix(account_id)
        emergency = self._check_emergency(account_id)
        if emergency:
            kernel.registry.set_kill_switch(account_id, True)
        return FixResult(
            action=FixAction.GHOST_FLATTEN,
            success=close.success,
            discrepancy_type=discrepancy.discrepancy_type,
            symbol=symbol,
            account_id=account_id,
            closed_qty=close.closed_qty,
            emergency=emergency,
            error_message=close.error_message if not close.success else None,
        )

    async def _cancel_missing_order(
        self,
        account_id: str,
        adapter: Any,
        discrepancy: ReconcileDiscrepancy,
    ) -> FixResult:
        """Cancel a broker working order the kernel did not place."""
        order_id = discrepancy.broker_value
        cancel: CancelResult = await adapter.cancel_order(order_id)
        return FixResult(
            action=FixAction.MISSING_ORDER_CANCEL,
            success=cancel.success,
            discrepancy_type=discrepancy.discrepancy_type,
            symbol=discrepancy.symbol,
            account_id=account_id,
            order_id=order_id,
            error_message=cancel.error_message if not cancel.success else None,
        )

    def _remove_stale_internal_order(
        self,
        account_id: str,
        discrepancy: ReconcileDiscrepancy,
    ) -> FixResult:
        """Remove a working order the broker no longer reports."""
        kernel = self.kernel
        assert kernel is not None
        order_id = discrepancy.internal_value
        removed = kernel.order_manager.remove_working_order(order_id)
        return FixResult(
            action=FixAction.NOOP,
            success=removed,
            discrepancy_type=discrepancy.discrepancy_type,
            symbol=discrepancy.symbol,
            account_id=account_id,
            order_id=order_id,
            error_message=None if removed else "order not found in internal book",
        )

    async def _realign_position(
        self,
        account_id: str,
        symbol: str,
        adapter: Any,
        discrepancy: ReconcileDiscrepancy,
    ) -> FixResult:
        """Align an internal/broker position mismatch with broker truth.

        When the broker is already flat but the kernel still shows exposure,
        the internal slot is cleared without issuing a broker order. Otherwise
        the broker position is flattened and the internal slot is cleared.
        """
        kernel = self.kernel
        assert kernel is not None
        if discrepancy.broker_value == "0":
            self._clear_internal_slot(account_id, symbol)
            self._record_fix(account_id)
            return FixResult(
                action=FixAction.INTERNAL_FLATTEN,
                success=True,
                discrepancy_type=discrepancy.discrepancy_type,
                symbol=symbol,
                account_id=account_id,
            )

        close: CloseResult = await adapter.close_position(account_id, symbol)
        if close.success:
            self._clear_internal_slot(account_id, symbol)
        self._record_fix(account_id)
        emergency = self._check_emergency(account_id)
        if emergency:
            kernel.registry.set_kill_switch(account_id, True)
        return FixResult(
            action=FixAction.EMERGENCY_FLATTEN,
            success=close.success,
            discrepancy_type=discrepancy.discrepancy_type,
            symbol=symbol,
            account_id=account_id,
            closed_qty=close.closed_qty,
            emergency=emergency,
            error_message=close.error_message if not close.success else None,
        )

    # -----------------------------------------------------------------------
    # Phantom / duplicate fill handling
    # -----------------------------------------------------------------------

    def handle_fill(self, fill: FillEvent) -> FixResult | None:
        """Record a fill and return a phantom-duplicate result if it is a dup.

        The actor delegates deduplication to the kernel's FillDetector. A
        duplicate fill is reported as a fix so the caller can ignore it instead
        of mutating slot state.
        """
        if self.kernel is None:
            return None
        fill_id = str(fill.fill_id)
        detector = self.kernel.fill_detector
        if detector.is_duplicate(fill_id):
            return FixResult(
                action=FixAction.PHANTOM_DUPLICATE_IGNORE,
                success=True,
                discrepancy_type="PHANTOM_DUPLICATE_FILL",
                symbol=fill.symbol or "",
                account_id=str(fill.account_id),
            )
        detector.record_fill(fill_id, fill)
        return None

    # -----------------------------------------------------------------------
    # Helpers
    # -----------------------------------------------------------------------

    def _position_views_for_account(self, account_id: str) -> list[PositionSlot]:
        """Build PositionSlot views from the kernel's strategy slots."""
        if self.kernel is None:
            return []
        views: list[PositionSlot] = []
        for slot in self.kernel._slots.values():
            if slot.account_id != account_id:
                continue
            views.append(
                PositionSlot(
                    slot_id=slot.slot_id,
                    symbol=slot.symbol,
                    side=slot.side,
                    qty=slot.qty,
                    avg_entry=slot.avg_entry,
                    account_id=slot.account_id,
                )
            )
        return views

    def _slot_for_symbol(self, account_id: str, symbol: str) -> StrategySlot | None:
        """Return the unique kernel strategy slot for an account/symbol pair."""
        if self.kernel is None:
            return None
        for slot in self.kernel._slots.values():
            if slot.account_id == account_id and slot.symbol == symbol:
                return slot
        return None

    def _clear_internal_slot(self, account_id: str, symbol: str) -> None:
        """Clear both the strategy slot and position-manager state for a symbol."""
        if self.kernel is None:
            return
        slot = self._slot_for_symbol(account_id, symbol)
        if slot is not None:
            slot.mark_flatten_complete()

        pm: PositionManager = self.kernel.position_manager
        matching = [s for s in pm.all_slots() if s.symbol == symbol]
        if len(matching) == 1:
            ps = matching[0]
            ps.qty = 0
            ps.side = None
            ps.avg_entry = 0.0

    def _record_fix(self, account_id: str, now: float | None = None) -> None:
        """Record a fix timestamp for emergency-flatten cooldown accounting."""
        t = now if now is not None else time.monotonic()
        cutoff = t - self.emergency_flatten_window_seconds
        history = self._fix_timestamps.setdefault(account_id, [])
        recent = [ts for ts in history if ts >= cutoff]
        recent.append(t)
        self._fix_timestamps[account_id] = recent

    def _check_emergency(self, account_id: str) -> bool:
        """Return True when this account has hit the emergency-flatten threshold."""
        history = self._fix_timestamps.get(account_id, [])
        return len(history) >= self.emergency_flatten_threshold

    def _noop(
        self, discrepancy: ReconcileDiscrepancy, reason: str
    ) -> FixResult:
        """Return a failed/no-op fix result."""
        return FixResult(
            action=FixAction.NOOP,
            success=False,
            discrepancy_type=discrepancy.discrepancy_type,
            symbol=discrepancy.symbol,
            account_id=discrepancy.account_id,
            error_message=reason,
        )


__all__ = ["FixAction", "FixResult", "ReconcilerActor"]
