# CHANGE_SUMMARY
# 2026-08-10  swarm_impl
#   - Added unit tests for two-way reconciliation and automatic fix application:
#     * STALE_INTERNAL_ORDER detection for orders tracked locally but absent
#       from the broker.
#     * Ghost-position flatten via ``apply_fixes``.
#     * Missing-order cancel via ``apply_fixes``.
#     * Stale-internal-order removal via ``apply_fixes``.
#     * Cooldown / phantom-duplicate deduplication.
#     * End-to-end kernel reconciliation applies fixes per account.
# WHY: Locks in the new two-way diff behavior so future refactors cannot
#      silently drop the repair path.

"""Tests for two-way reconciler diff and automatic drift repair."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest

from execution_kernel.account.account import Account
from execution_kernel.config import KernelConfig
from execution_kernel.kernel import ExecutionKernel
from execution_kernel.lifecycle.order_manager import OrderManager
from execution_kernel.lifecycle.reconciler import (
    ReconcileDiscrepancy,
    ReconcileFixResult,
    Reconciler,
)
from execution_kernel.types import (
    AccountId,
    CancelResult,
    CloseResult,
    Direction,
    OrderId,
    OrderResult,
    OrderSide,
    OrderStatus,
    OrderType,
    PositionSnapshot,
    WorkingOrder,
)


class FakeAdapter:
    """Minimal broker adapter double for reconciler fix tests."""

    def __init__(self) -> None:
        self.placed: list[Any] = []
        self.cancelled: list[str] = []
        self.closes: list[tuple[str, str]] = []
        self.positions: list[PositionSnapshot] = []
        self.orders: list[WorkingOrder] = []
        self.close_success: bool = True
        self.cancel_success: bool = True

    async def place_order(self, intent: Any) -> OrderResult:
        self.placed.append(intent)
        return OrderResult(success=True, order_id=f"o{len(self.placed)}")

    async def cancel_order(self, order_id: str) -> CancelResult:
        self.cancelled.append(str(order_id))
        if self.cancel_success:
            return CancelResult(success=True, order_id=str(order_id))
        return CancelResult(success=False, order_id=str(order_id), error_message="cancel failed")

    async def modify_order(self, order_id: str, update: Any) -> Any:
        return type("MR", (), {"success": True, "order_id": str(order_id)})()

    async def get_positions(self, account: str) -> list[PositionSnapshot]:
        return self.positions

    async def get_orders(self, account: str) -> list[WorkingOrder]:
        return self.orders

    async def close_position(self, account: str, symbol: str) -> CloseResult:
        self.closes.append((account, symbol))
        if self.close_success:
            return CloseResult(success=True, closed_qty=1)
        return CloseResult(success=False, error_message="close failed")


@pytest.fixture
def reconciler() -> Reconciler:
    return Reconciler(emergency_flatten_cooldown_seconds=0.0)


@pytest.fixture
def order_manager() -> OrderManager:
    return OrderManager()


class TestTwoWayOrderReconciliation:
    def test_stale_internal_order_detected(self) -> None:
        reconciler = Reconciler()
        internal_order = WorkingOrder(
            order_id=OrderId("o1"),
            account_id=AccountId("acc1"),
            status=OrderStatus.OPEN,
            order_type=OrderType.LIMIT,
            side=OrderSide.BUY,
            symbol="AAPL",
            qty=10,
        )
        discrepancies = reconciler.reconcile_orders([internal_order], [])
        assert len(discrepancies) == 1
        assert discrepancies[0].discrepancy_type == "STALE_INTERNAL_ORDER"
        assert discrepancies[0].internal_value == "o1"

    def test_orders_in_sync_no_discrepancy(self) -> None:
        reconciler = Reconciler()
        order = WorkingOrder(
            order_id=OrderId("o1"),
            account_id=AccountId("acc1"),
            status=OrderStatus.OPEN,
            order_type=OrderType.LIMIT,
            side=OrderSide.BUY,
            symbol="AAPL",
            qty=10,
        )
        assert reconciler.reconcile_orders([order], [order]) == []


class TestApplyFixes:
    async def _run_fixes(
        self,
        reconciler: Reconciler,
        discrepancies: list[ReconcileDiscrepancy],
        adapter: FakeAdapter,
        order_manager: OrderManager,
    ) -> list[ReconcileFixResult]:
        return await reconciler.apply_fixes(discrepancies, adapter, order_manager)

    def test_flatten_ghost_position(
        self, reconciler: Reconciler, order_manager: OrderManager
    ) -> None:
        adapter = FakeAdapter()
        disc = ReconcileDiscrepancy(
            slot_id=None,
            symbol="NQ",
            account_id="acc1",
            discrepancy_type="GHOST_POSITION",
            internal_value="0",
            broker_value="3",
        )
        results = asyncio.run(self._run_fixes(reconciler, [disc], adapter, order_manager))
        assert len(results) == 1
        assert results[0].success
        assert results[0].action_taken == "FLATTEN"
        assert adapter.closes == [("acc1", "NQ")]

    def test_cancel_missing_order(
        self, reconciler: Reconciler, order_manager: OrderManager
    ) -> None:
        adapter = FakeAdapter()
        disc = ReconcileDiscrepancy(
            slot_id=None,
            symbol="NQ",
            account_id="acc1",
            discrepancy_type="MISSING_ORDER",
            internal_value="Missing",
            broker_value="o99",
        )
        results = asyncio.run(self._run_fixes(reconciler, [disc], adapter, order_manager))
        assert len(results) == 1
        assert results[0].success
        assert results[0].action_taken == "CANCEL"
        assert adapter.cancelled == ["o99"]

    def test_remove_stale_internal_order(
        self, reconciler: Reconciler, order_manager: OrderManager
    ) -> None:
        # Seed the internal book with an order the broker no longer reports.
        order_manager._working_orders["o1"] = WorkingOrder(
            order_id=OrderId("o1"),
            account_id=AccountId("acc1"),
            status=OrderStatus.OPEN,
            order_type=OrderType.LIMIT,
            side=OrderSide.BUY,
            symbol="NQ",
            qty=1,
        )
        adapter = FakeAdapter()
        disc = ReconcileDiscrepancy(
            slot_id=None,
            symbol="NQ",
            account_id="acc1",
            discrepancy_type="STALE_INTERNAL_ORDER",
            internal_value="o1",
            broker_value="Missing",
        )
        results = asyncio.run(self._run_fixes(reconciler, [disc], adapter, order_manager))
        assert len(results) == 1
        assert results[0].success
        assert results[0].action_taken == "REMOVE_INTERNAL_ORDER"
        assert "o1" not in order_manager._working_orders

    def test_cooldown_skips_duplicate_fix(
        self, reconciler: Reconciler, order_manager: OrderManager
    ) -> None:
        adapter = FakeAdapter()
        disc = ReconcileDiscrepancy(
            slot_id=None,
            symbol="NQ",
            account_id="acc1",
            discrepancy_type="GHOST_POSITION",
            internal_value="0",
            broker_value="3",
        )
        # First fix flattens.
        results1 = asyncio.run(self._run_fixes(reconciler, [disc], adapter, order_manager))
        assert results1[0].action_taken == "FLATTEN"
        assert len(adapter.closes) == 1

        # Second identical fix is skipped because the signature is already applied.
        results2 = asyncio.run(self._run_fixes(reconciler, [disc], adapter, order_manager))
        assert results2[0].action_taken == "SKIPPED_COOLDOWN"
        assert len(adapter.closes) == 1

    def test_failed_flatten_reported(
        self, reconciler: Reconciler, order_manager: OrderManager
    ) -> None:
        adapter = FakeAdapter()
        adapter.close_success = False
        disc = ReconcileDiscrepancy(
            slot_id=None,
            symbol="NQ",
            account_id="acc1",
            discrepancy_type="GHOST_POSITION",
            internal_value="0",
            broker_value="3",
        )
        results = asyncio.run(self._run_fixes(reconciler, [disc], adapter, order_manager))
        assert not results[0].success
        assert results[0].action_taken == "FLATTEN"
        assert "close failed" in (results[0].error_message or "")


class TestKernelReconcileAppliesFixes:
    def make_kernel(self) -> ExecutionKernel:
        cfg = KernelConfig(data_dir=Path("/tmp/ek-test-data"))
        return ExecutionKernel(config=cfg, kernel_id="test-kernel")

    def test_kernel_reconcile_flattens_ghost_position(self) -> None:
        kernel = self.make_kernel()
        adapter = FakeAdapter()
        kernel.register_account(Account(account_id="a1"), adapter=adapter)
        kernel.reconciler.emergency_flatten_cooldown_seconds = 0.0
        adapter.positions = [
            PositionSnapshot(
                account_id="a1",
                symbol="NQ",
                size=3,
                average_price=100.0,
                direction=Direction.LONG,
            )
        ]
        discrepancies = asyncio.run(kernel.reconcile())
        assert any(d.discrepancy_type == "GHOST_POSITION" for d in discrepancies)
        assert adapter.closes == [("a1", "NQ")]

    def test_kernel_reconcile_cancels_unknown_broker_order(self) -> None:
        kernel = self.make_kernel()
        adapter = FakeAdapter()
        kernel.register_account(Account(account_id="a1"), adapter=adapter)
        kernel.reconciler.emergency_flatten_cooldown_seconds = 0.0
        adapter.orders = [
            WorkingOrder(
                order_id=OrderId("o99"),
                account_id=AccountId("a1"),
                status=OrderStatus.OPEN,
                order_type=OrderType.LIMIT,
                side=OrderSide.BUY,
                symbol="NQ",
                qty=1,
            )
        ]
        discrepancies = asyncio.run(kernel.reconcile())
        assert any(d.discrepancy_type == "MISSING_ORDER" for d in discrepancies)
        assert adapter.cancelled == ["o99"]

    def test_kernel_reconcile_removes_stale_internal_order(self) -> None:
        kernel = self.make_kernel()
        adapter = FakeAdapter()
        kernel.register_account(Account(account_id="a1"), adapter=adapter)
        kernel.reconciler.emergency_flatten_cooldown_seconds = 0.0
        kernel.order_manager._working_orders["o1"] = WorkingOrder(
            order_id=OrderId("o1"),
            account_id=AccountId("a1"),
            status=OrderStatus.OPEN,
            order_type=OrderType.LIMIT,
            side=OrderSide.BUY,
            symbol="NQ",
            qty=1,
        )
        discrepancies = asyncio.run(kernel.reconcile())
        assert any(d.discrepancy_type == "STALE_INTERNAL_ORDER" for d in discrepancies)
        assert "o1" not in kernel.order_manager._working_orders


__all__ = ["FakeAdapter"]
