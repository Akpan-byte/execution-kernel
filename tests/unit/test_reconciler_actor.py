# CHANGE_SUMMARY
# 2026-08-10  swarm_impl
#   - Added tests for ReconcilerActor: ghost-position flatten, missing-order
#     cancel, internal-position flatten, emergency-flatten cooldown, and
#     phantom-duplicate fill handling.
# WHY: The actor now mutates broker/kernel state; unit coverage guards against
#      regressions in the autonomous repair path.

"""Tests for the ReconcilerActor fix path."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from execution_kernel.account.account import Account
from execution_kernel.config import KernelConfig
from execution_kernel.kernel import ExecutionKernel
from execution_kernel.lifecycle.reconciler_actor import (
    FixAction,
    ReconcilerActor,
)
from execution_kernel.strategy.slot import SlotState
from execution_kernel.types import (
    CancelResult,
    CloseResult,
    Direction,
    FillEvent,
    OrderResult,
    OrderSide,
    OrderStatus,
    OrderType,
    PositionSnapshot,
    Side,
    WorkingOrder,
)


class FakeAdapter:
    """Minimal broker adapter double for reconciler-actor tests."""

    def __init__(self) -> None:
        self.placed: list[Any] = []
        self.cancelled: list[str] = []
        self.closes: list[tuple[str, str]] = []
        self.positions: list[PositionSnapshot] = []
        self.orders: list[WorkingOrder] = []

    async def place_order(self, intent: Any) -> OrderResult:
        self.placed.append(intent)
        return OrderResult(success=True, order_id=f"o{len(self.placed)}")

    async def cancel_order(self, order_id: str) -> CancelResult:
        self.cancelled.append(str(order_id))
        return CancelResult(success=True, order_id=str(order_id))

    async def modify_order(self, order_id: str, update: Any) -> Any:
        return type("MR", (), {"success": True, "order_id": str(order_id)})()

    async def get_positions(self, account: str) -> list[PositionSnapshot]:
        return self.positions

    async def get_orders(self, account: str) -> list[WorkingOrder]:
        return self.orders

    async def close_position(self, account: str, symbol: str) -> CloseResult:
        self.closes.append((account, symbol))
        self.positions = [p for p in self.positions if p.symbol != symbol]
        return CloseResult(success=True, closed_qty=1)


def make_kernel() -> ExecutionKernel:
    return ExecutionKernel(
        config=KernelConfig(data_dir=Path("/tmp/ek-reconciler-actor")),
        kernel_id="test-kernel",
    )


def test_actor_without_kernel_returns_empty() -> None:
    actor = ReconcilerActor()
    discrepancies, fixes = asyncio.run(actor.reconcile_and_fix())
    assert discrepancies == []
    assert fixes == []


def test_actor_flattens_ghost_position() -> None:
    kernel = make_kernel()
    adapter = FakeAdapter()
    kernel.register_account(Account(account_id="a1"), adapter=adapter)
    adapter.positions = [
        PositionSnapshot(
            account_id="a1",
            symbol="NQ",
            size=2,
            average_price=100.0,
            direction=Direction.LONG,
        )
    ]

    discrepancies, fixes = asyncio.run(kernel.reconcile_and_fix())

    types = {d.discrepancy_type for d in discrepancies}
    assert "GHOST_POSITION" in types
    fix = next(f for f in fixes if f.action == FixAction.GHOST_FLATTEN)
    assert fix.success
    assert fix.symbol == "NQ"
    assert fix.account_id == "a1"
    assert adapter.closes == [("a1", "NQ")]


def test_actor_cancels_missing_order() -> None:
    kernel = make_kernel()
    adapter = FakeAdapter()
    kernel.register_account(Account(account_id="a1"), adapter=adapter)
    adapter.orders = [
        WorkingOrder(
            order_id="o-orphan",
            account_id="a1",
            status=OrderStatus.OPEN,
            order_type=OrderType.LIMIT,
            side=OrderSide.BUY,
            symbol="NQ",
            qty=1,
        )
    ]

    discrepancies, fixes = asyncio.run(kernel.reconcile_and_fix())

    assert any(d.discrepancy_type == "MISSING_ORDER" for d in discrepancies)
    fix = next(f for f in fixes if f.action == FixAction.MISSING_ORDER_CANCEL)
    assert fix.success
    assert fix.order_id == "o-orphan"
    assert adapter.cancelled == ["o-orphan"]


def test_actor_clears_internal_when_broker_flat() -> None:
    kernel = make_kernel()
    adapter = FakeAdapter()
    kernel.register_account(Account(account_id="a1"), adapter=adapter)

    slot = kernel.ensure_slot("a1", "NQ", "orb")
    slot.mark_entry_sent()
    slot.mark_entry_acked(Side.BUY, 2, 100.0)
    assert slot.state == SlotState.WORKING

    discrepancies, fixes = asyncio.run(kernel.reconcile_and_fix())

    assert any(d.discrepancy_type == "POSITION_QTY" for d in discrepancies)
    fix = next(f for f in fixes if f.action == FixAction.INTERNAL_FLATTEN)
    assert fix.success
    assert slot.state == SlotState.FLAT
    assert slot.qty == 0
    assert slot.side is None


def test_actor_emergency_flatten_cooldown_trips_kill_switch() -> None:
    kernel = make_kernel()
    adapter = FakeAdapter()
    kernel.register_account(Account(account_id="a1"), adapter=adapter)
    kernel.reconciler_actor.emergency_flatten_threshold = 3
    kernel.reconciler_actor.emergency_flatten_window_seconds = 60.0

    adapter.positions = [
        PositionSnapshot(
            account_id="a1",
            symbol="NQ",
            size=2,
            average_price=100.0,
            direction=Direction.LONG,
        ),
        PositionSnapshot(
            account_id="a1",
            symbol="ES",
            size=1,
            average_price=2000.0,
            direction=Direction.SHORT,
        ),
        PositionSnapshot(
            account_id="a1",
            symbol="YM",
            size=1,
            average_price=30000.0,
            direction=Direction.LONG,
        ),
    ]

    discrepancies, fixes = asyncio.run(kernel.reconcile_and_fix())

    assert len([d for d in discrepancies if d.discrepancy_type == "GHOST_POSITION"]) == 3
    emergency_fixes = [f for f in fixes if f.emergency]
    assert len(emergency_fixes) >= 1
    assert emergency_fixes[-1].action == FixAction.GHOST_FLATTEN
    account = kernel.registry.get_account("a1")
    assert account is not None
    assert account.kill_switch_active


def test_actor_handle_phantom_duplicate_fill() -> None:
    kernel = make_kernel()
    adapter = FakeAdapter()
    kernel.register_account(Account(account_id="a1"), adapter=adapter)

    fill = FillEvent(
        fill_id="f1",
        order_id="o1",
        account_id="a1",
        side=Side.BUY,
        qty=1,
        price=100.0,
        timestamp=datetime.now(UTC),
        symbol="NQ",
        tags={"slot_id": "s1"},
    )

    first = kernel.reconciler_actor.handle_fill(fill)
    assert first is None

    duplicate = kernel.reconciler_actor.handle_fill(fill)
    assert duplicate is not None
    assert duplicate.action == FixAction.PHANTOM_DUPLICATE_IGNORE
    assert duplicate.success


def test_actor_position_drift_triggers_emergency_flatten() -> None:
    kernel = make_kernel()
    adapter = FakeAdapter()
    kernel.register_account(Account(account_id="a1"), adapter=adapter)

    slot = kernel.ensure_slot("a1", "NQ", "orb")
    slot.mark_entry_sent()
    slot.mark_entry_acked(Side.BUY, 5, 100.0)

    adapter.positions = [
        PositionSnapshot(
            account_id="a1",
            symbol="NQ",
            size=3,
            average_price=100.0,
            direction=Direction.LONG,
        )
    ]

    discrepancies, fixes = asyncio.run(kernel.reconcile_and_fix())

    assert any(d.discrepancy_type == "POSITION_QTY" for d in discrepancies)
    fix = next(f for f in fixes if f.action == FixAction.EMERGENCY_FLATTEN)
    assert fix.success
    assert adapter.closes == [("a1", "NQ")]
    assert slot.state == SlotState.FLAT


def test_actor_direction_mismatch_triggers_emergency_flatten() -> None:
    kernel = make_kernel()
    adapter = FakeAdapter()
    kernel.register_account(Account(account_id="a1"), adapter=adapter)

    slot = kernel.ensure_slot("a1", "NQ", "orb")
    slot.mark_entry_sent()
    slot.mark_entry_acked(Side.BUY, 2, 100.0)

    adapter.positions = [
        PositionSnapshot(
            account_id="a1",
            symbol="NQ",
            size=2,
            average_price=100.0,
            direction=Direction.SHORT,
        )
    ]

    discrepancies, fixes = asyncio.run(kernel.reconcile_and_fix())

    assert any(d.discrepancy_type == "POSITION_DIRECTION" for d in discrepancies)
    fix = next(f for f in fixes if f.action == FixAction.EMERGENCY_FLATTEN)
    assert fix.success
    assert adapter.closes == [("a1", "NQ")]


def test_actor_noop_when_no_adapter() -> None:
    kernel = make_kernel()
    kernel.register_account(Account(account_id="a1"))
    slot = kernel.ensure_slot("a1", "NQ", "orb")
    slot.mark_entry_sent()
    slot.mark_entry_acked(Side.BUY, 2, 100.0)

    discrepancies, fixes = asyncio.run(kernel.reconcile_and_fix())
    assert discrepancies == []
    assert fixes == []
