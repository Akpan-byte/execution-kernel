# CHANGE_SUMMARY
# 2026-08-10  swarm_impl
#   - Added focused unit tests for stop-action execution not already covered by
#     ``test_kernel_orchestrator.py``: short-position stop exits, end-to-end
#     ``step_stops`` -> ``apply_stop_actions`` integration, and StopAction field
#     propagation.
# WHY: ``test_kernel_orchestrator.py`` covers the long-position market-exit and
#      target-limit paths; this file closes the remaining coverage gaps.

"""Focused tests for translating StopAction into OrderIntent and placement."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest

from execution_kernel.account.account import Account
from execution_kernel.config import KernelConfig
from execution_kernel.kernel import ExecutionKernel
from execution_kernel.lifecycle.stop_sync import StopAction, StopSyncEngine
from execution_kernel.strategy.slot import SlotState, StrategySlot
from execution_kernel.types import (
    Direction,
    OrderResult,
    OrderType,
    PositionSnapshot,
    Side,
    StopLevel,
    StopPlan,
)


def make_kernel() -> ExecutionKernel:
    cfg = KernelConfig(data_dir=Path("/tmp/ek-test-data"))
    return ExecutionKernel(config=cfg, kernel_id="test-kernel")


class FakeAdapter:
    """Minimal broker adapter double for stop-action tests."""

    def __init__(self) -> None:
        self.placed: list[Any] = []
        self.cancelled: list[str] = []
        self.closes: list[tuple[str, str]] = []
        self.positions: list[PositionSnapshot] = []
        self.orders: list[Any] = []

    async def place_order(self, intent: Any) -> OrderResult:
        self.placed.append(intent)
        return OrderResult(success=True, order_id=f"o{len(self.placed)}")

    async def cancel_order(self, order_id: str) -> Any:
        self.cancelled.append(str(order_id))
        return type("CR", (), {"success": True, "order_id": str(order_id)})()

    async def modify_order(self, order_id: str, update: Any) -> Any:
        return type("MR", (), {"success": True, "order_id": str(order_id)})()

    async def get_positions(self, account: str) -> list[PositionSnapshot]:
        return self.positions

    async def get_orders(self, account: str) -> list[Any]:
        return self.orders

    async def close_position(self, account: str, symbol: str) -> Any:
        self.closes.append((account, symbol))
        return type("CL", (), {"success": True, "closed_qty": 1})()


@pytest.fixture
def short_slot() -> StrategySlot:
    slot = StrategySlot(
        slot_id="test-kernel:a1:orb:NQ",
        account_id="a1",
        symbol="NQ",
        strategy_tag="orb",
    )
    slot.mark_entry_sent()
    slot.mark_entry_acked(Side.SELL, 2, 100.0)
    assert slot.state == SlotState.WORKING
    assert slot.side == Direction.SHORT
    return slot


class TestApplyStopActions:
    def test_short_stop_action_places_buy_market(self, short_slot: StrategySlot) -> None:
        kernel = make_kernel()
        adapter = FakeAdapter()
        kernel.register_account(Account(account_id="a1"), adapter=adapter)
        kernel._slots[short_slot.slot_id] = short_slot

        action = StopAction(
            slot_id=short_slot.slot_id,
            level_idx=0,
            action_type="STOP",
            price=101.0,
            qty=2,
            reduce_only=True,
        )
        results = asyncio.run(kernel.apply_stop_actions([action]))

        assert results[0]["ok"]
        intent = adapter.placed[0]
        assert intent.order_type == OrderType.MARKET.name
        assert intent.side == Side.BUY.value
        assert intent.tags["action_type"] == "STOP"
        assert intent.tags["reduce_only"] == "True"
        assert intent.idempotency_key.startswith("test-kernel:exit:")


class TestStepStopsIntegration:
    def test_step_stops_and_apply_places_exit_order(self) -> None:
        kernel = make_kernel()
        adapter = FakeAdapter()
        kernel.register_account(Account(account_id="a1"), adapter=adapter)

        slot = StrategySlot(
            slot_id="test-kernel:a1:orb:NQ",
            account_id="a1",
            symbol="NQ",
            strategy_tag="orb",
        )
        slot.mark_entry_sent()
        slot.mark_entry_acked(Side.BUY, 2, 100.0)
        kernel._slots[slot.slot_id] = slot

        stop_plan = StopPlan(levels=[StopLevel(qty=2, price=99.0, type="STOP")])
        kernel.stop_sync.register_slot(
            slot.slot_id,
            stop_plan,
            None,
            entry_price=100.0,
            direction=Direction.LONG,
        )

        actions = kernel.step_stops({"NQ": 98.5})
        assert len(actions) == 1
        results = asyncio.run(kernel.apply_stop_actions(actions))

        assert len(results) == 1
        assert results[0]["ok"]
        assert len(adapter.placed) == 1
        assert adapter.placed[0].side == Side.SELL.value


class TestStopSyncEngineStandalone:
    """Sanity checks that StopAction carries the fields the kernel expects."""

    def test_stop_action_fields(self) -> None:
        engine = StopSyncEngine()
        plan = StopPlan(levels=[StopLevel(qty=3, price=99.0, type="STOP")])
        engine.register_slot("s1", plan, None, 100.0, Direction.LONG)

        actions = engine.on_price("s1", 98.0)
        assert len(actions) == 1
        action = actions[0]
        assert action.slot_id == "s1"
        assert action.action_type == "STOP"
        assert action.qty == 3
        assert action.price == 99.0
