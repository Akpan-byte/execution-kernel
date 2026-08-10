# CHANGE_SUMMARY
# 2026-08-10  swarm_impl
#   - Added unit tests for ReentryPlan execution.
#   - Covers basic reentry after stop/target exit, max_reentries enforcement,
#     cooldown_seconds gating, and indicator-trigger predicate evaluation.
# WHY: EnterPosition carried a ReentryPlan but the kernel never executed it;
#      these tests lock in the new process_reentries behaviour.

"""Tests for ReentryPlan execution after stop/target exits."""

from __future__ import annotations

import asyncio
import datetime as dt
from pathlib import Path
from typing import Any

from execution_kernel.account.account import Account
from execution_kernel.config import KernelConfig
from execution_kernel.kernel import ExecutionKernel
from execution_kernel.strategy.commands import EnterPosition, FlattenSlot
from execution_kernel.strategy.slot import SlotState
from execution_kernel.types import (
    EntryOrderSpec,
    FillEvent,
    IndicatorTrigger,
    OrderResult,
    OrderSide,
    OrderType,
    PositionSnapshot,
    ReentryPlan,
    Side,
    StopLevel,
    StopPlan,
    TargetLevel,
    TargetPlan,
)


def make_kernel() -> ExecutionKernel:
    cfg = KernelConfig(data_dir=Path("/tmp/ek-test-data"))
    return ExecutionKernel(config=cfg, kernel_id="test-kernel")


class FakeAdapter:
    """Minimal broker adapter double for reentry tests."""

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


class TestReentryPlanExecution:
    def test_reentry_after_stop_exit(self) -> None:
        kernel = make_kernel()
        adapter = FakeAdapter()
        kernel.register_account(Account(account_id="a1"), adapter=adapter)

        cmd = EnterPosition(
            account="a1",
            symbol="NQ",
            side=Side.BUY,
            qty=2,
            entry_order=EntryOrderSpec(
                order_type=OrderType.MARKET, side=OrderSide.BUY, price=100.0
            ),
            stop_plan=StopPlan(levels=[StopLevel(qty=2, price=99.0, type="STOP")]),
            target_plan=TargetPlan(levels=[TargetLevel(qty=2, price=105.0, type="LIMIT")]),
            reentry_plan=ReentryPlan(max_reentries=1, cooldown_seconds=0.0),
            tags={"strategy": "orb"},
        )
        results = asyncio.run(kernel.execute_command(cmd))
        assert results[0]["ok"]
        slot_id = results[0]["slot"]
        slot = kernel.get_slot(slot_id)

        # Simulate the entry fill.
        entry_fill = FillEvent(
            fill_id="f1",
            order_id="o1",
            account_id="a1",
            side=Side.BUY,
            qty=2,
            price=100.0,
            timestamp=dt.datetime.now(dt.UTC),
            symbol="NQ",
            tags={"slot_id": slot_id},
        )
        kernel.on_fill(entry_fill)
        assert slot.state == SlotState.WORKING
        assert slot.qty == 2

        # Simulate the stop fill that flattens the slot.
        stop_fill = FillEvent(
            fill_id="f2",
            order_id="o2",
            account_id="a1",
            side=Side.SELL,
            qty=2,
            price=99.0,
            timestamp=dt.datetime.now(dt.UTC),
            symbol="NQ",
            tags={"slot_id": slot_id, "action_type": "STOP"},
        )
        kernel.on_fill(stop_fill)
        assert slot.state == SlotState.FLAT
        assert slot.qty == 0
        assert slot.last_exit_time is not None

        # Process reentries: a new buy order should be placed.
        reentry_results = asyncio.run(kernel.process_reentries())
        assert len(reentry_results) == 1
        assert reentry_results[0]["ok"]
        assert reentry_results[0]["reentry_count"] == 1
        assert len(adapter.placed) == 2
        reentry_intent = adapter.placed[1]
        assert reentry_intent.side == Side.BUY.value
        assert reentry_intent.qty == 2
        assert reentry_intent.symbol == "NQ"

    def test_reentry_respects_max_reentries(self) -> None:
        kernel = make_kernel()
        adapter = FakeAdapter()
        kernel.register_account(Account(account_id="a1"), adapter=adapter)

        cmd = EnterPosition(
            account="a1",
            symbol="NQ",
            side=Side.BUY,
            qty=1,
            entry_order=EntryOrderSpec(
                order_type=OrderType.MARKET, side=OrderSide.BUY, price=100.0
            ),
            stop_plan=StopPlan(levels=[StopLevel(qty=1, price=99.0, type="STOP")]),
            reentry_plan=ReentryPlan(max_reentries=1, cooldown_seconds=0.0),
            tags={"strategy": "orb"},
        )
        results = asyncio.run(kernel.execute_command(cmd))
        slot_id = results[0]["slot"]
        slot = kernel.get_slot(slot_id)

        # First cycle: entry -> stop -> reentry.
        kernel.on_fill(
            FillEvent(
                fill_id="f1",
                order_id="o1",
                account_id="a1",
                side=Side.BUY,
                qty=1,
                price=100.0,
                timestamp=dt.datetime.now(dt.UTC),
                symbol="NQ",
                tags={"slot_id": slot_id},
            )
        )
        kernel.on_fill(
            FillEvent(
                fill_id="f2",
                order_id="o2",
                account_id="a1",
                side=Side.SELL,
                qty=1,
                price=99.0,
                timestamp=dt.datetime.now(dt.UTC),
                symbol="NQ",
                tags={"slot_id": slot_id},
            )
        )
        asyncio.run(kernel.process_reentries())
        assert slot.reentry_count == 1
        placed_after_first = len(adapter.placed)

        # Second exit: reentry budget exhausted.
        kernel.on_fill(
            FillEvent(
                fill_id="f3",
                order_id="o3",
                account_id="a1",
                side=Side.SELL,
                qty=1,
                price=99.0,
                timestamp=dt.datetime.now(dt.UTC),
                symbol="NQ",
                tags={"slot_id": slot_id},
            )
        )
        reentry_results = asyncio.run(kernel.process_reentries())
        assert len(reentry_results) == 0
        assert len(adapter.placed) == placed_after_first

    def test_reentry_respects_cooldown(self) -> None:
        kernel = make_kernel()
        adapter = FakeAdapter()
        kernel.register_account(Account(account_id="a1"), adapter=adapter)

        cmd = EnterPosition(
            account="a1",
            symbol="NQ",
            side=Side.BUY,
            qty=1,
            entry_order=EntryOrderSpec(
                order_type=OrderType.MARKET, side=OrderSide.BUY, price=100.0
            ),
            stop_plan=StopPlan(levels=[StopLevel(qty=1, price=99.0, type="STOP")]),
            reentry_plan=ReentryPlan(max_reentries=2, cooldown_seconds=60.0),
            tags={"strategy": "orb"},
        )
        results = asyncio.run(kernel.execute_command(cmd))
        slot_id = results[0]["slot"]

        kernel.on_fill(
            FillEvent(
                fill_id="f1",
                order_id="o1",
                account_id="a1",
                side=Side.BUY,
                qty=1,
                price=100.0,
                timestamp=dt.datetime.now(dt.UTC),
                symbol="NQ",
                tags={"slot_id": slot_id},
            )
        )
        kernel.on_fill(
            FillEvent(
                fill_id="f2",
                order_id="o2",
                account_id="a1",
                side=Side.SELL,
                qty=1,
                price=99.0,
                timestamp=dt.datetime.now(dt.UTC),
                symbol="NQ",
                tags={"slot_id": slot_id},
            )
        )

        # Immediately after exit, cooldown should block reentry.
        reentry_results = asyncio.run(kernel.process_reentries())
        assert len(reentry_results) == 0
        assert len(adapter.placed) == 1  # only the original entry

    def test_reentry_trigger_predicate(self) -> None:
        kernel = make_kernel()
        adapter = FakeAdapter()
        kernel.register_account(Account(account_id="a1"), adapter=adapter)

        trigger = IndicatorTrigger(indicator="price", condition=">", value=101.0)
        cmd = EnterPosition(
            account="a1",
            symbol="NQ",
            side=Side.BUY,
            qty=1,
            entry_order=EntryOrderSpec(
                order_type=OrderType.MARKET, side=OrderSide.BUY, price=100.0
            ),
            stop_plan=StopPlan(levels=[StopLevel(qty=1, price=99.0, type="STOP")]),
            reentry_plan=ReentryPlan(
                max_reentries=1, cooldown_seconds=0.0, trigger=trigger
            ),
            tags={"strategy": "orb"},
        )
        results = asyncio.run(kernel.execute_command(cmd))
        slot_id = results[0]["slot"]

        kernel.on_fill(
            FillEvent(
                fill_id="f1",
                order_id="o1",
                account_id="a1",
                side=Side.BUY,
                qty=1,
                price=100.0,
                timestamp=dt.datetime.now(dt.UTC),
                symbol="NQ",
                tags={"slot_id": slot_id},
            )
        )
        kernel.on_fill(
            FillEvent(
                fill_id="f2",
                order_id="o2",
                account_id="a1",
                side=Side.SELL,
                qty=1,
                price=99.0,
                timestamp=dt.datetime.now(dt.UTC),
                symbol="NQ",
                tags={"slot_id": slot_id},
            )
        )

        # Below trigger price: no reentry.
        reentry_results = asyncio.run(
            kernel.process_reentries(price_data={"NQ": 100.5})
        )
        assert len(reentry_results) == 0
        assert len(adapter.placed) == 1

        # At trigger price: reentry executes.
        reentry_results = asyncio.run(
            kernel.process_reentries(price_data={"NQ": 102.0})
        )
        assert len(reentry_results) == 1
        assert reentry_results[0]["ok"]
        assert len(adapter.placed) == 2

    def test_manual_flatten_clears_reentry_plan(self) -> None:
        kernel = make_kernel()
        adapter = FakeAdapter()
        kernel.register_account(Account(account_id="a1"), adapter=adapter)

        cmd = EnterPosition(
            account="a1",
            symbol="NQ",
            side=Side.BUY,
            qty=1,
            entry_order=EntryOrderSpec(
                order_type=OrderType.MARKET, side=OrderSide.BUY, price=100.0
            ),
            stop_plan=StopPlan(levels=[StopLevel(qty=1, price=99.0, type="STOP")]),
            reentry_plan=ReentryPlan(max_reentries=1, cooldown_seconds=0.0),
            tags={"strategy": "orb"},
        )
        results = asyncio.run(kernel.execute_command(cmd))
        slot_id = results[0]["slot"]
        slot = kernel.get_slot(slot_id)

        kernel.on_fill(
            FillEvent(
                fill_id="f1",
                order_id="o1",
                account_id="a1",
                side=Side.BUY,
                qty=1,
                price=100.0,
                timestamp=dt.datetime.now(dt.UTC),
                symbol="NQ",
                tags={"slot_id": slot_id},
            )
        )
        asyncio.run(
            kernel.execute_command(
                FlattenSlot(slot_id=slot_id)
            )
        )
        assert slot.state == SlotState.FLAT
        assert slot.reentry_plan is None

        reentry_results = asyncio.run(kernel.process_reentries())
        assert len(reentry_results) == 0
