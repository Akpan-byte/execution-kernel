# CHANGE_SUMMARY
# 2026-08-09  opencode
#   - Added tests for the Phase 7 components and the kernel orchestrator:
#     StrategySlot state machine, AccountRegistry routing, and the
#     ExecutionKernel.command loop.
# WHY: New orchestration code needs regression coverage before a live launch.
#
# 2026-08-10  swarm_impl
#   - Added tests for stop-action execution: ``apply_stop_actions`` and
#     ``step_and_execute_stops`` translate ``StopAction`` objects into exit
#     orders with correct side, type, reduce-only tags, and idempotency keys.
#   - Covered long/short stops and targets, idempotent re-execution, kill-switch
#     blocking, and no-position/no-adapter error paths.
# 2026-08-10  swarm_impl
#   - Added tests for ``flatten_all`` and ``flatten_account`` verifying that the
#     global and per-account kill switches close open positions through the
#     broker adapter while leaving unrelated slots untouched.
# WHY: StopSyncEngine previously emitted actions that were never converted to
#      orders; these tests verify the new execution path end to end. Kill switch
#      must flatten live exposure per PLAN §9, so kernel-level flatten helpers
#      are covered directly.

"""Tests for strategy slots, account registry, and the kernel orchestrator."""

from __future__ import annotations

import asyncio
import datetime as dt
from pathlib import Path
from typing import Any

import pytest

from execution_kernel.account.account import Account, AccountGroup
from execution_kernel.account.registry import AccountRegistry
from execution_kernel.config import KernelConfig
from execution_kernel.kernel import ExecutionKernel
from execution_kernel.lifecycle.stop_sync import StopAction
from execution_kernel.strategy.commands import EnterPosition, FlattenSlot, ModifyStops
from execution_kernel.strategy.slot import SlotState, StrategySlot
from execution_kernel.types import (
    Direction,
    EntryOrderSpec,
    FillEvent,
    OrderResult,
    OrderSide,
    OrderType,
    PositionSnapshot,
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
    """Minimal broker adapter double for kernel tests."""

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


# ---------------------------------------------------------------------------
# StrategySlot state machine
# ---------------------------------------------------------------------------


class TestStrategySlot:
    def test_initial_flat_and_entry_marks(self) -> None:
        slot = StrategySlot(slot_id="s1")
        assert slot.state == SlotState.FLAT
        assert slot.can_enter()
        assert slot.mark_entry_sent()
        assert slot._state == SlotState.ENTERING
        assert not slot.can_enter()

    def test_rejects_double_entry(self) -> None:
        slot = StrategySlot(slot_id="s1")
        slot.mark_entry_sent()
        assert not slot.mark_entry_sent()
        assert slot.is_busy

    def test_entry_ack_moves_to_working(self) -> None:
        slot = StrategySlot(slot_id="s1")
        slot.mark_entry_sent()
        slot.mark_entry_acked(Side.BUY, 2, 100.0)
        assert slot.state == SlotState.WORKING
        assert slot.has_position
        assert slot.qty == 2
        assert slot.side == Direction.LONG

    def test_entry_ack_same_side_scales_average(self) -> None:
        slot = StrategySlot(slot_id="s1")
        slot.mark_entry_sent()
        slot.mark_entry_acked(Side.BUY, 1, 100.0)
        slot.mark_entry_sent()
        slot.mark_entry_acked(Side.BUY, 1, 110.0)
        assert slot.qty == 2
        assert slot.avg_entry == pytest.approx(105.0)

    def test_opposite_fill_flattens_and_realizes(self) -> None:
        slot = StrategySlot(slot_id="s1")
        slot.mark_entry_sent()
        slot.mark_entry_acked(Side.BUY, 2, 100.0)
        slot.mark_flatten_sent()
        pnl = (105.0 - 100.0) * 2
        slot.mark_flatten_complete(realized_pnl=pnl)
        assert slot.state == SlotState.FLAT
        assert slot.qty == 0
        assert slot.realized_pnl == pytest.approx(10.0)

    def test_short_exit_realizes_profit_with_correct_sign(self) -> None:
        slot = StrategySlot(slot_id="s1")
        slot.mark_entry_sent()
        # Short entry: sell 2 @ 100.
        slot.mark_entry_acked(Side.SELL, 2, 100.0)
        assert slot.side == Direction.SHORT
        # Cover 1 @ 95 -> profit of 5.
        slot.mark_entry_acked(Side.BUY, 1, 95.0)
        assert slot.qty == 1
        assert slot.realized_pnl == pytest.approx(5.0)
        # Cover remaining 1 @ 97 -> profit of 3.
        slot.mark_entry_acked(Side.BUY, 1, 97.0)
        assert slot.qty == 0
        assert slot.realized_pnl == pytest.approx(8.0)

    def test_flatten_guard_in_entering_state(self) -> None:
        slot = StrategySlot(slot_id="s1")
        slot.mark_entry_sent()
        assert not slot.can_flatten()


# ---------------------------------------------------------------------------
# AccountRegistry
# ---------------------------------------------------------------------------


class TestAccountRegistry:
    def test_register_and_resolve_single(self) -> None:
        reg = AccountRegistry()
        reg.register_account(Account(account_id="a1"))
        assert reg.resolve("a1") == ["a1"]

    def test_resolve_none_returns_all(self) -> None:
        reg = AccountRegistry()
        reg.register_account(Account(account_id="a1"))
        reg.register_account(Account(account_id="a2"))
        assert sorted(reg.resolve(None)) == ["a1", "a2"]

    def test_group_resolution(self) -> None:
        reg = AccountRegistry()
        reg.register_account(Account(account_id="a1"))
        reg.register_account(Account(account_id="a2"))
        reg.register_group(AccountGroup(group_id="g1", account_ids=["a1", "a2", "ghost"]))
        assert sorted(reg.resolve("g1")) == ["a1", "a2"]
        assert reg.resolve("missing") == []

    def test_adapter_binding(self) -> None:
        reg = AccountRegistry()
        adapter = FakeAdapter()
        reg.register_account(Account(account_id="a1"), adapter=adapter)
        assert reg.get_adapter("a1") is adapter
        reg.unregister_account("a1")
        assert reg.get_adapter("a1") is None


# ---------------------------------------------------------------------------
# ExecutionKernel orchestrator
# ---------------------------------------------------------------------------


class TestExecutionKernel:
    def test_enter_position_routes_to_adapter(self) -> None:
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
            tags={"strategy": "orb"},
        )
        results = asyncio.run(kernel.execute_command(cmd))
        assert results[0]["ok"]
        assert results[0]["slot"].endswith("orb:NQ")
        assert len(adapter.placed) == 1
        assert kernel.get_slot(results[0]["slot"])._state == SlotState.ENTERING

    def test_enter_unknown_account_reports_error(self) -> None:
        kernel = make_kernel()
        cmd = EnterPosition(account="ghost", symbol="NQ", side=Side.BUY, qty=1)
        results = asyncio.run(kernel.execute_command(cmd))
        assert not results[0]["ok"]

    def test_enter_no_adapter_reports_error(self) -> None:
        kernel = make_kernel()
        kernel.register_account(Account(account_id="a1"))
        cmd = EnterPosition(account="a1", symbol="NQ", side=Side.BUY, qty=1)
        results = asyncio.run(kernel.execute_command(cmd))
        assert not results[0]["ok"]
        assert "No broker adapter" in results[0]["error"]

    def test_idempotent_enter_skips_duplicate(self) -> None:
        kernel = make_kernel()
        adapter = FakeAdapter()
        kernel.register_account(Account(account_id="a1"), adapter=adapter)

        cmd = EnterPosition(account="a1", symbol="NQ", side=Side.BUY, qty=1)
        first = asyncio.run(kernel.execute_command(cmd))
        second = asyncio.run(kernel.execute_command(cmd))
        assert first[0]["ok"]
        # Busy slot blocks the second entry.
        assert not second[0]["ok"]
        assert "Cannot enter" in second[0]["error"]

    def test_kill_switch_blocks_entry(self) -> None:
        kernel = make_kernel()
        kernel.register_account(Account(account_id="a1"), adapter=FakeAdapter())
        kernel.risk_guard.activate_kill_switch()
        cmd = EnterPosition(account="a1", symbol="NQ", side=Side.BUY, qty=1)
        results = asyncio.run(kernel.execute_command(cmd))
        assert not results[0]["ok"]
        assert "Kill switch" in results[0]["error"]

    def test_capacity_rejects_overflow(self) -> None:
        kernel = make_kernel()
        kernel.register_account(Account(account_id="a1"), adapter=FakeAdapter())
        kernel.risk_capacity.max_contracts_global = 1
        cmd = EnterPosition(account="a1", symbol="NQ", side=Side.BUY, qty=5)
        results = asyncio.run(kernel.execute_command(cmd))
        assert not results[0]["ok"]
        assert "Exceeds global" in results[0]["error"]

    def test_fill_updates_slot_to_working(self) -> None:
        kernel = make_kernel()
        adapter = FakeAdapter()
        kernel.register_account(Account(account_id="a1"), adapter=adapter)

        cmd = EnterPosition(account="a1", symbol="NQ", side=Side.BUY, qty=2)
        results = asyncio.run(kernel.execute_command(cmd))
        slot_id = results[0]["slot"]
        slot = kernel.get_slot(slot_id)

        fill = FillEvent(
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
        kernel.on_fill(fill)
        kernel.on_fill(fill)  # duplicate must be ignored
        assert slot.state == SlotState.WORKING
        assert slot.qty == 2

    @pytest.mark.anyio
    async def test_flatten_all_closes_every_position(self) -> None:
        """Global flatten closes all slots with positions."""
        kernel = make_kernel()
        adapter = FakeAdapter()
        kernel.register_account(Account(account_id="a1"), adapter=adapter)
        kernel.register_account(Account(account_id="a2"), adapter=FakeAdapter())

        slot1 = kernel.ensure_slot("a1", "NQ", "orb")
        slot1.mark_entry_sent()
        slot1.mark_entry_acked(Side.BUY, 2, 100.0)
        slot2 = kernel.ensure_slot("a2", "ES", "crt")
        slot2.mark_entry_sent()
        slot2.mark_entry_acked(Side.SELL, 1, 200.0)

        flattened = await kernel.flatten_all()
        assert len(flattened) == 2
        assert all(r["ok"] for r in flattened)
        assert adapter.closes == [("a1", "NQ")]
        assert slot1.state == SlotState.FLAT
        assert slot2.state == SlotState.FLAT

    @pytest.mark.anyio
    async def test_flatten_account_closes_only_that_account(self) -> None:
        """Per-account flatten closes only slots owned by the target account."""
        kernel = make_kernel()
        a1_adapter = FakeAdapter()
        a2_adapter = FakeAdapter()
        kernel.register_account(Account(account_id="a1"), adapter=a1_adapter)
        kernel.register_account(Account(account_id="a2"), adapter=a2_adapter)

        slot1 = kernel.ensure_slot("a1", "NQ", "orb")
        slot1.mark_entry_sent()
        slot1.mark_entry_acked(Side.BUY, 2, 100.0)
        slot2 = kernel.ensure_slot("a2", "NQ", "orb")
        slot2.mark_entry_sent()
        slot2.mark_entry_acked(Side.BUY, 1, 100.0)

        flattened = await kernel.flatten_account("a1")
        assert len(flattened) == 1
        assert flattened[0]["ok"]
        assert flattened[0]["slot"] == slot1.slot_id
        assert a1_adapter.closes == [("a1", "NQ")]
        assert a2_adapter.closes == []
        assert slot1.state == SlotState.FLAT
        assert slot2.state == SlotState.WORKING

    def test_step_stops_triggers_stop(self) -> None:
        kernel = make_kernel()
        adapter = FakeAdapter()
        kernel.register_account(Account(account_id="a1"), adapter=adapter)

        stop_plan = StopPlan(
            levels=[StopLevel(qty=1, price=99.0, type="stop")]
        )
        cmd = EnterPosition(
            account="a1",
            symbol="NQ",
            side=Side.BUY,
            qty=1,
            entry_order=EntryOrderSpec(
                order_type=OrderType.MARKET, side=OrderSide.BUY, price=100.0
            ),
            stop_plan=stop_plan,
            tags={"strategy": "orb"},
        )
        results = asyncio.run(kernel.execute_command(cmd))
        slot_id = results[0]["slot"]
        kernel.get_slot(slot_id).mark_entry_acked(Side.BUY, 1, 100.0)

        actions = kernel.step_stops({"NQ": 98.5})
        assert len(actions) == 1
        assert actions[0].action_type == "STOP"

    def test_apply_stop_actions_places_market_exit(self) -> None:
        kernel = make_kernel()
        adapter = FakeAdapter()
        kernel.register_account(Account(account_id="a1"), adapter=adapter)

        slot = kernel.ensure_slot("a1", "NQ", "orb")
        slot.mark_entry_sent()
        slot.mark_entry_acked(Side.BUY, 2, 100.0)

        action = StopAction(
            slot_id=slot.slot_id,
            level_idx=0,
            action_type="STOP",
            price=99.0,
            qty=2,
            reduce_only=True,
        )
        results = asyncio.run(kernel.apply_stop_actions([action]))
        assert len(results) == 1
        assert results[0]["ok"]
        assert results[0]["action_type"] == "STOP"
        assert len(adapter.placed) == 1
        intent = adapter.placed[0]
        assert intent.order_type == "MARKET"
        assert intent.side == "sell"
        assert intent.qty == 2
        assert intent.tags["reduce_only"] == "True"
        assert intent.tags["action_type"] == "STOP"
        assert intent.idempotency_key.startswith("test-kernel:exit:")

    def test_apply_stop_actions_places_limit_target(self) -> None:
        kernel = make_kernel()
        adapter = FakeAdapter()
        kernel.register_account(Account(account_id="a1"), adapter=adapter)

        slot = kernel.ensure_slot("a1", "NQ", "orb")
        slot.mark_entry_sent()
        slot.mark_entry_acked(Side.SELL, 1, 100.0)

        action = StopAction(
            slot_id=slot.slot_id,
            level_idx=0,
            action_type="TARGET",
            price=97.0,
            qty=1,
            reduce_only=True,
        )
        results = asyncio.run(kernel.apply_stop_actions([action]))
        assert results[0]["ok"]
        intent = adapter.placed[0]
        assert intent.order_type == "LIMIT"
        assert intent.side == "buy"
        assert intent.limit_price == 97.0

    def test_apply_stop_actions_idempotent(self) -> None:
        kernel = make_kernel()
        adapter = FakeAdapter()
        kernel.register_account(Account(account_id="a1"), adapter=adapter)

        slot = kernel.ensure_slot("a1", "NQ", "orb")
        slot.mark_entry_sent()
        slot.mark_entry_acked(Side.BUY, 1, 100.0)

        action = StopAction(
            slot_id=slot.slot_id,
            level_idx=0,
            action_type="STOP",
            price=99.0,
            qty=1,
        )
        results1 = asyncio.run(kernel.apply_stop_actions([action]))
        results2 = asyncio.run(kernel.apply_stop_actions([action]))
        assert results1[0]["ok"]
        # Second call is idempotent and does not place a duplicate order.
        assert results2[0]["ok"]
        assert len(adapter.placed) == 1

    def test_apply_stop_actions_blocks_when_account_kill_switch_active(self) -> None:
        kernel = make_kernel()
        adapter = FakeAdapter()
        kernel.register_account(
            Account(account_id="a1", kill_switch_active=True), adapter=adapter
        )

        slot = kernel.ensure_slot("a1", "NQ", "orb")
        slot.mark_entry_sent()
        slot.mark_entry_acked(Side.BUY, 1, 100.0)

        action = StopAction(
            slot_id=slot.slot_id,
            level_idx=0,
            action_type="STOP",
            price=99.0,
            qty=1,
        )
        results = asyncio.run(kernel.apply_stop_actions([action]))
        assert not results[0]["ok"]
        assert "Kill switch" in results[0]["error"]
        assert len(adapter.placed) == 0

    def test_apply_stop_actions_unknown_slot_reports_error(self) -> None:
        kernel = make_kernel()
        adapter = FakeAdapter()
        kernel.register_account(Account(account_id="a1"), adapter=adapter)

        action = StopAction(
            slot_id="missing",
            level_idx=0,
            action_type="STOP",
            price=99.0,
            qty=1,
        )
        results = asyncio.run(kernel.apply_stop_actions([action]))
        assert not results[0]["ok"]
        assert results[0]["error"] == "Unknown slot"

    def test_apply_stop_actions_no_position_reports_error(self) -> None:
        kernel = make_kernel()
        adapter = FakeAdapter()
        kernel.register_account(Account(account_id="a1"), adapter=adapter)

        slot = kernel.ensure_slot("a1", "NQ", "orb")
        action = StopAction(
            slot_id=slot.slot_id,
            level_idx=0,
            action_type="STOP",
            price=99.0,
            qty=1,
        )
        results = asyncio.run(kernel.apply_stop_actions([action]))
        assert not results[0]["ok"]
        assert "no open position" in results[0]["error"].lower()

    def test_apply_stop_actions_no_adapter_reports_error(self) -> None:
        kernel = make_kernel()
        kernel.register_account(Account(account_id="a1"))

        slot = kernel.ensure_slot("a1", "NQ", "orb")
        slot.mark_entry_sent()
        slot.mark_entry_acked(Side.BUY, 1, 100.0)

        action = StopAction(
            slot_id=slot.slot_id,
            level_idx=0,
            action_type="STOP",
            price=99.0,
            qty=1,
        )
        results = asyncio.run(kernel.apply_stop_actions([action]))
        assert not results[0]["ok"]
        assert "No broker adapter" in results[0]["error"]

    def test_step_and_execute_stops_places_order(self) -> None:
        kernel = make_kernel()
        adapter = FakeAdapter()
        kernel.register_account(Account(account_id="a1"), adapter=adapter)

        stop_plan = StopPlan(
            levels=[StopLevel(qty=1, price=99.0, type="stop")]
        )
        target_plan = TargetPlan(
            levels=[TargetLevel(qty=1, price=105.0, type="limit")]
        )
        cmd = EnterPosition(
            account="a1",
            symbol="NQ",
            side=Side.BUY,
            qty=1,
            entry_order=EntryOrderSpec(
                order_type=OrderType.MARKET, side=OrderSide.BUY, price=100.0
            ),
            stop_plan=stop_plan,
            target_plan=target_plan,
            tags={"strategy": "orb"},
        )
        results = asyncio.run(kernel.execute_command(cmd))
        slot_id = results[0]["slot"]
        kernel.get_slot(slot_id).mark_entry_acked(Side.BUY, 1, 100.0)

        results = asyncio.run(kernel.step_and_execute_stops({"NQ": 105.5}))
        assert len(results) == 1
        assert results[0]["ok"]
        assert results[0]["action_type"] == "TARGET"
        assert len(adapter.placed) == 2  # entry + target exit

    def test_modify_stops_updates_plan(self) -> None:
        kernel = make_kernel()
        adapter = FakeAdapter()
        kernel.register_account(Account(account_id="a1"), adapter=adapter)

        cmd = EnterPosition(
            account="a1", symbol="NQ", side=Side.BUY, qty=1, tags={"strategy": "orb"}
        )
        results = asyncio.run(kernel.execute_command(cmd))
        slot_id = results[0]["slot"]

        new_plan = StopPlan(levels=[StopLevel(qty=1, price=95.0, type="stop")])
        mod = ModifyStops(slot_id=slot_id, stop_plan=new_plan)
        out = asyncio.run(kernel.execute_command(mod, slot_id=slot_id))
        assert out[0]["ok"]

    def test_flatten_via_adapter(self) -> None:
        kernel = make_kernel()
        adapter = FakeAdapter()
        kernel.register_account(Account(account_id="a1"), adapter=adapter)
        slot = kernel.ensure_slot("a1", "NQ", "orb")
        slot.mark_entry_sent()
        slot.mark_entry_acked(Side.BUY, 1, 100.0)
        assert slot.state == SlotState.WORKING

        out = asyncio.run(
            kernel.execute_command(FlattenSlot(slot_id=slot.slot_id), slot_id=slot.slot_id)
        )
        assert out[0]["ok"]
        assert adapter.closes == [("a1", "NQ")]
        assert slot.state == SlotState.FLAT

    def test_reconcile_detects_ghost_position(self) -> None:
        kernel = make_kernel()
        adapter = FakeAdapter()
        kernel.register_account(Account(account_id="a1"), adapter=adapter)
        adapter.positions = [
            PositionSnapshot(
                account_id="a1",
                symbol="NQ",
                size=3,
                average_price=100.0,
                direction=Direction.LONG,
            )
        ]
        dis = asyncio.run(kernel.reconcile())
        types_ = {d.discrepancy_type for d in dis}
        assert "GHOST_POSITION" in types_

    def test_separate_accounts_do_not_share_slots(self) -> None:
        """Two accounts trading the same symbol/strategy get independent slots."""
        kernel = make_kernel()
        adapter1 = FakeAdapter()
        adapter2 = FakeAdapter()
        kernel.register_account(Account(account_id="a1"), adapter=adapter1)
        kernel.register_account(Account(account_id="a2"), adapter=adapter2)

        cmd = EnterPosition(
            account="a1",
            symbol="NQ",
            side=Side.BUY,
            qty=1,
            entry_order=EntryOrderSpec(
                order_type=OrderType.MARKET, side=OrderSide.BUY, price=100.0
            ),
            tags={"strategy": "orb"},
        )
        r1 = asyncio.run(kernel.execute_command(cmd))
        cmd2 = EnterPosition(
            account="a2",
            symbol="NQ",
            side=Side.BUY,
            qty=1,
            entry_order=EntryOrderSpec(
                order_type=OrderType.MARKET, side=OrderSide.BUY, price=100.0
            ),
            tags={"strategy": "orb"},
        )
        r2 = asyncio.run(kernel.execute_command(cmd2))

        assert r1[0]["ok"]
        assert r2[0]["ok"]
        assert r1[0]["slot"] != r2[0]["slot"]
        slot1 = kernel.get_slot(r1[0]["slot"])
        slot2 = kernel.get_slot(r2[0]["slot"])
        assert slot1.account_id == "a1"
        assert slot2.account_id == "a2"
        assert slot1.state == SlotState.ENTERING
        assert slot2.state == SlotState.ENTERING
