# CHANGE_SUMMARY
# 2026-08-10  swarm_impl
#   - Added runtime sync-mode tests:
#     * Entering a sync group registers the desired position.
#     * A fill on one member triggers a repair order for laggard members.
#     * Flattening one member of a sync group flattens all members and clears
#       the desired position.
#   - Added imports for EnterPosition, FlattenSlot, FillEvent, EntryOrderSpec,
#     OrderSide, OrderType, Side, and datetime.
# WHY: Evaluation-only tests are not enough for "true sync mode"; these tests
#      verify the kernel actively repairs drift and coherently flattens groups.
#
# 2026-08-10  swarm_impl
#   - Added unit tests for account-group position sync:
#     * AccountGroup ``sync_positions`` flag.
#     * AccountGroupSync evaluation helper.
#     * ExecutionKernel.evaluate_group_sync() end-to-end with fake brokers.
# WHY: AccountGroup previously had no sync behaviour; these tests lock in the
#      divergence-detection contract and protect against regressions in the
#      multi-account sync path.

"""Tests for account-group position synchronisation."""

from __future__ import annotations

import asyncio
import datetime as dt
from pathlib import Path
from typing import Any

from execution_kernel.account.account import Account, AccountGroup
from execution_kernel.account.group_sync import AccountGroupSync
from execution_kernel.config import KernelConfig
from execution_kernel.kernel import ExecutionKernel
from execution_kernel.strategy.commands import EnterPosition, FlattenSlot
from execution_kernel.types import (
    Direction,
    EntryOrderSpec,
    FillEvent,
    OrderResult,
    OrderSide,
    OrderType,
    PositionSnapshot,
    Side,
)


class FakeAdapter:
    """Minimal broker adapter double for group-sync tests."""

    def __init__(self, positions: list[PositionSnapshot] | None = None) -> None:
        self.positions: list[PositionSnapshot] = positions or []
        self.placed: list[Any] = []
        self.closed: list[tuple[str, str]] = []

    async def place_order(self, intent: Any) -> OrderResult:
        self.placed.append(intent)
        return OrderResult(success=True, order_id=f"o{len(self.placed)}")

    async def cancel_order(self, order_id: str) -> Any:
        return type("CR", (), {"success": True, "order_id": str(order_id)})()

    async def modify_order(self, order_id: str, update: Any) -> Any:
        return type("MR", (), {"success": True, "order_id": str(order_id)})()

    async def get_positions(self, account: str) -> list[PositionSnapshot]:
        return self.positions

    async def get_orders(self, account: str) -> list[Any]:
        return []

    async def close_position(self, account: str, symbol: str) -> Any:
        self.closed.append((account, symbol))
        return type("CL", (), {"success": True, "closed_qty": 1})()


def make_kernel() -> ExecutionKernel:
    cfg = KernelConfig(data_dir=Path("/tmp/ek-test-data"))
    return ExecutionKernel(config=cfg, kernel_id="test-kernel")


class TestAccountGroupSyncFlag:
    def test_group_sync_positions_defaults_false(self) -> None:
        group = AccountGroup(group_id="g1", account_ids=["a1", "a2"])
        assert group.sync_positions is False

    def test_group_sync_positions_can_be_enabled(self) -> None:
        group = AccountGroup(
            group_id="g1", account_ids=["a1", "a2"], sync_positions=True
        )
        assert group.sync_positions is True


class TestAccountGroupSyncEvaluate:
    def test_all_flat_is_in_sync(self) -> None:
        result = AccountGroupSync.evaluate("g1", ["a1", "a2"], [])
        assert result.group_id == "g1"
        assert result.in_sync is True
        assert result.symbols == {}

    def test_identical_long_positions_are_in_sync(self) -> None:
        positions = [
            PositionSnapshot(
                account_id="a1",
                symbol="NQ",
                size=2,
                direction=Direction.LONG,
                average_price=100.0,
            ),
            PositionSnapshot(
                account_id="a2",
                symbol="NQ",
                size=2,
                direction=Direction.LONG,
                average_price=100.0,
            ),
        ]
        result = AccountGroupSync.evaluate("g1", ["a1", "a2"], positions)
        assert result.in_sync is True
        status = result.symbols["NQ"]
        assert status.in_sync is True
        assert status.target_signed_size == 2
        assert status.positions == {"a1": 2, "a2": 2}
        assert status.deltas == {"a1": 0, "a2": 0}

    def test_divergent_size_detected(self) -> None:
        positions = [
            PositionSnapshot(
                account_id="a1",
                symbol="NQ",
                size=2,
                direction=Direction.LONG,
                average_price=100.0,
            ),
            PositionSnapshot(
                account_id="a2",
                symbol="NQ",
                size=0,
                direction=Direction.LONG,
                average_price=0.0,
            ),
        ]
        result = AccountGroupSync.evaluate("g1", ["a1", "a2"], positions)
        assert result.in_sync is False
        status = result.symbols["NQ"]
        assert status.in_sync is False
        assert status.target_signed_size == 2
        assert status.positions == {"a1": 2, "a2": 0}
        assert status.deltas == {"a1": 0, "a2": 2}

    def test_opposite_directions_detected(self) -> None:
        positions = [
            PositionSnapshot(
                account_id="a1",
                symbol="NQ",
                size=1,
                direction=Direction.LONG,
                average_price=100.0,
            ),
            PositionSnapshot(
                account_id="a2",
                symbol="NQ",
                size=1,
                direction=Direction.SHORT,
                average_price=100.0,
            ),
        ]
        result = AccountGroupSync.evaluate("g1", ["a1", "a2"], positions)
        assert result.in_sync is False
        status = result.symbols["NQ"]
        assert status.target_signed_size == 1
        assert status.positions == {"a1": 1, "a2": -1}
        assert status.deltas == {"a1": 0, "a2": 2}

    def test_missing_member_treated_as_flat(self) -> None:
        positions = [
            PositionSnapshot(
                account_id="a1",
                symbol="NQ",
                size=1,
                direction=Direction.LONG,
                average_price=100.0,
            ),
        ]
        result = AccountGroupSync.evaluate("g1", ["a1", "a2"], positions)
        assert result.in_sync is False
        status = result.symbols["NQ"]
        assert status.positions == {"a1": 1, "a2": 0}
        assert status.deltas == {"a1": 0, "a2": 1}

    def test_unregistered_accounts_ignored(self) -> None:
        positions = [
            PositionSnapshot(
                account_id="ghost",
                symbol="NQ",
                size=5,
                direction=Direction.LONG,
                average_price=100.0,
            ),
        ]
        result = AccountGroupSync.evaluate("g1", ["a1", "a2"], positions)
        assert result.in_sync is True
        assert result.symbols == {}

    def test_multiple_symbols_evaluated_independently(self) -> None:
        positions = [
            PositionSnapshot(
                account_id="a1",
                symbol="NQ",
                size=1,
                direction=Direction.LONG,
                average_price=100.0,
            ),
            PositionSnapshot(
                account_id="a2",
                symbol="NQ",
                size=1,
                direction=Direction.LONG,
                average_price=100.0,
            ),
            PositionSnapshot(
                account_id="a1",
                symbol="ES",
                size=1,
                direction=Direction.LONG,
                average_price=2000.0,
            ),
            PositionSnapshot(
                account_id="a2",
                symbol="ES",
                size=0,
                direction=Direction.LONG,
                average_price=0.0,
            ),
        ]
        result = AccountGroupSync.evaluate("g1", ["a1", "a2"], positions)
        assert result.in_sync is False
        assert result.symbols["NQ"].in_sync is True
        assert result.symbols["ES"].in_sync is False
        assert result.symbols["ES"].deltas == {"a1": 0, "a2": 1}


class TestExecutionKernelGroupSync:
    def test_evaluate_unknown_group_returns_error(self) -> None:
        kernel = make_kernel()
        result = asyncio.run(kernel.evaluate_group_sync("missing"))
        assert result.in_sync is False
        assert result.error == "Unknown group: missing"

    def test_evaluate_non_sync_group_returns_error(self) -> None:
        kernel = make_kernel()
        kernel.register_group(
            AccountGroup(group_id="g1", account_ids=["a1", "a2"], sync_positions=False)
        )
        result = asyncio.run(kernel.evaluate_group_sync("g1"))
        assert result.in_sync is False
        assert "not in sync mode" in (result.error or "")

    def test_evaluate_sync_group_with_divergent_positions(self) -> None:
        kernel = make_kernel()
        kernel.register_account(
            Account(account_id="a1"),
            adapter=FakeAdapter(
                positions=[
                    PositionSnapshot(
                        account_id="a1",
                        symbol="NQ",
                        size=2,
                        direction=Direction.LONG,
                        average_price=100.0,
                    )
                ]
            ),
        )
        kernel.register_account(
            Account(account_id="a2"),
            adapter=FakeAdapter(
                positions=[
                    PositionSnapshot(
                        account_id="a2",
                        symbol="NQ",
                        size=1,
                        direction=Direction.LONG,
                        average_price=100.0,
                    )
                ]
            ),
        )
        kernel.register_group(
            AccountGroup(group_id="g1", account_ids=["a1", "a2"], sync_positions=True)
        )

        result = asyncio.run(kernel.evaluate_group_sync("g1"))
        assert result.in_sync is False
        assert result.error is None
        status = result.symbols["NQ"]
        assert status.target_signed_size == 2
        assert status.positions == {"a1": 2, "a2": 1}
        assert status.deltas == {"a1": 0, "a2": 1}

    def test_evaluate_sync_group_ignores_unregistered_member(self) -> None:
        kernel = make_kernel()
        kernel.register_account(
            Account(account_id="a1"),
            adapter=FakeAdapter(
                positions=[
                    PositionSnapshot(
                        account_id="a1",
                        symbol="NQ",
                        size=1,
                        direction=Direction.LONG,
                        average_price=100.0,
                    )
                ]
            ),
        )
        kernel.register_group(
            AccountGroup(
                group_id="g1",
                account_ids=["a1", "ghost"],
                sync_positions=True,
            )
        )

        result = asyncio.run(kernel.evaluate_group_sync("g1"))
        assert result.in_sync is True
        assert result.symbols["NQ"].positions == {"a1": 1}


class TestExecutionKernelGroupSyncRuntime:
    """Runtime position-synchronisation behaviour for sync-mode groups."""

    def test_enter_sync_group_registers_desired_position(self) -> None:
        kernel = make_kernel()
        adapter1 = FakeAdapter()
        adapter2 = FakeAdapter()
        kernel.register_account(Account(account_id="a1"), adapter=adapter1)
        kernel.register_account(Account(account_id="a2"), adapter=adapter2)
        kernel.register_group(
            AccountGroup(
                group_id="g1", account_ids=["a1", "a2"], sync_positions=True
            )
        )

        cmd = EnterPosition(
            account="g1",
            symbol="NQ",
            side=Side.BUY,
            qty=2,
            entry_order=EntryOrderSpec(
                order_type=OrderType.MARKET, side=OrderSide.BUY, price=100.0
            ),
            tags={"strategy": "orb"},
        )
        results = asyncio.run(kernel.execute_command(cmd))
        assert len(results) == 2
        assert all(r["ok"] for r in results)
        assert kernel.group_sync.desired("g1", "NQ") == (Direction.LONG, 2)

    def test_fill_on_one_member_repairs_laggard(self) -> None:
        kernel = make_kernel()
        adapter1 = FakeAdapter()
        adapter2 = FakeAdapter()
        kernel.register_account(Account(account_id="a1"), adapter=adapter1)
        kernel.register_account(Account(account_id="a2"), adapter=adapter2)
        kernel.register_group(
            AccountGroup(
                group_id="g1", account_ids=["a1", "a2"], sync_positions=True
            )
        )

        cmd = EnterPosition(
            account="g1",
            symbol="NQ",
            side=Side.BUY,
            qty=2,
            entry_order=EntryOrderSpec(
                order_type=OrderType.MARKET, side=OrderSide.BUY, price=100.0
            ),
            tags={"strategy": "orb"},
        )
        results = asyncio.run(kernel.execute_command(cmd))
        slot_id_a1 = results[0]["slot"]

        fill = FillEvent(
            fill_id="f1",
            order_id="o1",
            account_id="a1",
            side=Side.BUY,
            qty=2,
            price=100.0,
            timestamp=dt.datetime.now(dt.UTC),
            symbol="NQ",
            tags={"slot_id": slot_id_a1},
        )
        asyncio.run(kernel.on_fill_and_sync(fill))

        # a1 is filled; a2 should receive a repair order for 2 contracts.
        # The original group order to a2 plus the repair order both appear
        # because each intent now carries a unique idempotency key.
        assert len(adapter2.placed) == 2
        repair = adapter2.placed[-1]
        assert repair.account_id == "a2"
        assert repair.qty == 2
        assert repair.order_type == OrderType.MARKET

    def test_flatten_sync_group_flattens_all_members(self) -> None:
        kernel = make_kernel()
        adapter1 = FakeAdapter()
        adapter2 = FakeAdapter()
        kernel.register_account(Account(account_id="a1"), adapter=adapter1)
        kernel.register_account(Account(account_id="a2"), adapter=adapter2)
        kernel.register_group(
            AccountGroup(
                group_id="g1", account_ids=["a1", "a2"], sync_positions=True
            )
        )

        cmd = EnterPosition(
            account="g1",
            symbol="NQ",
            side=Side.BUY,
            qty=1,
            entry_order=EntryOrderSpec(
                order_type=OrderType.MARKET, side=OrderSide.BUY, price=100.0
            ),
            tags={"strategy": "orb"},
        )
        results = asyncio.run(kernel.execute_command(cmd))
        slot_id_a1 = results[0]["slot"]
        slot1 = kernel.get_slot(slot_id_a1)
        slot1.mark_entry_acked(Side.BUY, 1, 100.0)
        slot_id_a2 = results[1]["slot"]
        slot2 = kernel.get_slot(slot_id_a2)
        slot2.mark_entry_acked(Side.BUY, 1, 100.0)

        flatten_results = asyncio.run(
            kernel.execute_command(FlattenSlot(slot_id=slot_id_a1))
        )
        # One result per member slot.
        assert len(flatten_results) == 2
        assert adapter1.closed == [("a1", "NQ")]
        assert adapter2.closed == [("a2", "NQ")]
        assert kernel.group_sync.desired("g1", "NQ") is None


__all__ = ["FakeAdapter"]
