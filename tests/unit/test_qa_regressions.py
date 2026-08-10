# CHANGE_SUMMARY
# 2026-08-09  opencode
#   - Added QA regression tests for broker-failure rollback paths discovered
#     during the agent-swarm quality-assurance pass.
#   - Added tests for OrderManager working-order tracking + MISSING_ORDER
#     reconcile detection, and RiskGuard kill-switch wiring via fills and
#     account snapshots.
# 2026-08-10  qa-agent
#   - Updated hard-coded slot-id assertion to the new account-scoped format
#     (kernel_id:account_id:tag:symbol).
# WHY: Slot IDs now include account_id to prevent cross-account contamination.

"""QA regression tests for failure rollback paths."""

from __future__ import annotations

from pathlib import Path

import pytest

from execution_kernel.account.account import Account
from execution_kernel.broker.paper import PaperBrokerAdapter
from execution_kernel.config import KernelConfig
from execution_kernel.events import AccountSnapshotReceived, OrderCancelled
from execution_kernel.kernel import ExecutionKernel
from execution_kernel.strategy.commands import EnterPosition, FlattenSlot
from execution_kernel.strategy.slot import SlotState
from execution_kernel.types import (
    AccountSnapshot,
    CloseResult,
    EntryOrderSpec,
    FillEvent,
    OrderIntent,
    OrderResult,
    OrderSide,
    OrderType,
    Side,
)


class FailingBrokerAdapter(PaperBrokerAdapter):
    """Paper broker that can be toggled to fail placement or close."""

    def __init__(self) -> None:
        super().__init__()
        self.fail_place = False
        self.fail_close = False

    async def place_order(self, intent) -> OrderResult:
        """Fail placement when requested, otherwise delegate to paper."""
        if self.fail_place:
            return OrderResult(success=False, error_message="simulated placement failure")
        return await super().place_order(intent)

    async def close_position(self, account: str, symbol: str) -> CloseResult:
        """Fail close when requested, otherwise delegate to paper."""
        if self.fail_close:
            return CloseResult(success=False, error_message="simulated close failure")
        return await super().close_position(account, symbol)


def _kernel_with(broker: PaperBrokerAdapter, kernel_id: str, account_id: str) -> ExecutionKernel:
    kernel = ExecutionKernel(
        config=KernelConfig(data_dir=Path(f"/tmp/ek-qa-{kernel_id}")),
        kernel_id=kernel_id,
    )
    kernel.register_account(Account(account_id=account_id), adapter=broker)
    return kernel


@pytest.mark.asyncio
async def test_failed_entry_rolls_back_slot_to_flat() -> None:
    """A broker rejecting an entry must not leave the slot stuck ENTERING."""
    broker = FailingBrokerAdapter()
    broker.fail_place = True
    kernel = _kernel_with(broker, "qa-entry", "paper")

    result = await kernel.execute_command(
        EnterPosition(
            account="paper",
            symbol="NQ",
            side=Side.BUY,
            qty=1,
            entry_order=EntryOrderSpec(
                order_type=OrderType.MARKET,
                side=OrderSide.BUY,
            ),
        )
    )
    assert not result[0]["ok"]

    slot = kernel.get_slot("qa-entry:paper:strat:NQ")
    assert slot is not None
    assert slot.state == SlotState.FLAT
    assert slot.qty == 0
    assert not slot.is_busy


@pytest.mark.asyncio
async def test_failed_flatten_rolls_back_pending_actions() -> None:
    """A failed flatten must leave the slot WORKING and retryable."""
    broker = FailingBrokerAdapter()
    broker.fail_close = True
    kernel = _kernel_with(broker, "qa-flatten", "paper")

    slot = kernel.ensure_slot("paper", "NQ", "strat")
    slot.mark_entry_sent()
    slot.mark_entry_acked(Side.BUY, 1, 20000.0)
    assert slot.state == SlotState.WORKING

    result = await kernel.execute_command(FlattenSlot(slot_id=slot.slot_id))
    assert not result[0]["ok"]
    assert slot.state == SlotState.WORKING
    assert not slot.is_busy, "slot stuck busy after failed flatten"

    broker.fail_close = False
    result = await kernel.execute_command(FlattenSlot(slot_id=slot.slot_id))
    assert result[0]["ok"]
    assert slot.state == SlotState.FLAT
    assert slot.qty == 0


@pytest.mark.asyncio
async def test_order_manager_tracks_working_orders_and_reconcile_detects_missing() -> None:
    """Placed orders live in OrderManager; reconcile spots broker-only orders."""
    broker = PaperBrokerAdapter()
    kernel = _kernel_with(broker, "qa-orders", "paper")

    result = await kernel.execute_command(
        EnterPosition(
            account="paper",
            symbol="NQ",
            side=Side.BUY,
            qty=1,
            entry_order=EntryOrderSpec(
                order_type=OrderType.MARKET,
                side=OrderSide.BUY,
            ),
        )
    )
    assert result[0]["ok"]
    order_id = result[0]["order_id"]
    assert order_id in kernel.order_manager._working_orders

    # Cancel the kernel order. Under the broker-authoritative model the local
    # working-order book keeps the order until the broker emits OrderCancelled.
    cancel_res = await kernel.order_manager.cancel_order(order_id, broker)
    assert cancel_res.success
    assert order_id in kernel.order_manager._working_orders

    kernel.order_manager.on_broker_event(
        OrderCancelled(broker_order_id=order_id)
    )
    assert order_id not in kernel.order_manager._working_orders

    # Place an order directly with the broker, bypassing the kernel.
    direct = OrderIntent(
        intent_id="direct",
        account_id="paper",
        symbol="NQ",
        order_type=OrderType.LIMIT,
        side=OrderSide.BUY,
        qty=1,
        limit_price=100.0,
    )
    direct_res = await broker.place_order(direct)
    assert direct_res.success

    discrepancies = await kernel.reconcile()
    missing = [d for d in discrepancies if d.discrepancy_type == "MISSING_ORDER"]
    assert any(str(direct_res.order_id) in d.broker_value for d in missing)


@pytest.mark.asyncio
async def test_risk_guard_drawdown_kill_switch_wired_via_account_snapshot() -> None:
    """AccountSnapshotReceived events feed equity into the risk guard."""
    broker = PaperBrokerAdapter()
    kernel = _kernel_with(broker, "qa-risk", "paper")
    kernel.risk_guard.max_drawdown_pct = 0.05

    kernel.on_broker_event(
        AccountSnapshotReceived(account=AccountSnapshot(account_id="paper", equity=100000.0))
    )
    assert not kernel.risk_guard.kill_switch_active

    kernel.on_broker_event(
        AccountSnapshotReceived(account=AccountSnapshot(account_id="paper", equity=94000.0))
    )
    assert kernel.risk_guard.kill_switch_active


@pytest.mark.asyncio
async def test_risk_guard_daily_loss_kill_switch_wired_via_fill() -> None:
    """Closing fills with realized loss feed the daily-loss kill switch."""
    from datetime import UTC, datetime

    kernel = _kernel_with(PaperBrokerAdapter(), "qa-risk2", "paper")
    kernel.risk_guard.max_daily_loss = 100.0

    slot = kernel.ensure_slot("paper", "NQ", "strat")
    slot.mark_entry_sent()
    slot.mark_entry_acked(Side.BUY, 1, 20000.0)

    kernel.on_fill(
        FillEvent(
            fill_id="loss-1",
            order_id="o1",
            account_id="paper",
            side=Side.SELL,
            qty=1,
            price=19900.0,
            timestamp=datetime.now(UTC),
            symbol="NQ",
            tags={"slot_id": slot.slot_id},
        )
    )
    assert kernel.risk_guard.kill_switch_active
    assert kernel.risk_guard._daily_realized_loss == pytest.approx(100.0)
