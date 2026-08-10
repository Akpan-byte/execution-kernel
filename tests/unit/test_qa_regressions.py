# CHANGE_SUMMARY
# 2026-08-09  opencode
#   - Added QA regression tests for broker-failure rollback paths discovered
#     during the agent-swarm quality-assurance pass.
#   - Tests that a rejected entry placement returns the slot to FLAT (not stuck
#     ENTERING) and that a failed flatten decrements pending actions so the
#     slot remains WORKING and can be retried.
# WHY: The swarm static audit found these two state-machine gaps; these tests
#      prevent regression on the live path.

"""QA regression tests for failure rollback paths."""

from __future__ import annotations

from pathlib import Path

import pytest

from execution_kernel.account.account import Account
from execution_kernel.broker.paper import PaperBrokerAdapter
from execution_kernel.config import KernelConfig
from execution_kernel.kernel import ExecutionKernel
from execution_kernel.strategy.commands import EnterPosition, FlattenSlot
from execution_kernel.strategy.slot import SlotState
from execution_kernel.types import (
    CloseResult,
    EntryOrderSpec,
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

    slot = kernel.get_slot("qa-entry:strat:NQ")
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
