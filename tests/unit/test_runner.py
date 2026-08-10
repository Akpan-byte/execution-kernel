# CHANGE_SUMMARY
# 2026-08-10  qa-agent
#   - Added unit tests for KernelRunner and BarFeeder covering:
#     bar-feeder exhaust/reset, live loop with BarFeeder, step_bars shortcut,
#     strategy registration, command dispatch error handling, and stop().
# 2026-08-10  qa-agent
#   - Corrected runner tests to use a deterministic market-order test strategy
#     and the real kernel slot-id format (kernel_id:tag:symbol). OrbV5Adapter
#     emits stop-market orders that only fill when the broker mid-price is
#     explicitly set, so it is not suitable for an unassisted runner.run() test.
# WHY: runner.py had only 42% coverage and the E2E tests manually drove bars
#      instead of exercising KernelRunner.run() / _consume_broker_events().

"""Tests for the operational runner that wires feed, strategies, and kernel."""

from __future__ import annotations

import asyncio
import datetime as dt
from pathlib import Path
from tempfile import mkdtemp
from typing import Any

import pytest

from execution_kernel.account.account import Account
from execution_kernel.broker.paper import PaperBrokerAdapter
from execution_kernel.config import KernelConfig
from execution_kernel.interfaces import StrategyContext
from execution_kernel.kernel import ExecutionKernel
from execution_kernel.runner import BarFeeder, KernelRunner
from execution_kernel.strategy.adapter import StrategyAdapter
from execution_kernel.strategy.commands import EnterPosition
from execution_kernel.types import Bar, OrderSide, OrderType, Side


class MarketOrderTestStrategy(StrategyAdapter):
    """Deterministic strategy that enters long on the first bar it sees."""

    def __init__(self, symbol: str, tag: str = "TEST") -> None:
        self.symbol = symbol
        self._tag = tag
        self.account: str | None = None
        self._fired = False

    @property
    def tag(self) -> str:
        return self._tag

    async def on_bar(self, bar: Bar, ctx: StrategyContext) -> list[Any]:
        if self._fired:
            return []
        self._fired = True
        return [
            EnterPosition(
                account=self.account,
                symbol=self.symbol,
                side=Side.BUY,
                qty=1,
                entry_order=_market_entry(),
                tags={"strategy": self._tag},
            )
        ]

    async def on_quote(self, quote: Any, ctx: StrategyContext) -> list[Any]:
        return []

    async def on_fill(self, fill: Any, ctx: StrategyContext) -> list[Any]:
        return []

    async def on_position_update(self, position: Any, ctx: StrategyContext) -> list[Any]:
        return []


def _market_entry() -> Any:
    from execution_kernel.types import EntryOrderSpec

    return EntryOrderSpec(order_type=OrderType.MARKET, side=OrderSide.BUY, price=100.0)


def _bars(symbol: str = "NQ", n: int = 5) -> list[Bar]:
    now = dt.datetime(2026, 1, 5, 9, 30)
    return [
        Bar(
            timestamp=now + dt.timedelta(minutes=i),
            open=100.0 + i,
            high=101.0 + i,
            low=99.0 + i,
            close=100.0 + i,
            symbol=symbol,
            time_min=570 + i,
        )
        for i in range(n)
    ]


def _kernel() -> ExecutionKernel:
    return ExecutionKernel(
        config=KernelConfig(data_dir=Path(mkdtemp(prefix="ek-runner-"))),
        kernel_id="runner-test",
    )


@pytest.mark.anyio
async def test_bar_feeder_exhausts_and_resets() -> None:
    bars = [
        Bar(
            timestamp=dt.datetime(2026, 1, 5, 9, 30),
            open=100.0,
            high=101.0,
            low=99.0,
            close=100.0,
            symbol="NQ",
        )
    ]
    feeder = BarFeeder(bars=bars)
    assert await feeder.next_bar() is bars[0]
    assert await feeder.next_bar() is None
    feeder.reset()
    assert await feeder.next_bar() is bars[0]


@pytest.mark.anyio
async def test_kernel_runner_live_loop_with_bar_feeder() -> None:
    kernel = _kernel()
    broker = PaperBrokerAdapter()
    kernel.register_account(Account(account_id="paper"), adapter=broker)
    strat = MarketOrderTestStrategy("NQ")
    runner = KernelRunner.from_components(
        kernel=kernel, broker=broker, strategies=[strat], account_id="paper"
    )
    runner.feed = BarFeeder(bars=_bars())

    await broker.connect()
    # Market orders fill at the broker's current mid-price (0.0 for this test).
    await asyncio.wait_for(runner.run(), timeout=5.0)

    slot = kernel.get_slot("runner-test:paper:TEST:NQ")
    assert slot is not None
    assert slot.state in ("WORKING", "ENTERING")


@pytest.mark.anyio
async def test_kernel_runner_step_bars_shortcut() -> None:
    kernel = _kernel()
    broker = PaperBrokerAdapter()
    kernel.register_account(Account(account_id="paper"), adapter=broker)
    strat = MarketOrderTestStrategy("NQ")
    runner = KernelRunner.from_components(
        kernel=kernel, broker=broker, strategies=[strat], account_id="paper"
    )

    await runner.step_bars(_bars())
    slot = kernel.get_slot("runner-test:paper:TEST:NQ")
    assert slot is not None


@pytest.mark.anyio
async def test_kernel_runner_register_strategy_late() -> None:
    kernel = _kernel()
    broker = PaperBrokerAdapter()
    runner = KernelRunner(kernel=kernel, broker=broker, strategies=[])
    strat = MarketOrderTestStrategy("NQ")
    runner.register_strategy(strat, account_id="paper")
    assert strat.tag in runner.slot_map
    # The runner should set the account when the strategy has none.
    assert getattr(strat, "account", None) == "paper"


@pytest.mark.anyio
async def test_kernel_runner_dispatch_swallows_command_errors() -> None:
    """A crashing command dispatch must not kill the runner loop."""

    class BadPort:
        async def submit_command(self, _cmd: Any) -> None:
            raise RuntimeError("port explosion")

    kernel = _kernel()
    broker = PaperBrokerAdapter()
    runner = KernelRunner(kernel=kernel, broker=broker, strategies=[])
    runner._port = BadPort()  # type: ignore[assignment]

    cmd = EnterPosition(
        account="paper", symbol="NQ", side=Side.BUY, qty=1, tags={"strategy": "test"}
    )
    await runner._dispatch([cmd], slot_id="test-slot")


@pytest.mark.anyio
async def test_kernel_runner_stop_breaks_live_loop() -> None:
    kernel = _kernel()
    broker = PaperBrokerAdapter()
    runner = KernelRunner(kernel=kernel, broker=broker, strategies=[])

    async def _later_stop() -> None:
        await asyncio.sleep(0.05)
        runner.stop()

    asyncio.create_task(_later_stop())
    await asyncio.wait_for(runner.run(), timeout=2.0)
