# CHANGE_SUMMARY
# 2026-08-09  opencode
#   - Added KernelRunner: the operational loop that connects a market feed and
#     a broker adapter, drives bars into strategy adapters, dispatches the
#     resulting commands through the ExecutionKernel, and forwards broker
#     fill/position events back into the kernel.
#   - Supports two feed sources: a live MarketDataAdapter (ProjectXFeedAdapter)
#     and a packaged BarFeeder that replays historical bars from a list.
# 2026-08-10  qa-agent
#   - Added a None-guard for ``StrategyPort`` in ``_dispatch`` and replaced the
#     bare ``try/except/pass`` in the shutdown path with
#     ``contextlib.suppress`` for cleaner lint/type checking.
# WHY: Phase 8/9 paper parity — a single runner must replace the legacy v5 /
#      Nitro "orchestration loop" wiring broker, feed, strategy, kernel.

"""Operational runner: feed -> strategies -> ExecutionKernel -> broker."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from execution_kernel.kernel import ExecutionKernel
from execution_kernel.strategy.context import KernelContext
from execution_kernel.strategy_port import StrategyPort

if TYPE_CHECKING:
    from execution_kernel.broker.adapter import BrokerAdapter
    from execution_kernel.events import BrokerEvent
    from execution_kernel.interfaces import StrategyAdapter

logger = logging.getLogger(__name__)


@dataclass
class BarFeeder:
    """Replay historical bars into the runner for paper parity / backtests."""

    bars: list[Any]
    _index: int = 0

    async def next_bar(self) -> Any | None:
        if self._index >= len(self.bars):
            return None
        bar = self.bars[self._index]
        self._index += 1
        return bar

    def reset(self) -> None:
        self._index = 0


@dataclass(slots=True)
class KernelRunner:
    """Owns the event loop wiring strategy adapters to the kernel and broker."""

    kernel: ExecutionKernel
    broker: BrokerAdapter
    strategies: list[StrategyAdapter] = field(default_factory=list)
    slot_map: dict[str, StrategyAdapter] = field(default_factory=dict, repr=False)
    feed: Any = None
    poll_interval: float = 0.5
    _port: StrategyPort | None = field(default=None, repr=False)
    _shutdown: asyncio.Event = field(default_factory=asyncio.Event)

    def __post_init__(self) -> None:
        self._port = StrategyPort(self.kernel)

    @classmethod
    def from_components(
        cls,
        kernel: ExecutionKernel,
        broker: BrokerAdapter,
        strategies: list[StrategyAdapter],
        account_id: str | None = None,
    ) -> KernelRunner:
        """Build a runner and register each strategy against its broker account."""
        runner = cls(kernel=kernel, broker=broker, strategies=strategies)
        for strat in strategies:
            if account_id and not getattr(strat, "account", None):
                strat.account = account_id  # type: ignore[attr-defined]
            runner.slot_map[strat.tag] = strat
        return runner

    def register_strategy(self, strategy: StrategyAdapter, account_id: str | None = None) -> None:
        self.strategies.append(strategy)
        if account_id and not getattr(strategy, "account", None):
            strategy.account = account_id  # type: ignore[attr-defined]
        self.slot_map[strategy.tag] = strategy

    async def _dispatch(self, commands: list[Any], slot_id: str) -> None:
        port = self._port
        if port is None:
            logger.error("strategy port not initialised for slot %s", slot_id)
            return
        for cmd in commands:
            if cmd is None:
                continue
            try:
                await port.submit_command(cmd)
            except Exception:  # noqa: BLE001
                logger.exception("command dispatch failed for slot %s", slot_id)

    async def _on_bar(self, bar: Any) -> None:
        for strategy in self.strategies:
            bar_symbol = getattr(bar, "symbol", None)
            strat_symbol = getattr(strategy, "symbol", None)
            slot_id = f"{strategy.tag}:{bar_symbol or strat_symbol}"
            ctx = KernelContext(slot_id=slot_id, _slots=self.kernel._slots)
            commands = await strategy.on_bar(bar, ctx)
            await self._dispatch(commands, slot_id)

    async def _consume_broker_events(self) -> None:
        try:
            async for event in self.broker.on_event():
                self.kernel.on_broker_event(event)
                if self._shutdown.is_set():
                    break
        except Exception:  # noqa: BLE001
            if not self._shutdown.is_set():
                logger.exception("broker event loop crashed")
                raise

    async def run(self) -> None:
        """Run the live loop. Blocks until stop() is called or bars exhaust."""
        await self.broker.connect()
        event_task = asyncio.create_task(self._consume_broker_events())
        try:
            if isinstance(self.feed, BarFeeder):
                await self._run_bar_feeder()
            else:
                await self._run_live()
        finally:
            self._shutdown.set()
            event_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await event_task

    async def _run_live(self) -> None:
        while not self._shutdown.is_set():
            if self.feed is not None:
                try:
                    async for event in self.feed.on_event():
                        if isinstance(event, BrokerEvent) and hasattr(event, "bar"):
                            await self._on_bar(event.bar)
                        self.kernel.on_broker_event(event)
                        if self._shutdown.is_set():
                            break
                except Exception:  # noqa: BLE001
                    logger.exception("feed event loop error; sleeping")
            await asyncio.sleep(self.poll_interval)

    async def _run_bar_feeder(self) -> None:
        while not self._shutdown.is_set():
            bar = await self.feed.next_bar()
            if bar is None:
                break
            await self._on_bar(bar)
            await asyncio.sleep(0)

    async def step_bars(self, bars: list[Any]) -> None:
        """Synchronously replay a list of bars (used by tests / parity runs)."""
        self.feed = BarFeeder(bars=bars)
        await self.run()

    def stop(self) -> None:
        self._shutdown.set()


__all__ = ["BarFeeder", "KernelRunner"]
