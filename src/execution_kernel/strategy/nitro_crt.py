# CHANGE_SUMMARY
# 2026-08-09  opencode
#   - Added NitroCrtAdapter: a thin StrategyAdapter modelling the Nitro CRT
#     bot (one setup per symbol per RTH session, market bracket entry +
#     stop + target). Phase 9 paper mode.
#   - Emits EnterPosition/FlattenSlot commands down to the kernel.
#   - The default signal backend is a lightweight CRT recogniser so the
#     adapter runs standalone in paper mode; set `signal_backend` to a callable
#     returning (direction, entry, stop, target) to plug the real backtested
#     signal library.
# 2026-08-10  qa-agent
#   - Removed unused datetime field from internal OHLC buffer and narrowed its
#     type to dict[str, float]; this fixes mypy errors in the default CRT
#     recogniser.
# 2026-08-10  swarm_impl
#   - Hard-disabled NitroCrtAdapter from trading. All public callback methods
#     now return empty command lists, preventing any EnterPosition emission.
#   - Added class-level ENABLED flag for a single, explicit toggle point.
# WHY: Nitro CRT is being retired from the kernel; the adapter must remain
#      importable for compatibility but must not place orders.

"""Nitro CRT strategy adapter for the execution kernel."""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from execution_kernel.interfaces import StrategyAdapter, StrategyContext
from execution_kernel.strategy.commands import (
    EnterPosition,
    StrategyCommand,
)
from execution_kernel.types import (
    EntryOrderSpec,
    OrderSide,
    OrderType,
    Side,
    StopLevel,
    StopPlan,
    TargetLevel,
    TargetPlan,
)

logger = logging.getLogger(__name__)

SignalCallback = Callable[..., tuple[int, float, float, float] | None]


@dataclass
class _CrtSlot:
    symbol: str
    session_date: str | None = None
    state: str = "flat"
    entry_price: float | None = None
    stop_loss: float | None = None
    take_profit: float | None = None


class NitroCrtAdapter(StrategyAdapter):
    """One-setup-per-session CRT adapter with fixed-RR bracket.

    NOTE: This adapter is currently hard-disabled from trading. It remains
    importable for backward compatibility, but all market-data and lifecycle
    callbacks return empty command lists so no orders are generated.
    """

    STRATEGY_TAG = "NITRO_CRT"
    ENABLED = False

    def __init__(
        self,
        symbol: str,
        *,
        tick_size: float = 0.25,
        buffer_ticks: int = 4,
        risk_reward: float = 2.0,
        max_size: int = 1,
        account: str | None = None,
        signal_backend: SignalCallback | None = None,
    ) -> None:
        self.symbol = symbol
        self.tick_size = tick_size
        self.buffer_ticks = buffer_ticks
        self.risk_reward = risk_reward
        self.max_size = max_size
        self.account = account
        self._backend = signal_backend
        self._slot = _CrtSlot(symbol=symbol)
        self._bars: list[dict[str, float]] = []

    @property
    def tag(self) -> str:
        """Strategy tag used for kernel slot naming."""
        return self.STRATEGY_TAG

    def _slot_id(self) -> str:
        return f"{self.STRATEGY_TAG}:{self.symbol}"

    def _day(self, ts: datetime) -> str:
        return ts.date().isoformat()

    def _reset_if_new_session(self, ts: datetime) -> None:
        day = self._day(ts)
        if self._slot.session_date != day:
            self._slot = _CrtSlot(symbol=self.symbol, session_date=day)
            self._bars = []

    def _default_crt_signal(self) -> tuple[int, float, float, float] | None:
        """Fallback CRT: break of min(high) / max(low) of lookback with buffer.

        Returns (direction, entry, stop, target) or None.
        """
        if len(self._bars) < 5:
            return None
        look = self._bars[-5:]
        range_hi = max(b["h"] for b in look[:-1])
        range_lo = min(b["l"] for b in look[:-1])
        last = self._bars[-1]
        buf = self.buffer_ticks * self.tick_size
        if last["c"] > range_hi + buf:
            entry = last["c"]
            stop = range_lo - buf
            target = entry + (entry - stop) * self.risk_reward
            return (1, entry, stop, target)
        if last["c"] < range_lo - buf:
            entry = last["c"]
            stop = range_hi + buf
            target = entry - (stop - entry) * self.risk_reward
            return (-1, entry, stop, target)
        return None

    def _evaluate(
        self, ts: datetime, open_: float, high: float, low: float, close: float
    ) -> list[StrategyCommand]:
        """Evaluate one bar and emit a bracket setup if the backend fires."""
        commands: list[StrategyCommand] = []
        self._reset_if_new_session(ts)
        self._bars.append({"h": high, "l": low, "c": close})

        if self._slot.state != "flat":
            return commands  # one setup per session

        if self._backend is not None:
            result = self._backend(open_, high, low, close)
        else:
            result = self._default_crt_signal()
        if result is None:
            return commands

        direction, entry, stop, target = result
        side = Side.BUY if direction == 1 else Side.SELL
        stop_level = StopLevel(qty=self.max_size, price=stop, type="stop")
        target_level = TargetLevel(qty=self.max_size, price=target, type="target")
        self._slot.state = "in_bracket"
        self._slot.entry_price = entry
        self._slot.stop_loss = stop
        self._slot.take_profit = target
        logger.info(
            "%s SIGNAL %s entry=%.2f stop=%.2f target=%.2f",
            self.tag, "LONG" if direction == 1 else "SHORT", entry, stop, target,
        )
        commands.append(
            EnterPosition(
                account=self.account,
                symbol=self.symbol,
                side=side,
                qty=self.max_size,
                entry_order=EntryOrderSpec(
                    order_type=OrderType.STOP_MARKET,
                    side=OrderSide.BUY if direction == 1 else OrderSide.SELL,
                    price=entry,
                ),
                stop_plan=StopPlan(levels=[stop_level]),
                target_plan=TargetPlan(levels=[target_level]),
                tags={"strategy": self.tag},
            )
        )
        return commands

    # -- StrategyAdapter API --------------------------------------------------

    async def on_bar(self, bar: Any, ctx: StrategyContext) -> list[StrategyCommand]:
        """Disabled: Nitro CRT must not emit any orders."""
        if self.ENABLED:
            return self._evaluate(bar.timestamp, bar.open, bar.high, bar.low, bar.close)
        return []

    async def on_quote(self, quote: Any, ctx: StrategyContext) -> list[StrategyCommand]:
        """Disabled: Nitro CRT must not emit any orders."""
        return []

    async def on_fill(self, fill: Any, ctx: StrategyContext) -> list[StrategyCommand]:
        """Disabled: Nitro CRT must not emit any orders."""
        return []

    async def on_position_update(
        self, position: Any, ctx: StrategyContext
    ) -> list[StrategyCommand]:
        """Disabled: Nitro CRT must not emit any orders."""
        return []


__all__ = ["NitroCrtAdapter", "SignalCallback"]
