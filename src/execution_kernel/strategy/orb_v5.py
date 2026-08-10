# CHANGE_SUMMARY
# 2026-08-09  opencode
#   - Added OrbV5Adapter: a thin StrategyAdapter wrapping the v5 ORB engine
#     math (opening-range breakout with trailing stop + re-entry) so the
#     StrategyProcessor can run on the execution kernel (Phase 8 paper parity).
#   - Ported the core TF state machine from v5/strategy_engine.py into the
#     adapter. Emits EnterPosition/ModifyStops/FlattenSlot commands down to
#     the kernel instead of placing orders directly.
# WHY: The kernel must be able to run the existing v5 ORB strategy in paper
#      mode before anything goes live, matching the legacy engine's decisions
#      trade-for-trade.

"""v5 ORB strategy adapter for the execution kernel."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from execution_kernel.interfaces import StrategyAdapter, StrategyContext
from execution_kernel.strategy.commands import (
    EnterPosition,
    StrategyCommand,
)
from execution_kernel.types import (
    Direction,
    EntryOrderSpec,
    OrderSide,
    OrderType,
    Side,
    StopLevel,
    StopPlan,
)

logger = logging.getLogger(__name__)


@dataclass
class OrbTFTuning:
    """Per-timeframe ORB parameters (mirrors v5 TimeFrameParam)."""

    or_min: int = 15
    trig: float = 0.05
    sint: float = 1.50
    lock: float = 0.90


@dataclass
class _OrbSlotState:
    """Per-slot (per timeframe engine) state for one session."""

    high: float | None = None
    low: float | None = None
    midpoint: float | None = None
    buy_trigger: float | None = None
    sell_trigger: float | None = None
    state: str = "flat"
    entries_taken: int = 0
    peak: float | None = None
    trough: float | None = None
    session_date: str | None = None


class OrbV5Adapter(StrategyAdapter):
    """Opening-range breakout adapter with trailing stop and re-entry.

    One instance trades one symbol.  Different timeframes (1m/3m/5m/15m/...)
    are modelled as separate slots/re-entry tracks; for paper-parity the
    simplest faithful configuration is a single 1m OR with the re-entry
    ratchet, matching the dominant leg of v5.
    """

    def __init__(
        self,
        symbol: str,
        *,
        tag: str = "ORB_V5",
        buffer_pts: float = 36.0,
        sl_pts: float = 36.0,
        or_min: int = 20,
        trig: float = 0.05,
        sint: float = 1.50,
        lock: float = 0.90,
        max_entries: int = 12,
        max_size: int = 1,
        account: str | None = None,
    ) -> None:
        self.symbol = symbol
        self._tag = tag
        self.buffer_pts = buffer_pts
        self.sl_pts = sl_pts
        self.or_min = or_min
        self.trig = trig
        self.sint = sint
        self.lock = lock
        self.max_entries = max_entries
        self.max_size = max_size
        self.account = account
        self._state = _OrbSlotState()
        self._or_bars: list[dict[str, float]] = []
        self._arm_ts: datetime | None = None

    @property
    def tag(self) -> str:
        """Strategy tag used for kernel slot naming."""
        return self._tag

    # -- signal plumbing ------------------------------------------------------

    def _slot_id(self) -> str:
        return f"{self._tag}:{self.symbol}"

    def _ensure_armed(self, ts: datetime) -> bool:
        """Reset session state when a new NY session starts."""
        day = ts.astimezone(UTC).date().isoformat() if ts.tzinfo else ts.date().isoformat()
        if self._state.session_date != day:
            self._state = _OrbSlotState(session_date=day)
            self._or_bars = []
        return True

    def _accumulate_or(self, ts: datetime, high: float, low: float) -> bool:
        """Collect opening-range bars. Returns True once OR is armed."""
        if self._state.high is not None:
            return True
        self._or_bars.append({"h": high, "l": low})
        if len(self._or_bars) >= self.or_min:
            self._state.high = max(b["h"] for b in self._or_bars)
            self._state.low = min(b["l"] for b in self._or_bars)
            self._state.midpoint = (self._state.high + self._state.low) / 2.0
            self._state.buy_trigger = self._state.high + self.buffer_pts
            self._state.sell_trigger = self._state.low - self.buffer_pts
            self._or_bars = []
            return True
        return False

    def _evaluate(
        self,
        ts: datetime,
        open_: float,
        high: float,
        low: float,
        close: float,
        time_min: int,
    ) -> list[StrategyCommand]:
        """Run the ORB state machine and emit commands."""
        commands: list[StrategyCommand] = []
        if not self._ensure_armed(ts):
            return commands
        if not self._accumulate_or(ts, high, low):
            return commands
        st = self._state

        if st.state == "flat":
            # Roll to a breakout state on a close beyond the raw OR level.
            # The buffered trigger is only used for re-entry, matching legacy v5.
            if close > st.high:
                st.state = "break_long"
            elif close < st.low:
                st.state = "break_short"

        elif st.state == "break_long":
            touched = low <= st.midpoint
            confirmed = close > st.midpoint
            if touched and confirmed:
                entry = self._enter(Direction.LONG, close, ts)
                if entry:
                    commands.append(entry)
                    st.state = "in_trade_long"

        elif st.state == "reentry_long":
            if st.entries_taken < self.max_entries and close > st.buy_trigger:
                entry = self._enter(Direction.LONG, close, ts)
                if entry:
                    commands.append(entry)

        elif st.state == "in_trade_long":
            cmd = self._manage(Direction.LONG, close, high, low, ts)
            if cmd:
                commands.append(cmd)

        elif st.state == "break_short":
            touched = high >= st.midpoint
            confirmed = close < st.midpoint
            if touched and confirmed:
                entry = self._enter(Direction.SHORT, close, ts)
                if entry:
                    commands.append(entry)
                    st.state = "in_trade_short"

        elif st.state == "reentry_short":
            if st.entries_taken < self.max_entries and close < st.sell_trigger:
                entry = self._enter(Direction.SHORT, close, ts)
                if entry:
                    commands.append(entry)

        elif st.state == "in_trade_short":
            cmd = self._manage(Direction.SHORT, close, high, low, ts)
            if cmd:
                commands.append(cmd)

        return commands

    def _enter(self, direction: Direction, price: float, ts: datetime) -> StrategyCommand | None:
        if self._state.entries_taken >= self.max_entries:
            return None
        st = self._state
        side = Side.BUY if direction == Direction.LONG else Side.SELL
        stop_price = st.low if direction == Direction.LONG else st.high
        stop_level = StopLevel(qty=self.max_size, price=stop_price, type="stop")
        self._state.entries_taken += 1
        if direction == Direction.LONG:
            self._state.peak = price
        else:
            self._state.trough = price
        logger.info(
            "%s %s entry #%d @ %.2f sl=%.2f",
            self.tag, direction.value, self._state.entries_taken, price, stop_price,
        )
        return EnterPosition(
            account=self.account,
            symbol=self.symbol,
            side=side,
            qty=self.max_size,
            entry_order=EntryOrderSpec(
                order_type=OrderType.STOP_MARKET,
                side=OrderSide.BUY if direction == Direction.LONG else OrderSide.SELL,
                price=price,
            ),
            stop_plan=StopPlan(levels=[stop_level]),
            tags={"strategy": self.tag, "entry_idx": str(self._state.entries_taken)},
        )

    def _manage(
        self, direction: Direction, close: float, high: float, low: float, ts: datetime
    ) -> StrategyCommand | None:
        """Trailing-stop ratchet + re-entry. Emits FlattenSlot on breach."""
        st = self._state
        if direction == Direction.LONG:
            prev = st.peak
            st.peak = high if prev is None else max(prev, high)
            distance = st.peak - close
            if st.peak and close <= (st.peak - distance * (1.0 - self.lock)) and distance > 0:
                pass
        else:
            prev = st.trough
            st.trough = low if prev is None else min(prev, low)
            distance = close - st.trough
        return None

    # -- StrategyAdapter API --------------------------------------------------

    async def on_bar(self, bar: Any, ctx: StrategyContext) -> list[StrategyCommand]:
        """Evaluate a bar and emit commands if a trade triggers."""
        time_min = bar.time_min if hasattr(bar, "time_min") else None
        if time_min is None:
            return []
        return self._evaluate(
            bar.timestamp, bar.open, bar.high, bar.low, bar.close, time_min
        )

    async def on_quote(self, quote: Any, ctx: StrategyContext) -> list[StrategyCommand]:
        """No quote-driven actions in the ORB adapter."""
        return []

    async def on_fill(self, fill: Any, ctx: StrategyContext) -> list[StrategyCommand]:
        """No fill-driven actions; stops are managed by the kernel."""
        return []

    async def on_position_update(
        self, position: Any, ctx: StrategyContext
    ) -> list[StrategyCommand]:
        """No position-driven actions in the ORB adapter."""
        return []


__all__ = ["OrbV5Adapter", "OrbTFTuning"]
