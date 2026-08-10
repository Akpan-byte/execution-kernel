# CHANGE_SUMMARY
# 2026-08-09  opencode
#   - Added OrbV5Adapter: a thin StrategyAdapter wrapping the v5 ORB engine
#     math (opening-range breakout with trailing stop + re-entry) so the
#     StrategyProcessor can run on the execution kernel (Phase 8 paper parity).
#   - Ported the core TF state machine from v5/strategy_engine.py into the
#     adapter. Emits EnterPosition/ModifyStops/FlattenSlot commands down to
#     the kernel instead of placing orders directly.
# 2026-08-10  qa-agent
#   - Completed the trailing-stop and re-entry math to match legacy v5:
#     R-multiple step trail (trig/sint/lock), flatten on virtual-SL breach,
#     re-entry transitions, and session-end flatten.
#   - Added entry_price/virtual_sl/direction to per-slot state so the adapter
#     can ratchet stops and emit ModifyStops updates to the kernel.
#   - Added session_end_min guard (default 16:00) to mirror legacy session
#     close behaviour.
#   - Fixed mypy warnings around None comparisons and widened command types.
# WHY: The previous implementation only wired the initial entry; the trailing
#      stop branch was a no-op stub and re-entry was unreachable. Paper parity
#      requires the full lifecycle.

"""v5 ORB strategy adapter for the execution kernel."""

from __future__ import annotations

import logging
import math
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from execution_kernel.interfaces import StrategyAdapter, StrategyContext
from execution_kernel.strategy.commands import (
    EnterPosition,
    FlattenSlot,
    ModifyStops,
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
    entry_price: float | None = None
    virtual_sl: float | None = None
    direction: Direction | None = None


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
        session_end_min: int = 960,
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
        self.session_end_min = session_end_min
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

        # Guard: OR must be set before any state-machine comparisons.
        if st.high is None or st.low is None or st.midpoint is None:
            return commands
        if st.buy_trigger is None or st.sell_trigger is None:
            return commands
        buy_trigger = st.buy_trigger
        sell_trigger = st.sell_trigger

        # Session-end hard flatten (mirror legacy 16:00 close).
        if time_min >= self.session_end_min:
            if st.state == "in_trade":
                flatten = self._flatten("session_end", ts)
                if flatten is not None:
                    commands.append(flatten)
            return commands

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
                if entry is not None:
                    commands.append(entry)
                    st.state = "in_trade"

        elif st.state == "reentry_long":
            if st.entries_taken < self.max_entries and close > buy_trigger:
                entry = self._enter(Direction.LONG, close, ts)
                if entry is not None:
                    commands.append(entry)
                    st.state = "in_trade"

        elif st.state == "break_short":
            touched = high >= st.midpoint
            confirmed = close < st.midpoint
            if touched and confirmed:
                entry = self._enter(Direction.SHORT, close, ts)
                if entry is not None:
                    commands.append(entry)
                    st.state = "in_trade"

        elif st.state == "reentry_short":
            if st.entries_taken < self.max_entries and close < sell_trigger:
                entry = self._enter(Direction.SHORT, close, ts)
                if entry is not None:
                    commands.append(entry)
                    st.state = "in_trade"

        elif st.state == "in_trade":
            commands.extend(self._manage(close, high, low, ts, buy_trigger, sell_trigger))

        return commands

    def _enter(self, direction: Direction, price: float, ts: datetime) -> StrategyCommand | None:
        if self._state.entries_taken >= self.max_entries:
            return None
        st = self._state
        side = Side.BUY if direction == Direction.LONG else Side.SELL
        if direction == Direction.LONG:
            stop_price = st.low if st.low is not None else (price - self.sl_pts)
            st.peak = price
            st.trough = None
        else:
            stop_price = st.high if st.high is not None else (price + self.sl_pts)
            st.peak = None
            st.trough = price
        st.entry_price = price
        st.virtual_sl = stop_price
        st.direction = direction
        st.entries_taken += 1
        logger.info(
            "%s %s entry #%d @ %.2f sl=%.2f",
            self.tag,
            direction.value,
            self._state.entries_taken,
            price,
            stop_price,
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
            stop_plan=StopPlan(
                levels=[StopLevel(qty=self.max_size, price=stop_price, type="fixed")]
            ),
            tags={"strategy": self.tag, "entry_idx": str(self._state.entries_taken)},
        )

    def _manage(
        self,
        close: float,
        high: float,
        low: float,
        ts: datetime,
        buy_trigger: float,
        sell_trigger: float,
    ) -> list[StrategyCommand]:
        """Trailing-stop ratchet + re-entry. Emits FlattenSlot on breach."""
        commands: list[StrategyCommand] = []
        st = self._state
        if st.direction is None or st.entry_price is None or st.virtual_sl is None:
            return commands

        sl_dist = abs(st.entry_price - st.virtual_sl)
        old_sl = st.virtual_sl

        if st.direction == Direction.LONG:
            if st.peak is None or high > st.peak:
                st.peak = high
            if sl_dist > 0:
                peak_r = (st.peak - st.entry_price) / sl_dist
                if peak_r >= self.trig:
                    steps = max(0, math.floor((peak_r - self.trig) / self.sint))
                    locked_r = self.trig + steps * self.sint * self.lock
                    new_sl = st.entry_price + locked_r * sl_dist
                    if new_sl > st.virtual_sl:
                        st.virtual_sl = new_sl
        else:
            if st.trough is None or low < st.trough:
                st.trough = low
            if sl_dist > 0:
                trough_r = (st.entry_price - st.trough) / sl_dist
                if trough_r >= self.trig:
                    steps = max(0, math.floor((trough_r - self.trig) / self.sint))
                    locked_r = self.trig + steps * self.sint * self.lock
                    new_sl = st.entry_price - locked_r * sl_dist
                    if new_sl < st.virtual_sl:
                        st.virtual_sl = new_sl

        # Check stop breach using the bar's full range.
        stop_hit = (
            (st.direction == Direction.LONG and low <= st.virtual_sl)
            or (st.direction == Direction.SHORT and high >= st.virtual_sl)
        )
        if stop_hit:
            flatten = self._flatten("trailing_stop", ts)
            if flatten is not None:
                commands.append(flatten)
            # Re-entry transition if price is still beyond the trigger zone.
            if st.entries_taken < self.max_entries:
                if st.direction == Direction.LONG and close > buy_trigger:
                    st.state = "reentry_long"
                elif st.direction == Direction.SHORT and close < sell_trigger:
                    st.state = "reentry_short"
                else:
                    st.state = "done"
            else:
                st.state = "done"
            return commands

        # Ratchet kernel stop plan when the virtual stop moved.
        if st.virtual_sl != old_sl:
            commands.append(
                ModifyStops(
                    slot_id=self._slot_id(),
                    stop_plan=StopPlan(
                        levels=[
                            StopLevel(
                                qty=self.max_size, price=st.virtual_sl, type="fixed"
                            )
                        ]
                    ),
                )
            )

        return commands

    def _flatten(self, reason: str, ts: datetime) -> StrategyCommand | None:
        """Emit a FlattenSlot command for the current position."""
        logger.info("%s flatten reason=%s at %s", self.tag, reason, ts.isoformat())
        return FlattenSlot(slot_id=self._slot_id(), reason=reason)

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
