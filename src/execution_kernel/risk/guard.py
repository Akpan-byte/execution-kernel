# CHANGE_SUMMARY
# 2026-08-09  kilo
#   - Implemented RiskGuard logic
# 2026-08-10  qa-agent
#   - Made drawdown trigger consistent with daily-loss trigger (>= limit).
#   - Added optional session_start / session_end times so the guard can block
#     orders placed outside the configured trading session.
#   - Exported reset reason from check_pre_order for clearer dashboard output.
# WHY: A 10 % max drawdown must trip exactly at 10 %, not one basis point
#      beyond it. Session-time enforcement is required by the user spec and
#      prevents orders outside RTH/equity-session windows.

"""Risk guard for daily loss, drawdown, and kill switch."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, time

from execution_kernel.types import FillEvent


@dataclass(slots=True)
class RiskGuard:
    """Monitors account-level risk and halts trading when limits are hit."""

    kernel_id: str = ""
    max_daily_loss: float = float('inf')
    max_drawdown_pct: float = float('inf')
    kill_switch_active: bool = False
    session_start: time | None = None
    session_end: time | None = None
    _daily_realized_loss: float = 0.0
    _peak_equity: float = 0.0
    _current_equity: float = 0.0

    def update_equity(self, equity: float) -> None:
        """Update peak equity and trip the kill switch if drawdown limit is hit."""
        self._current_equity = equity
        if equity > self._peak_equity:
            self._peak_equity = equity

        if self._peak_equity > 0:
            drawdown = (self._peak_equity - equity) / self._peak_equity
            if drawdown >= self.max_drawdown_pct:
                self.activate_kill_switch()

    def record_fill(self, fill: FillEvent, pnl: float) -> None:
        """Record realized loss from a fill and trip kill switch if daily limit hit."""
        if pnl < 0:
            self._daily_realized_loss += abs(pnl)
            if self._daily_realized_loss >= self.max_daily_loss:
                self.activate_kill_switch()

    def check_pre_order(self) -> tuple[bool, str]:
        """Return (allowed, reason) before placing a new order."""
        if self.kill_switch_active:
            return False, "Kill switch active"
        if not self._in_session():
            return False, "Outside trading session"
        return True, ""

    def _in_session(self) -> bool:
        """Return True when no session is configured or current UTC time is inside it."""
        if self.session_start is None or self.session_end is None:
            return True
        now = datetime.now(UTC).time()
        if self.session_start <= self.session_end:
            return self.session_start <= now <= self.session_end
        # Wrap-around session (e.g. 18:00 -> 04:00).
        return now >= self.session_start or now <= self.session_end

    def reset_daily(self) -> None:
        """Reset the daily loss accumulator and re-arm trading."""
        self._daily_realized_loss = 0.0
        self.kill_switch_active = False

    def activate_kill_switch(self) -> None:
        """Manually halt all new order placement."""
        self.kill_switch_active = True


__all__ = ["RiskGuard"]
