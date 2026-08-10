# CHANGE_SUMMARY
# 2026-08-09  kilo
#   - Implemented RiskGuard logic

"""Risk guard for daily loss, drawdown, and kill switch."""

from __future__ import annotations

from dataclasses import dataclass
from execution_kernel.types import FillEvent

@dataclass(slots=True)
class RiskGuard:
    """Monitors account-level risk and halts trading when limits are hit."""

    kernel_id: str = ""
    max_daily_loss: float = float('inf')
    max_drawdown_pct: float = float('inf')
    kill_switch_active: bool = False
    _daily_realized_loss: float = 0.0
    _peak_equity: float = 0.0
    _current_equity: float = 0.0

    def update_equity(self, equity: float) -> None:
        self._current_equity = equity
        if equity > self._peak_equity:
            self._peak_equity = equity
        
        if self._peak_equity > 0:
            drawdown = (self._peak_equity - equity) / self._peak_equity
            if drawdown > self.max_drawdown_pct:
                self.activate_kill_switch()

    def record_fill(self, fill: FillEvent, pnl: float) -> None:
        if pnl < 0:
            self._daily_realized_loss += abs(pnl)
            if self._daily_realized_loss >= self.max_daily_loss:
                self.activate_kill_switch()

    def check_pre_order(self) -> tuple[bool, str]:
        if self.kill_switch_active:
            return False, "Kill switch active"
        return True, ""

    def reset_daily(self) -> None:
        self._daily_realized_loss = 0.0
        self.kill_switch_active = False

    def activate_kill_switch(self) -> None:
        self.kill_switch_active = True

__all__ = ["RiskGuard"]
