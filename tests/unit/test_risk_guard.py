from datetime import datetime

from execution_kernel.risk.guard import RiskGuard
from execution_kernel.types import AccountId, FillEvent, FillId, OrderId, OrderSide

# CHANGE_SUMMARY
# 2026-08-09  agent
#   - Added test_risk_guard.py with tests for RiskGuard

def test_check_pre_order_allows_by_default():
    guard = RiskGuard()
    allow, reason = guard.check_pre_order()
    assert allow is True
    assert reason == ""

def test_manual_kill_switch():
    guard = RiskGuard()
    guard.activate_kill_switch()
    allow, reason = guard.check_pre_order()
    assert allow is False
    assert reason == "Kill switch active"

def test_daily_loss_triggers_kill_switch():
    guard = RiskGuard(max_daily_loss=100)
    fill1 = FillEvent(
        fill_id=FillId("f1"), order_id=OrderId("o1"), account_id=AccountId("acc1"),
        side=OrderSide.BUY, qty=1, price=100.0, timestamp=datetime.now(),
    )
    guard.record_fill(fill1, -50.0)

    fill2 = FillEvent(
        fill_id=FillId("f2"), order_id=OrderId("o2"), account_id=AccountId("acc1"),
        side=OrderSide.BUY, qty=1, price=100.0, timestamp=datetime.now(),
    )
    guard.record_fill(fill2, -60.0)

    allow, reason = guard.check_pre_order()
    assert allow is False

def test_daily_loss_ignores_profits():
    guard = RiskGuard(max_daily_loss=100)
    fill = FillEvent(
        fill_id=FillId("f1"), order_id=OrderId("o1"), account_id=AccountId("acc1"),
        side=OrderSide.BUY, qty=1, price=100.0, timestamp=datetime.now(),
    )
    guard.record_fill(fill, 100.0)
    allow, reason = guard.check_pre_order()
    assert allow is True

def test_reset_daily_clears_counter():
    guard = RiskGuard(max_daily_loss=100)
    fill = FillEvent(
        fill_id=FillId("f1"), order_id=OrderId("o1"), account_id=AccountId("acc1"),
        side=OrderSide.BUY, qty=1, price=100.0, timestamp=datetime.now(),
    )
    guard.record_fill(fill, -150.0)
    guard.reset_daily()
    allow, reason = guard.check_pre_order()
    assert allow is True

def test_drawdown_triggers_kill_switch():
    guard = RiskGuard(max_drawdown_pct=0.10)
    guard.update_equity(100.0)
    guard.update_equity(85.0)
    allow, reason = guard.check_pre_order()
    assert allow is False

def test_drawdown_does_not_trigger_below_limit():
    guard = RiskGuard(max_drawdown_pct=0.10)
    guard.update_equity(100.0)
    guard.update_equity(95.0)
    allow, reason = guard.check_pre_order()
    assert allow is True
