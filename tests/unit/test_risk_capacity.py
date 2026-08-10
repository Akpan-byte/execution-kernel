import pytest
from execution_kernel.risk.capacity import RiskCapacity

# CHANGE_SUMMARY
# 2026-08-09  agent
#   - Added test_risk_capacity.py with tests for RiskCapacity

def test_check_capacity_allows_under_limit():
    capacity = RiskCapacity(max_contracts_global=10)
    allow, reason = capacity.check_capacity('YM', 3)
    assert allow is True

def test_check_capacity_blocks_over_global():
    capacity = RiskCapacity(max_contracts_global=5)
    capacity.record_fill('YM', 4, is_closing=False)
    allow, reason = capacity.check_capacity('YM', 2)
    assert allow is False

def test_check_capacity_blocks_over_per_symbol():
    capacity = RiskCapacity(max_contracts_per_symbol={'YM': 3}, max_contracts_global=10)
    capacity.record_fill('YM', 2, is_closing=False)
    allow, reason = capacity.check_capacity('YM', 2)
    assert allow is False

def test_check_capacity_different_symbol_ok():
    capacity = RiskCapacity(max_contracts_global=10)
    capacity.record_fill('YM', 5, is_closing=False)
    allow, reason = capacity.check_capacity('ES', 1)
    assert allow is True

def test_record_fill_open_increases_exposure():
    capacity = RiskCapacity()
    capacity.record_fill('YM', 2, is_closing=False)
    assert capacity.current_exposure('YM') == 2

def test_record_fill_close_decreases_exposure():
    capacity = RiskCapacity()
    capacity.record_fill('YM', 3, is_closing=False)
    capacity.record_fill('YM', 1, is_closing=True)
    assert capacity.current_exposure('YM') == 2

def test_record_fill_close_cannot_go_negative():
    capacity = RiskCapacity()
    capacity.record_fill('YM', 2, is_closing=False)
    capacity.record_fill('YM', 5, is_closing=True)
    assert capacity.current_exposure('YM') == 0
