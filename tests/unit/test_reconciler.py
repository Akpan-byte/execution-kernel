import pytest
from execution_kernel.lifecycle.reconciler import Reconciler, ReconcileDiscrepancy
from execution_kernel.lifecycle.position_manager import PositionSlot
from execution_kernel.types import PositionSnapshot, WorkingOrder, OrderStatus, OrderType, OrderSide, Direction, AccountId, ContractId, OrderId, TimeInForce

# CHANGE_SUMMARY
# 2026-08-09  agent
#   - Added test_reconciler.py with tests for Reconciler

def test_reconcile_positions_empty():
    reconciler = Reconciler()
    discrepancies = reconciler.reconcile_positions([], [])
    assert not discrepancies

def test_reconcile_ghost_position():
    reconciler = Reconciler()
    broker_snap = PositionSnapshot(
        account_id=AccountId("acc1"),
        direction=Direction.LONG,
        size=10,
        average_price=100.0,
        symbol="AAPL"
    )
    discrepancies = reconciler.reconcile_positions([], [broker_snap])
    assert len(discrepancies) == 1
    assert discrepancies[0].discrepancy_type == "GHOST_POSITION"

def test_reconcile_qty_mismatch():
    reconciler = Reconciler()
    slot = PositionSlot(slot_id="s1", symbol="AAPL", side=Direction.LONG, qty=5, avg_entry=100.0)
    broker_snap = PositionSnapshot(
        account_id=AccountId("acc1"),
        direction=Direction.LONG,
        size=3,
        average_price=100.0,
        symbol="AAPL"
    )
    discrepancies = reconciler.reconcile_positions([slot], [broker_snap])
    assert len(discrepancies) == 1
    assert discrepancies[0].discrepancy_type == "POSITION_QTY"

def test_reconcile_direction_mismatch():
    reconciler = Reconciler()
    slot = PositionSlot(slot_id="s1", symbol="AAPL", side=Direction.LONG, qty=5, avg_entry=100.0)
    broker_snap = PositionSnapshot(
        account_id=AccountId("acc1"),
        direction=Direction.SHORT,
        size=5,
        average_price=100.0,
        symbol="AAPL"
    )
    discrepancies = reconciler.reconcile_positions([slot], [broker_snap])
    assert len(discrepancies) == 1
    assert discrepancies[0].discrepancy_type == "POSITION_DIRECTION"

def test_reconcile_in_sync():
    reconciler = Reconciler()
    slot = PositionSlot(slot_id="s1", symbol="AAPL", side=Direction.LONG, qty=5, avg_entry=100.0)
    broker_snap = PositionSnapshot(
        account_id=AccountId("acc1"),
        direction=Direction.LONG,
        size=5,
        average_price=100.0,
        symbol="AAPL"
    )
    discrepancies = reconciler.reconcile_positions([slot], [broker_snap])
    assert not discrepancies

def test_reconcile_orders_missing():
    reconciler = Reconciler()
    broker_order = WorkingOrder(
        order_id=OrderId("o1"),
        account_id=AccountId("acc1"),
        status=OrderStatus.OPEN,
        order_type=OrderType.LIMIT,
        side=OrderSide.BUY,
        symbol="AAPL",
        qty=10
    )
    discrepancies = reconciler.reconcile_orders([], [broker_order])
    assert len(discrepancies) == 1
    assert discrepancies[0].discrepancy_type == "MISSING_ORDER"

def test_reconcile_orders_match():
    reconciler = Reconciler()
    internal_order = WorkingOrder(
        order_id=OrderId("o1"),
        account_id=AccountId("acc1"),
        status=OrderStatus.OPEN,
        order_type=OrderType.LIMIT,
        side=OrderSide.BUY,
        symbol="AAPL",
        qty=10
    )
    broker_order = WorkingOrder(
        order_id=OrderId("o1"),
        account_id=AccountId("acc1"),
        status=OrderStatus.OPEN,
        order_type=OrderType.LIMIT,
        side=OrderSide.BUY,
        symbol="AAPL",
        qty=10
    )
    discrepancies = reconciler.reconcile_orders([internal_order], [broker_order])
    assert not discrepancies
