"""Tests for PositionManager."""

from datetime import datetime, timezone
import pytest
from execution_kernel.lifecycle.position_manager import PositionManager
from execution_kernel.types import FillEvent, OrderSide, PositionSnapshot, Direction


def test_position_manager_accumulation():
    pm = PositionManager()
    
    fill1 = FillEvent(
        fill_id="f1",
        order_id="o1",
        account_id="acc1",
        side=OrderSide.BUY,
        qty=10,
        price=100.0,
        timestamp=datetime.now(timezone.utc),
        symbol="AAPL",
        tags={"slot_id": "slot1"}
    )
    
    pm.on_fill(fill1)
    slot = pm.get_slot("slot1")
    assert slot is not None
    assert slot.qty == 10
    assert slot.side == Direction.LONG
    assert slot.avg_entry == 100.0
    
    fill2 = FillEvent(
        fill_id="f2",
        order_id="o2",
        account_id="acc1",
        side=OrderSide.BUY,
        qty=10,
        price=110.0,
        timestamp=datetime.now(timezone.utc),
        symbol="AAPL",
        tags={"slot_id": "slot1"}
    )
    
    pm.on_fill(fill2)
    assert slot.qty == 20
    assert slot.avg_entry == 105.0
    
    fill3 = FillEvent(
        fill_id="f3",
        order_id="o3",
        account_id="acc1",
        side=OrderSide.SELL,
        qty=5,
        price=115.0,
        timestamp=datetime.now(timezone.utc),
        symbol="AAPL",
        tags={"slot_id": "slot1"}
    )
    pm.on_fill(fill3)
    assert slot.qty == 15
    assert slot.avg_entry == 105.0
    assert slot.realized_pnl == 5 * (115.0 - 105.0)

def test_position_manager_reconciliation():
    pm = PositionManager()
    
    fill1 = FillEvent(
        fill_id="f1",
        order_id="o1",
        account_id="acc1",
        side=OrderSide.BUY,
        qty=10,
        price=100.0,
        timestamp=datetime.now(timezone.utc),
        symbol="AAPL",
        tags={"slot_id": "slot1"}
    )
    pm.on_fill(fill1)
    
    snap = PositionSnapshot(
        account_id="acc1",
        direction=Direction.LONG,
        size=8,  # drifted!
        average_price=101.0,
        symbol="AAPL"
    )
    
    pm.on_position_snapshot(snap)
    
    slot = pm.get_slot("slot1")
    assert slot.qty == 8
    assert slot.avg_entry == 101.0
