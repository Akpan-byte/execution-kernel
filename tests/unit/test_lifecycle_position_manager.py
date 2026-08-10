"""Tests for PositionManager."""

from datetime import UTC, datetime

from execution_kernel.lifecycle.position_manager import PositionManager
from execution_kernel.types import Direction, FillEvent, OrderSide, PositionSnapshot


def test_position_manager_accumulation():
    """Long accumulation, averaging, and partial scale-out update slot state."""
    pm = PositionManager()

    fill1 = FillEvent(
        fill_id="f1",
        order_id="o1",
        account_id="acc1",
        side=OrderSide.BUY,
        qty=10,
        price=100.0,
        timestamp=datetime.now(UTC),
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
        timestamp=datetime.now(UTC),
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
        timestamp=datetime.now(UTC),
        symbol="AAPL",
        tags={"slot_id": "slot1"}
    )
    pm.on_fill(fill3)
    assert slot.qty == 15
    assert slot.avg_entry == 105.0
    assert slot.realized_pnl == 5 * (115.0 - 105.0)

def test_position_manager_reconciliation():
    """A broker snapshot for a single matching slot overrides internal state."""
    pm = PositionManager()

    fill1 = FillEvent(
        fill_id="f1",
        order_id="o1",
        account_id="acc1",
        side=OrderSide.BUY,
        qty=10,
        price=100.0,
        timestamp=datetime.now(UTC),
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


def test_position_manager_all_slots():
    """all_slots returns every tracked position slot."""
    pm = PositionManager()
    for i, slot in enumerate(("slot1", "slot2")):
        pm.on_fill(FillEvent(
            fill_id=f"f{i}",
            order_id=f"o{i}",
            account_id="acc1",
            side=OrderSide.BUY,
            qty=1,
            price=100.0,
            timestamp=datetime.now(UTC),
            symbol="AAPL",
            tags={"slot_id": slot},
        ))
    assert {s.slot_id for s in pm.all_slots()} == {"slot1", "slot2"}


def test_position_manager_ignores_fill_without_slot_id():
    """Fills missing a slot_id must not create orphan slots."""
    pm = PositionManager()
    pm.on_fill(FillEvent(
        fill_id="f1",
        order_id="o1",
        account_id="acc1",
        side=OrderSide.BUY,
        qty=10,
        price=100.0,
        timestamp=datetime.now(UTC),
        symbol="AAPL",
    ))
    assert pm.all_slots() == []


def test_position_manager_short_accumulation_and_scale_out():
    """Short entry and partial cover compute realized PnL correctly."""
    pm = PositionManager()
    pm.on_fill(FillEvent(
        fill_id="f1",
        order_id="o1",
        account_id="acc1",
        side=OrderSide.SELL,
        qty=10,
        price=100.0,
        timestamp=datetime.now(UTC),
        symbol="AAPL",
        tags={"slot_id": "slot1"},
    ))
    slot = pm.get_slot("slot1")
    assert slot.qty == 10
    assert slot.side == Direction.SHORT

    # Cover half the short at a lower price -> profit.
    pm.on_fill(FillEvent(
        fill_id="f2",
        order_id="o2",
        account_id="acc1",
        side=OrderSide.BUY,
        qty=5,
        price=95.0,
        timestamp=datetime.now(UTC),
        symbol="AAPL",
        tags={"slot_id": "slot1"},
    ))
    assert slot.qty == 5
    assert slot.realized_pnl == 5 * (100.0 - 95.0)


def test_position_manager_reversal():
    """A fill larger than the open position reverses side and books PnL."""
    pm = PositionManager()
    pm.on_fill(FillEvent(
        fill_id="f1",
        order_id="o1",
        account_id="acc1",
        side=OrderSide.BUY,
        qty=5,
        price=100.0,
        timestamp=datetime.now(UTC),
        symbol="AAPL",
        tags={"slot_id": "slot1"},
    ))
    # Sell more than long qty -> flips to short.
    pm.on_fill(FillEvent(
        fill_id="f2",
        order_id="o2",
        account_id="acc1",
        side=OrderSide.SELL,
        qty=8,
        price=105.0,
        timestamp=datetime.now(UTC),
        symbol="AAPL",
        tags={"slot_id": "slot1"},
    ))
    slot = pm.get_slot("slot1")
    assert slot.qty == 3
    assert slot.side == Direction.SHORT
    assert slot.avg_entry == 105.0
    assert slot.realized_pnl == 5 * (105.0 - 100.0)


def test_position_manager_snapshot_no_match_is_no_op():
    """Snapshots for a different symbol must not affect unrelated slots."""
    pm = PositionManager()
    pm.on_fill(FillEvent(
        fill_id="f1",
        order_id="o1",
        account_id="acc1",
        side=OrderSide.BUY,
        qty=5,
        price=100.0,
        timestamp=datetime.now(UTC),
        symbol="AAPL",
        tags={"slot_id": "slot1"},
    ))
    pm.on_position_snapshot(PositionSnapshot(
        account_id="acc1",
        direction=Direction.LONG,
        size=99,
        average_price=50.0,
        symbol="TSLA",
    ))
    slot = pm.get_slot("slot1")
    assert slot.qty == 5
    assert slot.avg_entry == 100.0


def test_position_manager_snapshot_multiple_matches_is_no_op():
    """When a symbol maps to multiple slots, the snapshot must not pick one arbitrarily."""
    pm = PositionManager()
    for slot in ("slot1", "slot2"):
        pm.on_fill(FillEvent(
            fill_id=f"f-{slot}",
            order_id=f"o-{slot}",
            account_id="acc1",
            side=OrderSide.BUY,
            qty=5,
            price=100.0,
            timestamp=datetime.now(UTC),
            symbol="AAPL",
            tags={"slot_id": slot},
        ))
    pm.on_position_snapshot(PositionSnapshot(
        account_id="acc1",
        direction=Direction.LONG,
        size=1,
        average_price=50.0,
        symbol="AAPL",
    ))
    for slot in ("slot1", "slot2"):
        assert pm.get_slot(slot).qty == 5
