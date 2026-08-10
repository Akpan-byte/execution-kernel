"""Tests for FillDetector."""

from datetime import UTC, datetime

from execution_kernel.lifecycle.fill_detector import FillDetector
from execution_kernel.types import FillEvent, OrderSide


def test_fill_detector_duplicate_detection():
    """A fill_id is recorded once and subsequent records are ignored."""
    detector = FillDetector()
    fill = FillEvent(
        fill_id="f1",
        order_id="o1",
        account_id="acc1",
        side=OrderSide.BUY,
        qty=1,
        price=10.0,
        timestamp=datetime.now(UTC)
    )

    assert not detector.is_duplicate("f1")
    detector.record_fill("f1", fill)
    assert detector.is_duplicate("f1")

    # Recording again is a no-op
    detector.record_fill("f1", fill)

def test_fill_detector_fills_by_slot():
    """Fills tagged with a slot_id are grouped and retrievable by slot."""
    detector = FillDetector()
    fill1 = FillEvent(
        fill_id="f1",
        order_id="o1",
        account_id="acc1",
        side=OrderSide.BUY,
        qty=1,
        price=10.0,
        timestamp=datetime.now(UTC),
        tags={"slot_id": "slot1"}
    )
    fill2 = FillEvent(
        fill_id="f2",
        order_id="o2",
        account_id="acc1",
        side=OrderSide.SELL,
        qty=1,
        price=11.0,
        timestamp=datetime.now(UTC),
        tags={"slot_id": "slot1"}
    )

    detector.record_fill("f1", fill1)
    detector.record_fill("f2", fill2)

    fills = detector.get_fills_for_slot("slot1")
    assert len(fills) == 2
    assert fills[0].fill_id == "f1"
    assert fills[1].fill_id == "f2"

    assert len(detector.get_fills_for_slot("unknown")) == 0
