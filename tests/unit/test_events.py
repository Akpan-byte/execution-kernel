"""Unit tests for the execution kernel event taxonomy."""

from __future__ import annotations

import dataclasses
import json
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from enum import Enum
from typing import Any

import pytest

from execution_kernel.events import (
    AccountSnapshotReceived,
    BrokerEvent,
    ConnectionLost,
    Event,
    KernelEvent,
    OrderAcked,
    OrderCancelled,
    OrderFilled,
    OrderRejected,
    OrderStatusUpdated,
    OrderSubmitted,
    PositionSnapshotReceived,
    StrategyEvent,
)


class _Color(Enum):
    RED = 1
    GREEN = 2


@dataclasses.dataclass(frozen=True, slots=True)
class _NestedPosition:
    account_id: int
    symbol: str
    size: int
    average_price: Decimal
    direction: str


@pytest.mark.parametrize("cls", [Event, BrokerEvent, KernelEvent, StrategyEvent])
def test_base_events_are_frozen(cls: type[Event]) -> None:
    obj = cls()
    with pytest.raises(dataclasses.FrozenInstanceError):
        obj.event_id = "mutated"


def test_broker_event_base_fields() -> None:
    evt = BrokerEvent(broker="projectx", account_id=12345)
    assert evt.event_type == "BrokerEvent"
    assert evt.broker == "projectx"
    assert evt.account_id == 12345
    assert isinstance(uuid.UUID(evt.event_id), uuid.UUID)
    assert evt.occurred_at.tzinfo is not None


def test_event_id_is_unique_per_instance() -> None:
    a = Event()
    b = Event()
    assert a.event_id != b.event_id


def test_order_submitted_serialization() -> None:
    evt = OrderSubmitted(
        broker="projectx",
        account_id=12345,
        client_order_id="cli-1",
        intent_id="intent-1",
        symbol="YM",
        side="buy",
        order_type="limit",
        qty=2,
        limit_price=45000.0,
        time_in_force="GTC",
        tags={"strategy": "orb_v5", "tf": "m5"},
    )
    data = evt.to_dict()
    assert data["event_type"] == "OrderSubmitted"
    assert data["symbol"] == "YM"
    assert data["side"] == "buy"
    assert data["limit_price"] == 45000.0
    assert data["tags"] == {"strategy": "orb_v5", "tf": "m5"}
    # Should serialize cleanly to JSON.
    json.loads(evt.to_json())


def test_order_acked_serialization() -> None:
    evt = OrderAcked(
        broker="projectx",
        account_id=12345,
        broker_order_id="bo-123",
        client_order_id="cli-1",
        symbol="YM",
        side="buy",
        order_type="limit",
        qty=2,
    )
    data = evt.to_dict()
    assert data["broker_order_id"] == "bo-123"
    assert data["client_order_id"] == "cli-1"
    json.loads(evt.to_json())


def test_order_rejected_serialization() -> None:
    evt = OrderRejected(
        broker="projectx",
        account_id=12345,
        client_order_id="cli-1",
        reason="Not enough margin",
        reject_code="MARGIN",
        symbol="YM",
        side="buy",
        order_type="market",
        qty=10,
    )
    data = evt.to_dict()
    assert data["reason"] == "Not enough margin"
    assert data["reject_code"] == "MARGIN"
    json.loads(evt.to_json())


def test_order_filled_serialization() -> None:
    evt = OrderFilled(
        broker="projectx",
        account_id=12345,
        broker_order_id="bo-123",
        fill_id="fill-1",
        symbol="YM",
        side="buy",
        fill_qty=1,
        fill_price=45010.25,
        remaining_qty=1,
        commission=2.5,
        liquidity="taker",
    )
    data = evt.to_dict()
    assert data["fill_qty"] == 1
    assert data["fill_price"] == 45010.25
    assert data["remaining_qty"] == 1
    assert data["commission"] == 2.5
    assert data["liquidity"] == "taker"
    json.loads(evt.to_json())


def test_order_cancelled_serialization() -> None:
    evt = OrderCancelled(
        broker="projectx",
        account_id=12345,
        broker_order_id="bo-123",
        client_order_id="cli-1",
        reason="OCO survivor",
        cancelled_by="kernel",
    )
    data = evt.to_dict()
    assert data["cancelled_by"] == "kernel"
    assert data["reason"] == "OCO survivor"
    json.loads(evt.to_json())


def test_order_status_updated_serialization() -> None:
    evt = OrderStatusUpdated(
        broker="projectx",
        account_id=12345,
        broker_order_id="bo-123",
        client_order_id="cli-1",
        status="partial",
        filled_qty=1,
        remaining_qty=1,
        limit_price=45000.0,
    )
    data = evt.to_dict()
    assert data["status"] == "partial"
    assert data["filled_qty"] == 1
    json.loads(evt.to_json())


def test_position_snapshot_received_with_nested_dataclass() -> None:
    snapshot = _NestedPosition(
        account_id=12345,
        symbol="YM",
        size=2,
        average_price=Decimal("45000.50"),
        direction="Long",
    )
    evt = PositionSnapshotReceived(
        broker="projectx",
        account_id=12345,
        snapshot=snapshot,  # type: ignore[arg-type]
        snapshot_type="full",
    )
    data = evt.to_dict()
    assert data["event_type"] == "PositionSnapshotReceived"
    assert data["snapshot"]["symbol"] == "YM"
    assert data["snapshot"]["average_price"] == 45000.5
    assert data["snapshot_type"] == "full"
    json.loads(evt.to_json())


def test_account_snapshot_received_serializes_none_snapshot() -> None:
    evt = AccountSnapshotReceived(
        broker="projectx",
        account_id=12345,
        snapshot=None,
    )
    data = evt.to_dict()
    assert data["snapshot"] is None
    json.loads(evt.to_json())


def test_connection_lost_serialization() -> None:
    evt = ConnectionLost(
        broker="projectx",
        account_id=12345,
        reason="WebSocket reset",
        recoverable=True,
        will_reconnect=True,
    )
    data = evt.to_dict()
    assert data["reason"] == "WebSocket reset"
    assert data["recoverable"] is True
    json.loads(evt.to_json())


def test_kernel_event_serialization() -> None:
    evt = KernelEvent(
        severity="error",
        message="Risk guard triggered",
        details={"limit": "daily_loss", "threshold": -500.0},
    )
    data = evt.to_dict()
    assert data["event_type"] == "KernelEvent"
    assert data["severity"] == "error"
    assert data["details"] == {"limit": "daily_loss", "threshold": -500.0}
    json.loads(evt.to_json())


def test_strategy_event_serialization() -> None:
    evt = StrategyEvent(
        strategy_tag="orb_v5",
        account_id=12345,
    )
    data = evt.to_dict()
    assert data["event_type"] == "StrategyEvent"
    assert data["strategy_tag"] == "orb_v5"
    json.loads(evt.to_json())


def test_event_datetime_and_uuid_serialization() -> None:
    fixed_id = str(uuid.uuid4())
    fixed_ts = datetime(2026, 8, 9, 17, 42, 33, tzinfo=timezone.utc)
    evt = Event(event_id=fixed_id, occurred_at=fixed_ts)
    data = evt.to_dict()
    assert data["event_id"] == fixed_id
    assert data["occurred_at"] == "2026-08-09T17:42:33+00:00"


def test_event_round_trip_via_json() -> None:
    evt = OrderFilled(
        broker="projectx",
        account_id=12345,
        broker_order_id="bo-999",
        fill_id="fill-42",
        symbol="YM",
        side="sell",
        fill_qty=1,
        fill_price=44950.0,
    )
    payload = json.loads(evt.to_json())
    assert payload["event_type"] == "OrderFilled"
    assert payload["fill_price"] == 44950.0


def test_unknown_value_passes_through_json_default() -> None:
    class _NotSerializable:
        pass

    evt = KernelEvent(details={"obj": _NotSerializable()})
    with pytest.raises(TypeError):
        evt.to_json()
