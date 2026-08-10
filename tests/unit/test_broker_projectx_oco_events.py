# CHANGE_SUMMARY
# 2026-08-09  subagent
#   - Created unit tests for execution_kernel.broker.projectx OCO handling and
#     broker-event emission.
#   - Mocks project_x_py event bus and OrderManager; exercises OCO pair
#     tracking, survivor cancel on fill, double-fill flatten fallback, and
#     on_event translation for OrderFilled, OrderCancelled, OrderRejected,
#     OrderStatusUpdated and PositionSnapshotReceived.
# WHY: Phase 1 adapter must safely manage synthetic OCO pairs and translate SDK
#      events into kernel BrokerEvents without requiring the proprietary SDK.

"""Unit tests for ProjectXAdapter OCO handling and broker-event emission."""

from __future__ import annotations

import asyncio
from enum import Enum
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from execution_kernel.broker.projectx import EventType, ProjectXAdapter
from execution_kernel.events import (
    OrderCancelled,
    OrderFilled,
    OrderRejected,
    OrderStatusUpdated,
    PositionSnapshotReceived,
)


def _make_place_response(order_id: int) -> MagicMock:
    """Build a mock ProjectX OrderPlaceResponse."""
    response = MagicMock()
    response.success = True
    response.orderId = order_id
    response.errorMessage = None
    response.errorCode = 0
    return response


def _make_working_order(
    order_id: int, status: int = 1, contract_id: str = "YM"
) -> dict[str, object]:
    """Build a dict that `_working_order_from_sdk` can parse."""
    return {
        "id": str(order_id),
        "status": status,
        "type": 4,
        "side": 0,
        "size": 1,
        "fillVolume": 0,
        "contractId": contract_id,
    }


class _MockEvent:
    """Minimal stand-in for a project_x_py EventBus event."""

    def __init__(self, event_type: Any, data: dict[str, Any]) -> None:
        self.type = event_type
        self.data = data


class _EventBus:
    """Minimal stand-in for project_x_py.event_bus.EventBus.

    Normalizes event types to their string values so the adapter can register
    with the SDK enum while tests continue to emit with the kernel enum.
    """

    def __init__(self) -> None:
        self._handlers: dict[str, list[Any]] = {}

    @staticmethod
    def _normalize(event_type: Any) -> str:
        if isinstance(event_type, Enum):
            return str(event_type.value)
        return str(event_type)

    async def on(self, event_type, handler) -> None:
        key = self._normalize(event_type)
        self._handlers.setdefault(key, []).append(handler)

    def emit(self, event_type, event) -> None:
        key = self._normalize(event_type)
        for handler in self._handlers.get(key, []):
            asyncio.create_task(handler(event))


@pytest.fixture
def event_bus():
    """A fresh minimal event bus."""
    return _EventBus()


@pytest.fixture
def order_manager():
    """A mock project_x_py OrderManager."""
    om = AsyncMock()
    om.place_order.return_value = _make_place_response(100)
    om.cancel_order.return_value = True
    om.get_order_by_id.return_value = None
    om.search_open_orders.return_value = []
    om.modify_order.return_value = True
    om.close_position.return_value = {"success": True, "orderId": 9876}
    return om


@pytest.fixture
def position_manager():
    """A mock project_x_py PositionManager."""
    pm = AsyncMock()
    pm.get_all_positions.return_value = []
    pm.close_position_direct.return_value = {"success": True, "orderId": 5432}
    return pm


@pytest.fixture
def adapter(order_manager, position_manager, event_bus):
    """A ProjectXAdapter wired to mocked SDK objects."""
    return ProjectXAdapter(
        order_manager=order_manager,
        position_manager=position_manager,
        event_bus=event_bus,
        base_delay_seconds=0.0,
    )


async def _collect_events(adapter, count: int, timeout: float = 1.0):
    """Collect ``count`` events from ``adapter.on_event()``."""
    events = []

    async def _consume():
        async for evt in adapter.on_event():
            events.append(evt)
            if len(events) >= count:
                break

    await asyncio.wait_for(_consume(), timeout=timeout)
    return events


# -----------------------------------------------------------------------------
# Event-bus subscription
# -----------------------------------------------------------------------------


@pytest.mark.anyio
async def test_on_event_registers_event_bus_handlers(adapter, event_bus):
    await adapter._ensure_event_handlers_registered()
    assert EventType.ORDER_FILLED.value in event_bus._handlers
    assert EventType.ORDER_CANCELLED.value in event_bus._handlers
    assert EventType.ORDER_REJECTED.value in event_bus._handlers


# -----------------------------------------------------------------------------
# Broker event emission
# -----------------------------------------------------------------------------


@pytest.mark.anyio
async def test_on_event_emits_order_filled(adapter, event_bus):
    task = asyncio.create_task(_collect_events(adapter, 1))
    await asyncio.sleep(0)
    event_bus.emit(
        EventType.ORDER_FILLED,
        _MockEvent(
            EventType.ORDER_FILLED,
            {
                "order_id": 10,
                "fill_qty": 1,
                "fill_price": 45000.0,
                "side": "buy",
                "symbol": "YM",
                "contractId": "YM",
            },
        ),
    )
    events = await task
    assert len(events) == 1
    evt = events[0]
    assert isinstance(evt, OrderFilled)
    assert evt.broker_order_id == "10"
    assert evt.symbol == "YM"
    assert evt.side == "buy"
    assert evt.fill_qty == 1
    assert evt.fill_price == 45000.0


@pytest.mark.anyio
async def test_on_event_emits_order_cancelled(adapter, event_bus):
    task = asyncio.create_task(_collect_events(adapter, 1))
    await asyncio.sleep(0)
    event_bus.emit(
        EventType.ORDER_CANCELLED,
        _MockEvent(
            EventType.ORDER_CANCELLED,
            {"order_id": 11, "reason": "OCO survivor", "symbol": "YM"},
        ),
    )
    events = await task
    assert len(events) == 1
    evt = events[0]
    assert isinstance(evt, OrderCancelled)
    assert evt.broker_order_id == "11"
    assert evt.reason == "OCO survivor"


@pytest.mark.anyio
async def test_on_event_emits_order_rejected(adapter, event_bus):
    task = asyncio.create_task(_collect_events(adapter, 1))
    await asyncio.sleep(0)
    event_bus.emit(
        EventType.ORDER_REJECTED,
        _MockEvent(
            EventType.ORDER_REJECTED,
            {
                "order_id": 12,
                "reason": "margin",
                "errorCode": "MARGIN",
                "symbol": "YM",
            },
        ),
    )
    events = await task
    assert len(events) == 1
    evt = events[0]
    assert isinstance(evt, OrderRejected)
    assert evt.broker_order_id == "12"
    assert evt.reason == "margin"


@pytest.mark.anyio
async def test_on_event_emits_order_status_updated(adapter, event_bus):
    task = asyncio.create_task(_collect_events(adapter, 1))
    await asyncio.sleep(0)
    event_bus.emit(
        EventType.ORDER_MODIFIED,
        _MockEvent(
            EventType.ORDER_MODIFIED,
            {
                "order_id": 13,
                "order": {
                    "status": "partial",
                    "fillVolume": 1,
                    "remainingSize": 1,
                    "limitPrice": 45000.0,
                },
                "symbol": "YM",
            },
        ),
    )
    events = await task
    assert len(events) == 1
    evt = events[0]
    assert isinstance(evt, OrderStatusUpdated)
    assert evt.status == "partial"
    assert evt.filled_qty == 1
    assert evt.remaining_qty == 1


@pytest.mark.anyio
async def test_on_event_emits_position_snapshot(adapter, event_bus):
    task = asyncio.create_task(_collect_events(adapter, 1))
    await asyncio.sleep(0)
    event_bus.emit(
        EventType.POSITION_UPDATED,
        _MockEvent(
            EventType.POSITION_UPDATED,
            {
                "position": {
                    "contractId": "YM",
                    "type": 1,
                    "size": 2,
                    "averagePrice": 45000.0,
                },
                "account_id": "acct-1",
                "symbol": "YM",
            },
        ),
    )
    events = await task
    assert len(events) == 1
    evt = events[0]
    assert isinstance(evt, PositionSnapshotReceived)
    assert evt.account_id == "acct-1"
    assert evt.symbol == "YM"


# -----------------------------------------------------------------------------
# OCO pair tracking
# -----------------------------------------------------------------------------


@pytest.mark.anyio
async def test_place_oco_entry_stops_tracks_pair(adapter, order_manager):
    order_manager.place_order.side_effect = [
        _make_place_response(100),
        _make_place_response(200),
    ]
    order_manager.get_order_by_id.return_value = _make_working_order(100, status=1)

    result = await adapter.place_oco_entry_stops(
        "acct-1", "YM", 1, 44000.0, 46000.0
    )

    assert result["success"] is True
    assert result["buy_order_id"] == "100"
    assert result["sell_order_id"] == "200"
    assert adapter.oco_registry.sibling(100) == "200"
    assert adapter.oco_registry.sibling(200) == "100"


@pytest.mark.anyio
async def test_survivor_cancel_on_fill(adapter, order_manager, event_bus):
    # Seed an OCO pair.
    order_manager.place_order.side_effect = [
        _make_place_response(100),
        _make_place_response(200),
    ]
    order_manager.get_order_by_id.return_value = _make_working_order(100, status=1)
    await adapter.place_oco_entry_stops("acct-1", "YM", 1, 44000.0, 46000.0)

    order_manager.cancel_order.return_value = True
    order_manager.get_order_by_id.return_value = _make_working_order(200, status=1)

    task = asyncio.create_task(_collect_events(adapter, 1))
    await asyncio.sleep(0)
    event_bus.emit(
        EventType.ORDER_FILLED,
        _MockEvent(
            EventType.ORDER_FILLED,
            {
                "order_id": 100,
                "fill_qty": 1,
                "fill_price": 45000.0,
                "side": "buy",
                "symbol": "YM",
            },
        ),
    )
    events = await task

    assert len(events) == 1
    assert isinstance(events[0], OrderFilled)
    order_manager.cancel_order.assert_awaited_with(200, account_id="acct-1")
    assert adapter.oco_registry.sibling(100) is None
    assert adapter.oco_registry.sibling(200) is None


@pytest.mark.anyio
async def test_double_fill_triggers_flatten_fallback(
    adapter, order_manager, position_manager, event_bus
):
    # Seed an OCO pair.
    order_manager.place_order.side_effect = [
        _make_place_response(100),
        _make_place_response(200),
    ]
    order_manager.get_order_by_id.return_value = _make_working_order(100, status=1)
    await adapter.place_oco_entry_stops("acct-1", "YM", 1, 44000.0, 46000.0)

    # Cancel fails because the survivor already filled before the exchange saw
    # the cancel request.
    order_manager.cancel_order.return_value = False
    order_manager.get_order_by_id.return_value = _make_working_order(
        200, status=2
    )  # FILLED

    task = asyncio.create_task(_collect_events(adapter, 1))
    await asyncio.sleep(0)
    event_bus.emit(
        EventType.ORDER_FILLED,
        _MockEvent(
            EventType.ORDER_FILLED,
            {
                "order_id": 100,
                "fill_qty": 1,
                "fill_price": 45000.0,
                "side": "buy",
                "symbol": "YM",
            },
        ),
    )
    events = await task

    assert len(events) == 1
    assert isinstance(events[0], OrderFilled)
    order_manager.cancel_order.assert_awaited_with(200, account_id="acct-1")
    position_manager.close_position_direct.assert_awaited_with(
        "YM", account_id="acct-1"
    )
    assert adapter.oco_registry.sibling(100) is None
    assert adapter.oco_registry.sibling(200) is None


@pytest.mark.anyio
async def test_cancel_event_resolves_oco_pair(adapter, order_manager, event_bus):
    # Seed an OCO pair.
    order_manager.place_order.side_effect = [
        _make_place_response(100),
        _make_place_response(200),
    ]
    order_manager.get_order_by_id.return_value = _make_working_order(100, status=1)
    await adapter.place_oco_entry_stops("acct-1", "YM", 1, 44000.0, 46000.0)

    order_manager.cancel_order.return_value = True
    order_manager.get_order_by_id.return_value = _make_working_order(200, status=1)

    task = asyncio.create_task(_collect_events(adapter, 1))
    await asyncio.sleep(0)
    event_bus.emit(
        EventType.ORDER_CANCELLED,
        _MockEvent(
            EventType.ORDER_CANCELLED,
            {"order_id": 100, "reason": "user cancelled", "symbol": "YM"},
        ),
    )
    events = await task

    assert len(events) == 1
    assert isinstance(events[0], OrderCancelled)
    order_manager.cancel_order.assert_awaited_with(200, account_id="acct-1")
    assert adapter.oco_registry.sibling(100) is None


@pytest.mark.anyio
async def test_modify_event_does_not_cancel_oco_sibling(
    adapter, order_manager, event_bus
):
    # Seed an OCO pair.
    order_manager.place_order.side_effect = [
        _make_place_response(100),
        _make_place_response(200),
    ]
    order_manager.get_order_by_id.return_value = _make_working_order(100, status=1)
    await adapter.place_oco_entry_stops("acct-1", "YM", 1, 44000.0, 46000.0)

    order_manager.cancel_order.reset_mock()

    task = asyncio.create_task(_collect_events(adapter, 1))
    await asyncio.sleep(0)
    event_bus.emit(
        EventType.ORDER_MODIFIED,
        _MockEvent(
            EventType.ORDER_MODIFIED,
            {
                "order_id": 100,
                "order": {
                    "status": "open",
                    "fillVolume": 0,
                    "remainingSize": 1,
                    "limitPrice": 45000.0,
                },
                "symbol": "YM",
            },
        ),
    )
    events = await task

    assert len(events) == 1
    assert isinstance(events[0], OrderStatusUpdated)
    order_manager.cancel_order.assert_not_awaited()
    assert adapter.oco_registry.sibling(100) == "200"
    assert adapter.oco_registry.sibling(200) == "100"
