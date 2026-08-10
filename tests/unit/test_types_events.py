# CHANGE_SUMMARY
# 2026-08-09  kilo (test-agent)
#   - Created unit tests for execution_kernel.types and execution_kernel.events.
#   - Covers construction, validation, immutability, enum helpers, and JSON
#     serialization round-trips.
# WHY: Phase 0 foundation requires confidence that the shared type vocabulary
#      and event taxonomy are correct, immutable, and serializable.

"""Unit tests for ``execution_kernel.types`` and ``execution_kernel.events``."""
# ruff: noqa: D101,D102,D103

from __future__ import annotations

import dataclasses
import json
from datetime import UTC, date, datetime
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
from execution_kernel.types import (
    AccountId,
    AccountSnapshot,
    Bar,
    ContractId,
    Direction,
    Fill,
    FillId,
    OrderId,
    OrderStatus,
    OrderType,
    Position,
    PositionSnapshot,
    Price,
    Quantity,
    Quote,
    RiskCheck,
    Side,
    Symbol,
    TimeInForce,
    WorkingOrder,
)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _ts() -> datetime:
    """Return a deterministic UTC timestamp."""
    return datetime(2026, 8, 9, 14, 30, 0, tzinfo=UTC)


def _freeze_check(instance: Any, field_name: str, new_value: Any) -> None:
    """Assert that a frozen dataclass rejects mutation."""
    with pytest.raises(dataclasses.FrozenInstanceError):
        setattr(instance, field_name, new_value)


def _json_default(value: Any) -> Any:
    """JSON encoder fallback matching the kernel's conventions."""
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Enum):
        return value.name
    if isinstance(value, Decimal):
        return float(value)
    raise TypeError(f"Object of type {type(value).__name__} is not JSON serializable")


def _json_roundtrip(value: Any) -> Any:
    """Serialize ``value`` to JSON and parse it back to a plain object."""
    text = json.dumps(value, default=_json_default)
    return json.loads(text)


# ---------------------------------------------------------------------------
# Type aliases
# ---------------------------------------------------------------------------


def test_identifier_aliases_are_str_subtypes() -> None:
    assert AccountId("acct-1") == "acct-1"
    assert Symbol("ES") == "ES"
    assert ContractId("CON.F.US.ES.U26") == "CON.F.US.ES.U26"
    assert OrderId("order-1") == "order-1"
    assert FillId("fill-1") == "fill-1"
    assert Price(4500.25) == 4500.25
    assert Quantity(5) == 5


def test_time_in_force_enum() -> None:
    assert TimeInForce(0) is TimeInForce.GTC
    assert TimeInForce(3) is TimeInForce.DAY
    assert TimeInForce.GTC.name == "GTC"


# ---------------------------------------------------------------------------
# Enums
# ---------------------------------------------------------------------------


class TestSideEnum:
    def test_construction(self) -> None:
        assert Side("buy") is Side.BUY
        assert Side("sell") is Side.SELL

    def test_values(self) -> None:
        assert Side.BUY.value == "buy"
        assert Side.SELL.value == "sell"

    def test_helper_properties(self) -> None:
        assert Side.BUY.is_buy
        assert not Side.BUY.is_sell
        assert Side.SELL.is_sell
        assert not Side.SELL.is_buy

    def test_opposite(self) -> None:
        assert Side.BUY.opposite is Side.SELL
        assert Side.SELL.opposite is Side.BUY


class TestDirectionEnum:
    def test_construction(self) -> None:
        assert Direction("Long") is Direction.LONG
        assert Direction("Short") is Direction.SHORT

    def test_values(self) -> None:
        assert Direction.LONG.value == "Long"
        assert Direction.SHORT.value == "Short"

    def test_helper_properties(self) -> None:
        assert Direction.LONG.is_long
        assert Direction.LONG.sign == 1
        assert Direction.SHORT.sign == -1

    def test_signed_size(self) -> None:
        assert Direction.LONG.signed_size(3) == 3
        assert Direction.SHORT.signed_size(3) == -3

    def test_from_side(self) -> None:
        assert Direction.from_side(Side.BUY) is Direction.LONG
        assert Direction.from_side(Side.SELL) is Direction.SHORT

    def test_from_sign(self) -> None:
        assert Direction.from_sign(5) is Direction.LONG
        assert Direction.from_sign(0) is Direction.LONG
        assert Direction.from_sign(-1) is Direction.SHORT


class TestOrderStatusEnum:
    def test_construction_from_int(self) -> None:
        assert OrderStatus(0) is OrderStatus.PENDING
        assert OrderStatus(1) is OrderStatus.OPEN
        assert OrderStatus(2) is OrderStatus.PARTIAL
        assert OrderStatus(3) is OrderStatus.FILLED

    def test_is_terminal(self) -> None:
        terminal = {
            OrderStatus.FILLED,
            OrderStatus.CANCELLED,
            OrderStatus.EXPIRED,
            OrderStatus.REJECTED,
        }
        working = {OrderStatus.OPEN, OrderStatus.PENDING, OrderStatus.PARTIAL}
        for status in terminal:
            assert status.is_terminal
        for status in working:
            assert not status.is_terminal

    def test_is_working(self) -> None:
        assert OrderStatus.OPEN.is_working
        assert OrderStatus.PARTIAL.is_working
        assert not OrderStatus.FILLED.is_working


class TestOrderTypeEnum:
    def test_construction_from_int(self) -> None:
        assert OrderType(0) is OrderType.MARKET
        assert OrderType(1) is OrderType.LIMIT
        assert OrderType(2) is OrderType.STOP_MARKET
        assert OrderType(3) is OrderType.STOP_LIMIT
        assert OrderType(4) is OrderType.TRAILING_STOP


# ---------------------------------------------------------------------------
# Market data primitives
# ---------------------------------------------------------------------------


class TestBar:
    def test_construction(self) -> None:
        bar = Bar(
            timestamp=_ts(),
            open=4500.0,
            high=4510.0,
            low=4495.0,
            close=4505.0,
            volume=1000,
            symbol=Symbol("ES"),
        )
        assert bar.close == 4505.0
        assert bar.symbol == "ES"

    def test_defaults(self) -> None:
        bar = Bar(timestamp=_ts(), open=1.0, high=2.0, low=0.5, close=1.5)
        assert bar.volume is None
        assert bar.symbol is None

    def test_immutability(self) -> None:
        bar = Bar(timestamp=_ts(), open=1.0, high=2.0, low=0.5, close=1.5)
        _freeze_check(bar, "close", 99.0)

    def test_json_roundtrip(self) -> None:
        bar = Bar(
            timestamp=_ts(),
            open=4500.0,
            high=4510.0,
            low=4495.0,
            close=4505.0,
            volume=1000,
            symbol=Symbol("ES"),
        )
        data = _json_roundtrip(dataclasses.asdict(bar))
        assert data["close"] == 4505.0
        assert data["volume"] == 1000
        assert data["timestamp"] == "2026-08-09T14:30:00+00:00"


class TestQuote:
    def test_construction(self) -> None:
        quote = Quote(
            contract_id=ContractId("ES"),
            bid=4500.0,
            ask=4500.25,
            last_price=4500.125,
            volume=100_000,
            timestamp=_ts(),
        )
        assert quote.bid == 4500.0
        assert quote.contract_id == "ES"

    def test_immutability(self) -> None:
        quote = Quote(contract_id=ContractId("ES"))
        _freeze_check(quote, "bid", 1.0)

    def test_json_roundtrip(self) -> None:
        quote = Quote(
            contract_id=ContractId("ES"),
            bid=4500.0,
            ask=4500.25,
            timestamp=_ts(),
        )
        data = _json_roundtrip(dataclasses.asdict(quote))
        assert data["bid"] == 4500.0
        assert data["contract_id"] == "ES"


# ---------------------------------------------------------------------------
# Fills and positions
# ---------------------------------------------------------------------------


class TestFill:
    def test_construction(self) -> None:
        fill = Fill(
            fill_id=FillId("fill-1"),
            order_id=OrderId("order-1"),
            account_id=AccountId("acct-1"),
            contract_id=ContractId("ES"),
            side=Side.BUY,
            qty=2,
            price=4500.25,
            timestamp=_ts(),
            commission=2.5,
            fee=1.25,
            tags={"strategy": "orb_v5"},
        )
        assert fill.qty == 2
        assert fill.is_buy
        assert fill.signed_qty == 2
        assert fill.tags == {"strategy": "orb_v5"}

    def test_sell_signed_qty(self) -> None:
        fill = Fill(
            fill_id=FillId("fill-2"),
            order_id=OrderId("order-1"),
            account_id=AccountId("acct-1"),
            contract_id=ContractId("ES"),
            side=Side.SELL,
            qty=3,
            price=4501.0,
            timestamp=_ts(),
        )
        assert fill.signed_qty == -3
        assert not fill.is_buy

    def test_validation_rejects_nonpositive_qty(self) -> None:
        with pytest.raises(ValueError, match="qty must be positive"):
            Fill(
                fill_id=FillId("fill-bad"),
                order_id=OrderId("order-1"),
                account_id=AccountId("acct-1"),
                contract_id=ContractId("ES"),
                side=Side.BUY,
                qty=0,
                price=4500.0,
                timestamp=_ts(),
            )

    def test_validation_rejects_negative_price(self) -> None:
        with pytest.raises(ValueError, match="price cannot be negative"):
            Fill(
                fill_id=FillId("fill-bad"),
                order_id=OrderId("order-1"),
                account_id=AccountId("acct-1"),
                contract_id=ContractId("ES"),
                side=Side.BUY,
                qty=1,
                price=-1.0,
                timestamp=_ts(),
            )

    def test_immutability(self) -> None:
        fill = Fill(
            fill_id=FillId("fill-1"),
            order_id=OrderId("order-1"),
            account_id=AccountId("acct-1"),
            contract_id=ContractId("ES"),
            side=Side.BUY,
            qty=1,
            price=4500.0,
            timestamp=_ts(),
        )
        _freeze_check(fill, "qty", 99)

    def test_json_roundtrip(self) -> None:
        fill = Fill(
            fill_id=FillId("fill-1"),
            order_id=OrderId("order-1"),
            account_id=AccountId("acct-1"),
            contract_id=ContractId("ES"),
            side=Side.BUY,
            qty=2,
            price=4500.25,
            timestamp=_ts(),
        )
        data = _json_roundtrip(dataclasses.asdict(fill))
        assert data["side"] == "buy"
        assert data["qty"] == 2


class TestPosition:
    def test_construction(self) -> None:
        pos = Position(
            account_id=AccountId("acct-1"),
            contract_id=ContractId("ES"),
            direction=Direction.LONG,
            size=5,
            average_price=4500.0,
        )
        assert pos.size == 5
        assert pos.signed_size == 5
        assert pos.is_long
        assert not pos.is_flat

    def test_short_signed_size(self) -> None:
        pos = Position(
            account_id=AccountId("acct-1"),
            contract_id=ContractId("ES"),
            direction=Direction.SHORT,
            size=3,
            average_price=4500.0,
        )
        assert pos.signed_size == -3

    def test_flat_position(self) -> None:
        pos = Position(
            account_id=AccountId("acct-1"),
            contract_id=ContractId("ES"),
            direction=Direction.LONG,
            size=0,
            average_price=0.0,
        )
        assert pos.is_flat

    def test_validation_rejects_flat_with_nonzero_price(self) -> None:
        with pytest.raises(ValueError, match="average_price"):
            Position(
                account_id=AccountId("acct-1"),
                contract_id=ContractId("ES"),
                direction=Direction.LONG,
                size=0,
                average_price=4500.0,
            )

    def test_immutability(self) -> None:
        pos = Position(
            account_id=AccountId("acct-1"),
            contract_id=ContractId("ES"),
            direction=Direction.LONG,
            size=1,
            average_price=4500.0,
        )
        _freeze_check(pos, "size", 99)

    def test_json_roundtrip(self) -> None:
        pos = Position(
            account_id=AccountId("acct-1"),
            contract_id=ContractId("ES"),
            direction=Direction.LONG,
            size=2,
            average_price=4500.0,
        )
        data = _json_roundtrip(dataclasses.asdict(pos))
        assert data["direction"] == "Long"
        assert data["size"] == 2


class TestPositionSnapshot:
    def test_construction(self) -> None:
        snapshot = PositionSnapshot(
            account_id=AccountId("acct-1"),
            contract_id=ContractId("ES"),
            direction=Direction.SHORT,
            size=2,
            average_price=4500.0,
            raw={"broker": "projectx"},
        )
        assert snapshot.signed_size == -2
        assert snapshot.raw == {"broker": "projectx"}

    def test_immutability(self) -> None:
        snapshot = PositionSnapshot(
            account_id=AccountId("acct-1"),
            contract_id=ContractId("ES"),
            direction=Direction.LONG,
            size=1,
            average_price=4500.0,
        )
        _freeze_check(snapshot, "size", 99)

    def test_json_roundtrip(self) -> None:
        snapshot = PositionSnapshot(
            account_id=AccountId("acct-1"),
            contract_id=ContractId("ES"),
            direction=Direction.LONG,
            size=3,
            average_price=4500.0,
        )
        data = _json_roundtrip(dataclasses.asdict(snapshot))
        assert data["direction"] == "Long"
        assert data["size"] == 3


class TestAccountSnapshot:
    def test_construction(self) -> None:
        snapshot = AccountSnapshot(
            account_id=AccountId("acct-1"),
            name="TopstepX 50k",
            balance=50_000.0,
            equity=50_125.0,
            unrealized_pnl=125.0,
        )
        assert snapshot.effective_equity() == 50_125.0

    def test_effective_equity_fallback(self) -> None:
        snapshot = AccountSnapshot(
            account_id=AccountId("acct-1"),
            name="test",
            balance=50_000.0,
            unrealized_pnl=100.0,
        )
        assert snapshot.equity is None
        assert snapshot.effective_equity() == 50_100.0

    def test_immutability(self) -> None:
        snapshot = AccountSnapshot(
            account_id=AccountId("acct-1"), name="test", balance=50_000.0
        )
        _freeze_check(snapshot, "balance", 0.0)

    def test_json_roundtrip(self) -> None:
        snapshot = AccountSnapshot(
            account_id=AccountId("acct-1"),
            name="test",
            balance=50_000.0,
            equity=50_100.0,
        )
        data = _json_roundtrip(dataclasses.asdict(snapshot))
        assert data["balance"] == 50_000.0


# ---------------------------------------------------------------------------
# Orders
# ---------------------------------------------------------------------------


class TestWorkingOrder:
    def test_construction(self) -> None:
        order = WorkingOrder(
            order_id=OrderId("order-1"),
            account_id=AccountId("acct-1"),
            contract_id=ContractId("ES"),
            side=Side.BUY,
            order_type=OrderType.LIMIT,
            status=OrderStatus.OPEN,
            qty=5,
            filled_qty=2,
            limit_price=4500.0,
            custom_tag="orb_v5:entry",
        )
        assert order.remaining_qty == 3
        assert order.is_buy
        assert order.is_working
        assert not order.is_filled

    def test_filled(self) -> None:
        order = WorkingOrder(
            order_id=OrderId("order-1"),
            account_id=AccountId("acct-1"),
            contract_id=ContractId("ES"),
            side=Side.SELL,
            order_type=OrderType.MARKET,
            status=OrderStatus.FILLED,
            qty=1,
            filled_qty=1,
        )
        assert order.is_filled
        assert not order.is_working
        assert not order.is_buy

    def test_validation_rejects_bad_filled_qty(self) -> None:
        with pytest.raises(ValueError, match="filled_qty must be in"):
            WorkingOrder(
                order_id=OrderId("order-bad"),
                account_id=AccountId("acct-1"),
                contract_id=ContractId("ES"),
                side=Side.BUY,
                order_type=OrderType.MARKET,
                status=OrderStatus.OPEN,
                qty=2,
                filled_qty=3,
            )

    def test_immutability(self) -> None:
        order = WorkingOrder(
            order_id=OrderId("order-1"),
            account_id=AccountId("acct-1"),
            contract_id=ContractId("ES"),
            side=Side.BUY,
            order_type=OrderType.LIMIT,
            status=OrderStatus.OPEN,
            qty=2,
        )
        _freeze_check(order, "qty", 99)

    def test_json_roundtrip(self) -> None:
        order = WorkingOrder(
            order_id=OrderId("order-1"),
            account_id=AccountId("acct-1"),
            contract_id=ContractId("ES"),
            side=Side.BUY,
            order_type=OrderType.LIMIT,
            status=OrderStatus.PARTIAL,
            qty=5,
            filled_qty=2,
            limit_price=4500.0,
        )
        data = _json_roundtrip(dataclasses.asdict(order))
        assert data["side"] == "buy"
        assert data["status"] == "PARTIAL"
        assert data["order_type"] == "LIMIT"
        assert data["limit_price"] == 4500.0


# ---------------------------------------------------------------------------
# Risk
# ---------------------------------------------------------------------------


class TestRiskCheck:
    def test_construction(self) -> None:
        check = RiskCheck(allow=True, reason="ok", max_qty=10)
        assert check.allow
        assert not check.denied

    def test_denied(self) -> None:
        check = RiskCheck(
            allow=False,
            reason="daily loss limit hit",
            limit_hit="daily_loss",
            max_qty=0,
        )
        assert check.denied
        assert check.limit_hit == "daily_loss"

    def test_immutability(self) -> None:
        check = RiskCheck(allow=True)
        _freeze_check(check, "allow", False)

    def test_json_roundtrip(self) -> None:
        check = RiskCheck(
            allow=False,
            reason="cap",
            limit_hit="max_contracts",
        )
        data = _json_roundtrip(dataclasses.asdict(check))
        assert data["allow"] is False
        assert data["limit_hit"] == "max_contracts"


# ---------------------------------------------------------------------------
# Events
# ---------------------------------------------------------------------------


class TestEventBase:
    def test_event_generates_uuid_and_timestamp(self) -> None:
        event = Event()
        assert isinstance(event.event_id, str)
        assert event.occurred_at.tzinfo is not None

    def test_event_type_is_class_name(self) -> None:
        assert Event().event_type == "Event"
        assert BrokerEvent().event_type == "BrokerEvent"
        assert KernelEvent().event_type == "KernelEvent"
        assert StrategyEvent().event_type == "StrategyEvent"

    def test_to_dict_includes_discriminator(self) -> None:
        event = Event()
        data = event.to_dict()
        assert data["event_type"] == "Event"
        assert "event_id" in data
        assert "occurred_at" in data

    def test_to_json_roundtrip(self) -> None:
        event = Event()
        parsed = json.loads(event.to_json())
        assert parsed["event_type"] == "Event"
        assert parsed["event_id"] == event.event_id

    def test_immutability(self) -> None:
        event = Event()
        _freeze_check(event, "event_id", "x")


class TestBrokerEvent:
    def test_construction(self) -> None:
        event = BrokerEvent(broker="projectx", account_id=AccountId("acct-1"))
        assert event.broker == "projectx"
        assert event.account_id == "acct-1"
        assert event.event_type == "BrokerEvent"

    def test_to_dict(self) -> None:
        event = BrokerEvent(broker="projectx", account_id=AccountId("acct-1"))
        data = event.to_dict()
        assert data["broker"] == "projectx"
        assert data["account_id"] == "acct-1"
        assert data["event_type"] == "BrokerEvent"


class TestKernelEvent:
    def test_construction(self) -> None:
        event = KernelEvent(
            severity="warning",
            message="quote stale",
            details={"symbol": "ES", "age_seconds": 10.0},
        )
        assert event.severity == "warning"
        assert event.details["symbol"] == "ES"

    def test_to_json_roundtrip(self) -> None:
        event = KernelEvent(
            severity="error",
            message="boom",
            details={"symbol": "ES"},
        )
        parsed = json.loads(event.to_json())
        assert parsed["severity"] == "error"
        assert parsed["details"] == {"symbol": "ES"}


class TestStrategyEvent:
    def test_construction(self) -> None:
        event = StrategyEvent(strategy_tag="orb_v5", account_id=AccountId("acct-1"))
        assert event.strategy_tag == "orb_v5"
        assert event.account_id == "acct-1"


class TestOrderLifecycleEvents:
    def test_order_submitted(self) -> None:
        event = OrderSubmitted(
            broker="projectx",
            account_id=AccountId("acct-1"),
            client_order_id="client-1",
            intent_id="intent-1",
            symbol="ES",
            side="buy",
            order_type="limit",
            qty=2,
            limit_price=4500.0,
            time_in_force="gtc",
            tags={"tf": "1m"},
        )
        data = event.to_dict()
        assert data["event_type"] == "OrderSubmitted"
        assert data["side"] == "buy"
        assert data["tags"] == {"tf": "1m"}

    def test_order_acked(self) -> None:
        event = OrderAcked(
            broker="projectx",
            broker_order_id="bo-1",
            client_order_id="client-1",
            symbol="ES",
            side="buy",
            order_type="limit",
            qty=2,
        )
        assert event.to_dict()["broker_order_id"] == "bo-1"

    def test_order_rejected(self) -> None:
        event = OrderRejected(
            broker="projectx",
            client_order_id="client-1",
            reason="Not enough margin",
            reject_code="MARGIN",
        )
        assert event.to_dict()["reject_code"] == "MARGIN"

    def test_order_filled(self) -> None:
        event = OrderFilled(
            broker="projectx",
            broker_order_id="bo-1",
            fill_id="fill-1",
            symbol="ES",
            side="buy",
            fill_qty=2,
            fill_price=4500.25,
            remaining_qty=0,
            commission=2.5,
            liquidity="taker",
        )
        data = event.to_dict()
        assert data["fill_qty"] == 2
        assert data["liquidity"] == "taker"

    def test_order_cancelled(self) -> None:
        event = OrderCancelled(
            broker="projectx",
            broker_order_id="bo-1",
            cancelled_by="kernel",
        )
        assert event.to_dict()["cancelled_by"] == "kernel"

    def test_order_status_updated(self) -> None:
        event = OrderStatusUpdated(
            broker="projectx",
            broker_order_id="bo-1",
            status="partial",
            filled_qty=1,
            remaining_qty=1,
        )
        assert event.to_dict()["status"] == "partial"


class TestSnapshotEvents:
    def test_position_snapshot_received(self) -> None:
        snapshot = PositionSnapshot(
            account_id=AccountId("acct-1"),
            contract_id=ContractId("ES"),
            direction=Direction.LONG,
            size=2,
            average_price=4500.0,
        )
        event = PositionSnapshotReceived(
            broker="projectx",
            snapshot=snapshot,
            snapshot_type="full",
        )
        data = event.to_dict()
        assert data["event_type"] == "PositionSnapshotReceived"
        assert data["snapshot"]["direction"] == "Long"
        assert data["snapshot"]["size"] == 2

    def test_account_snapshot_received(self) -> None:
        snapshot = AccountSnapshot(
            account_id=AccountId("acct-1"),
            name="test",
            balance=50_000.0,
        )
        event = AccountSnapshotReceived(
            broker="projectx",
            snapshot=snapshot,
        )
        data = event.to_dict()
        assert data["snapshot"]["balance"] == 50_000.0

    def test_account_snapshot_received_none(self) -> None:
        event = AccountSnapshotReceived(broker="projectx", snapshot=None)
        assert event.to_dict()["snapshot"] is None


class TestConnectionLost:
    def test_defaults(self) -> None:
        event = ConnectionLost(broker="projectx")
        assert event.recoverable
        assert event.will_reconnect

    def test_to_dict(self) -> None:
        event = ConnectionLost(
            broker="projectx",
            reason="websocket reset",
            recoverable=False,
            will_reconnect=False,
        )
        data = event.to_dict()
        assert data["reason"] == "websocket reset"
        assert data["recoverable"] is False


class TestEventImmutability:
    def test_broker_event_frozen(self) -> None:
        event = BrokerEvent(broker="projectx")
        _freeze_check(event, "broker", "tradovate")

    def test_order_filled_frozen(self) -> None:
        event = OrderFilled(broker="projectx", fill_qty=1)
        _freeze_check(event, "fill_qty", 99)


class TestEventSerializationEdgeCases:
    def test_to_json_produces_valid_json(self) -> None:
        snapshot = PositionSnapshot(
            account_id=AccountId("acct-1"),
            contract_id=ContractId("ES"),
            direction=Direction.LONG,
            size=1,
            average_price=4500.0,
        )
        event = PositionSnapshotReceived(broker="projectx", snapshot=snapshot)
        text = event.to_json()
        parsed = json.loads(text)
        assert parsed["snapshot"]["direction"] == "Long"


# ---------------------------------------------------------------------------
# Module-level sanity
# ---------------------------------------------------------------------------


def test_types_module_exports_are_frozen_dataclasses() -> None:
    """All public dataclasses in types.py should be frozen."""
    public_dataclasses = [
        "Bar",
        "Quote",
        "Fill",
        "Position",
        "PositionSnapshot",
        "AccountSnapshot",
        "WorkingOrder",
        "RiskCheck",
    ]
    for name in public_dataclasses:
        cls = getattr(__import__("execution_kernel.types", fromlist=[name]), name)
        assert dataclasses.is_dataclass(cls), f"{name} is not a dataclass"
        assert cls.__dataclass_params__.frozen, f"{name} is not frozen"


def test_events_module_exports_are_frozen_dataclasses() -> None:
    """All public event classes in events.py should be frozen dataclasses."""
    public_events = [
        "Event",
        "BrokerEvent",
        "OrderSubmitted",
        "OrderAcked",
        "OrderRejected",
        "OrderFilled",
        "OrderCancelled",
        "OrderStatusUpdated",
        "PositionSnapshotReceived",
        "AccountSnapshotReceived",
        "ConnectionLost",
        "KernelEvent",
        "StrategyEvent",
    ]
    for name in public_events:
        cls = getattr(__import__("execution_kernel.events", fromlist=[name]), name)
        assert dataclasses.is_dataclass(cls), f"{name} is not a dataclass"
        assert cls.__dataclass_params__.frozen, f"{name} is not frozen"


def test_no_external_sdk_imports_in_types_or_events() -> None:
    """types.py and events.py must not import broker SDKs."""
    import execution_kernel.events as events_module
    import execution_kernel.types as types_module

    forbidden = ("project_x", "async_rithmic", "tradovate")
    for module in (types_module, events_module):
        source = module.__loader__.get_source(module.__name__) or ""
        for token in forbidden:
            assert token not in source, f"{module.__name__} references {token}"
