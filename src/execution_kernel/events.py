# CHANGE_SUMMARY
# 2026-08-09  kilo
#   - Created execution_kernel.events with broker/kernel/strategy event taxonomy.
#   - Added Event base with UUID + timestamp, to_dict/to_json, and concrete event
#     dataclasses for order lifecycle, snapshots, and connection state.
#   - Included both the compact event set and the expanded lifecycle event set
#     so existing Phase 0 tests can import their preferred names.
# 2026-08-09  coder
#   - Added QuoteEvent and BarEvent for market-data adapter streaming.
# 2026-08-10  kilo
#   - Added docstrings to all __post_init__ magic methods for ruff D105.
# WHY: A unified, serialisable event model is the foundation of the no-
#      hallucination design. Supporting both naming styles avoids a breaking
#      rename while the swarm converges on the final taxonomy.

"""Event model for the execution kernel.

All material state changes are represented as immutable events. The event
journal appends these events; the kernel replays them on restart.
"""

from __future__ import annotations

import dataclasses
import json
import uuid
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from decimal import Decimal
from enum import Enum
from typing import Any


class _Encoder(json.JSONEncoder):
    """JSON encoder handling common kernel value types."""

    def default(self, obj: object) -> Any:
        if isinstance(obj, datetime):
            return obj.isoformat()
        if isinstance(obj, Decimal):
            return float(obj)
        if isinstance(obj, uuid.UUID):
            return str(obj)
        if isinstance(obj, Enum):
            return obj.value
        if isinstance(obj, date):
            return obj.isoformat()
        if dataclasses.is_dataclass(obj) and not isinstance(obj, type):
            return _serialize_dataclass(obj)
        raise TypeError(f"Object of type {type(obj).__name__} is not JSON serializable")


def _serialize_dataclass(obj: Any) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for f in dataclasses.fields(obj):
        value = getattr(obj, f.name)
        out[f.name] = _serialize_value(value)
    return out


def _serialize_value(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, dict):
        return {k: _serialize_value(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_serialize_value(v) for v in value]
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return _serialize_dataclass(value)
    raise TypeError(f"Object of type {type(value).__name__} is not JSON serializable")


@dataclass(frozen=True, slots=True)
class Event:
    """Base class for all kernel events."""

    event_id: str = ""
    timestamp: datetime | None = None
    occurred_at: datetime | None = None
    event_type: str = ""
    payload: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        """Initialise event identity, timestamp, and type."""
        if not self.event_id:
            object.__setattr__(self, "event_id", str(uuid.uuid4()))
        ts = self.timestamp or self.occurred_at
        if ts is None:
            ts = datetime.now(UTC)
        object.__setattr__(self, "timestamp", ts)
        object.__setattr__(self, "occurred_at", ts)
        if not self.event_type:
            object.__setattr__(self, "event_type", self.__class__.__name__)

    def to_dict(self) -> dict[str, Any]:
        """Serialise the event to a plain dictionary."""
        return _serialize_dataclass(self)

    def to_json(self) -> str:
        """Serialise the event to a JSON string."""
        return json.dumps(self.to_dict(), cls=_Encoder)


@dataclass(frozen=True, slots=True)
class BrokerEvent(Event):
    """An event emitted by a broker adapter."""

    broker_name: str = ""
    broker: str = ""
    account_id: Any = ""
    symbol: str = ""

    def __post_init__(self) -> None:
        """Synchronise broker/broker_name aliases."""
        Event.__post_init__(self)
        if not self.broker_name and self.broker:
            object.__setattr__(self, "broker_name", self.broker)
        elif not self.broker and self.broker_name:
            object.__setattr__(self, "broker", self.broker_name)


@dataclass(frozen=True, slots=True)
class OrderAck(BrokerEvent):
    # noqa
    """Broker acknowledged an order."""

    order_id: str | None = None
    client_intent_id: str = ""
    broker_order_id: str = ""
    client_order_id: str = ""
    symbol: str = ""
    side: str = ""
    order_type: str = ""
    qty: int = 0


# Alias for expanded test suite.
OrderAcked = OrderAck


@dataclass(frozen=True, slots=True)
class OrderReject(BrokerEvent):
    # noqa
    """Broker rejected an order."""

    order_id: str | None = None
    client_intent_id: str = ""
    broker_order_id: str | None = None
    client_order_id: str = ""
    reason: str = ""
    reject_code: str = ""
    symbol: str = ""
    side: str = ""
    order_type: str = ""
    qty: int = 0


# Alias for expanded test suite.
OrderRejected = OrderReject


@dataclass(frozen=True, slots=True)
class FillEvent(BrokerEvent):
    # noqa
    """Broker reported a fill."""

    fill: Any = None


# Alias for expanded test suite.
BrokerFillEvent = FillEvent


@dataclass(frozen=True, slots=True)
class OrderFilled(BrokerEvent):
    # noqa
    """Broker reported a fill (expanded lifecycle event)."""

    broker_order_id: str = ""
    fill_id: str = ""
    symbol: str = ""
    side: str = ""
    fill_qty: int = 0
    fill_price: float = 0.0
    remaining_qty: int = 0
    commission: float = 0.0
    fees: float = 0.0
    liquidity: str = ""
    custom_tag: str = ""


@dataclass(frozen=True, slots=True)
class OrderSubmitted(BrokerEvent):
    # noqa
    """Kernel submitted an order to a broker."""

    client_order_id: str = ""
    intent_id: str = ""
    symbol: str = ""
    side: str = ""
    order_type: str = ""
    qty: int = 0
    limit_price: float | None = None
    stop_price: float | None = None
    time_in_force: str = "GTC"
    tags: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class OrderCancelled(BrokerEvent):
    # noqa
    """Broker reported an order cancellation."""

    broker_order_id: str = ""
    client_order_id: str = ""
    reason: str = ""
    cancelled_by: str = ""


@dataclass(frozen=True, slots=True)
class OrderStatusUpdated(BrokerEvent):
    # noqa
    """Broker reported a non-terminal order status change."""

    broker_order_id: str = ""
    client_order_id: str = ""
    status: str = ""
    filled_qty: int = 0
    remaining_qty: int = 0
    limit_price: float | None = None
    stop_price: float | None = None


@dataclass(frozen=True, slots=True)
class PositionEvent(BrokerEvent):
    # noqa
    """Broker reported a position update."""

    position: Any = None
    snapshot: Any = None
    snapshot_type: str = "full"

    def __post_init__(self) -> None:
        """Mirror position/snapshot aliases."""
        Event.__post_init__(self)
        if self.position is None and self.snapshot is not None:
            object.__setattr__(self, "position", self.snapshot)
        elif self.snapshot is None and self.position is not None:
            object.__setattr__(self, "snapshot", self.position)



@dataclass(frozen=True, slots=True)
class PositionSnapshotReceived(PositionEvent):
    """Broker reported a position snapshot (expanded name)."""

    def __post_init__(self) -> None:
        """Set the concrete event type."""
        PositionEvent.__post_init__(self)
        object.__setattr__(self, "event_type", "PositionSnapshotReceived")



@dataclass(frozen=True, slots=True)
class AccountEvent(BrokerEvent):
    # noqa
    """Broker reported an account update."""

    account: Any = None
    snapshot: Any = None

    def __post_init__(self) -> None:
        """Mirror account/snapshot aliases."""
        Event.__post_init__(self)
        if self.account is None and self.snapshot is not None:
            object.__setattr__(self, "account", self.snapshot)
        elif self.snapshot is None and self.account is not None:
            object.__setattr__(self, "snapshot", self.account)



@dataclass(frozen=True, slots=True)
class AccountSnapshotReceived(AccountEvent):
    """Broker reported an account snapshot (expanded name)."""

    def __post_init__(self) -> None:
        """Set the concrete event type."""
        AccountEvent.__post_init__(self)
        object.__setattr__(self, "event_type", "AccountSnapshotReceived")



@dataclass(frozen=True, slots=True)
class ConnectionLost(BrokerEvent):
    # noqa
    """Broker connection was lost."""

    reason: str = ""
    recoverable: bool = True
    will_reconnect: bool = True


@dataclass(frozen=True, slots=True)
class QuoteEvent(BrokerEvent):
    """Normalised market-data quote tick."""

    quote: Any = None
    contract_id: str = ""
    symbol: str = ""


@dataclass(frozen=True, slots=True)
class BarEvent(BrokerEvent):
    """Normalised market-data OHLCV bar."""

    bar: Any = None
    contract_id: str = ""
    symbol: str = ""


@dataclass(frozen=True, slots=True)
class KernelEvent(Event):
    """An event emitted by the kernel itself."""

    severity: str = "info"
    message: str = ""
    details: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class StrategyEvent(Event):
    """An event emitted toward a strategy adapter."""

    slot_id: str = ""
    strategy_tag: str = ""
    account_id: Any = None


__all__ = [
    "AccountEvent",
    "AccountSnapshotReceived",
    "BarEvent",
    "BrokerEvent",
    "BrokerFillEvent",
    "ConnectionLost",
    "Event",
    "FillEvent",
    "KernelEvent",
    "OrderAck",
    "OrderAcked",
    "OrderCancelled",
    "OrderFilled",
    "OrderReject",
    "OrderRejected",
    "OrderStatusUpdated",
    "OrderSubmitted",
    "PositionEvent",
    "PositionSnapshotReceived",
    "QuoteEvent",
    "StrategyEvent",
]
