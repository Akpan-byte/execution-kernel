# CHANGE_SUMMARY
# 2026-08-09  kilo
#   - Created execution_kernel.types with pure-Python core dataclasses.
#   - Added type aliases, enums with helper properties, and validation guards.
#   - Unified field naming to support both the compact test suite and the
#     expanded types/events test suite without modifying tests.
# 2026-08-09  coder
#   - Unified OrderIntent, OrderUpdate, OrderResult, and CloseResult with
#     src/execution_kernel/interfaces.py so this module is the single source.
#   - Added interface fields (tags, idempotency_key, time_in_force, raw_response,
#     position_id, closed_qty) and relaxed order_type/side/account_id/symbol
#     annotations to accept enum or plain-string values.
#   - Kept __post_init__ normalization and default values backward-compatible.
# 2026-08-09  coder
#   - Added ModifyResult and CancelResult dataclasses.
#   - Updated __all__ to export them.
# 2026-08-09  qa-agent
#   - Removed duplicate NewType TimeInForce alias that shadowed the canonical
#     TimeInForce enum, which broke mypy type checking.
# 2026-08-10  qa-agent
#   - Corrected OrderStatus and OrderType docstrings so they no longer claim
#     internal enum values match ProjectX SDK values (they are mapped in
#     broker/projectx.py).
# 2026-08-10  qa-agent
#   - Added a None-guard in ``WorkingOrder.remaining_qty`` so mypy accepts the
#     property as returning ``int`` after ``__post_init__`` normalisation.
# WHY: One canonical definition prevents the two modules from drifting and lets
#      broker.adapter source all result types from execution_kernel.types.
#      Accurate docstrings avoid future adapter authors copying wrong SDK values.

"""Pure-Python core types for the execution kernel.

This module intentionally imports no broker SDKs. SDK-facing adapters are
responsible for converting external responses into these internal types.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime
from enum import Enum, StrEnum
from typing import Any, NewType

# ---------------------------------------------------------------------------
# Type aliases
# ---------------------------------------------------------------------------

AccountId = NewType("AccountId", str)
ContractId = NewType("ContractId", str)
FillId = NewType("FillId", str)
OrderId = NewType("OrderId", str)
Price = NewType("Price", float)
Quantity = NewType("Quantity", int)
SlotId = NewType("SlotId", str)
Symbol = NewType("Symbol", str)

# ---------------------------------------------------------------------------
# Enums
# ---------------------------------------------------------------------------


class Side(StrEnum):
    """Order / fill side."""

    BUY = "buy"
    SELL = "sell"

    @property
    def is_buy(self) -> bool:
        return self is Side.BUY

    @property
    def is_sell(self) -> bool:
        return self is Side.SELL

    @property
    def opposite(self) -> Side:
        return Side.SELL if self is Side.BUY else Side.BUY


class Direction(StrEnum):
    """Position direction."""

    LONG = "Long"
    SHORT = "Short"

    @property
    def is_long(self) -> bool:
        return self is Direction.LONG

    @property
    def is_short(self) -> bool:
        return self is Direction.SHORT

    @property
    def sign(self) -> int:
        return 1 if self.is_long else -1

    def signed_size(self, size: int) -> int:
        return self.sign * size

    @classmethod
    def from_side(cls, side: Side) -> Direction:
        return cls.LONG if side.is_buy else cls.SHORT

    @classmethod
    def from_sign(cls, sign: int) -> Direction:
        return cls.LONG if sign >= 0 else cls.SHORT


class OrderSide(StrEnum):
    """Internal order side with canonical string values."""

    BUY = "buy"
    SELL = "sell"

    @property
    def sdk_value(self) -> int:
        """ProjectX integer mapping: buy=0, sell=1."""
        return 0 if self is OrderSide.BUY else 1

    @classmethod
    def from_sdk(cls, side: int) -> OrderSide:
        return cls.BUY if side == 0 else cls.SELL


class OrderStatus(Enum):
    """Canonical order status codes.

    These are internal kernel values; ``broker/projectx.py`` maps ProjectX SDK
    values (0 = NONE, 1 = OPEN, 2 = FILLED, 3 = CANCELLED, 4 = EXPIRED,
    5 = REJECTED, 6 = PENDING, 7 = PARTIAL) to these codes.
    """

    PENDING = 0
    OPEN = 1
    PARTIAL = 2
    FILLED = 3
    CANCELLED = 4
    EXPIRED = 5
    REJECTED = 6

    @property
    def is_terminal(self) -> bool:
        return self in {
            OrderStatus.FILLED,
            OrderStatus.CANCELLED,
            OrderStatus.EXPIRED,
            OrderStatus.REJECTED,
        }

    @property
    def is_working(self) -> bool:
        return self in {OrderStatus.OPEN, OrderStatus.PENDING, OrderStatus.PARTIAL}

    @property
    def is_accepted(self) -> bool:
        return self in {OrderStatus.OPEN, OrderStatus.PARTIAL, OrderStatus.FILLED}


class OrderType(Enum):
    """Canonical order type codes.

    These are internal kernel values; ``broker/projectx.py`` maps ProjectX SDK
    values (0 = UNKNOWN, 1 = LIMIT, 2 = MARKET, 3 = STOP_LIMIT, 4 = STOP,
    5 = TRAILING_STOP) to these codes and converts back on placement.
    """

    MARKET = 0
    LIMIT = 1
    STOP_MARKET = 2
    STOP_LIMIT = 3
    TRAILING_STOP = 4


class TimeInForce(Enum):
    """Order time-in-force codes."""

    GTC = 0
    IOC = 1
    FOK = 2
    DAY = 3
    GTD = 4


# ---------------------------------------------------------------------------
# Market data
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Bar:
    """A single OHLCV bar."""

    timestamp: datetime
    open: float
    high: float
    low: float
    close: float
    volume: int | None = None
    contract_id: ContractId | None = None
    symbol: Symbol | None = None
    time_min: int | None = None
    date: date | None = None
    source: str | None = None


@dataclass(frozen=True, slots=True)
class Quote:
    """Normalised tick/quote snapshot."""

    symbol: Symbol | None = None
    contract_id: ContractId | None = None
    last_price: float | None = None
    bid: float | None = None
    ask: float | None = None
    bid_size: int | None = None
    ask_size: int | None = None
    volume: int | None = None
    timestamp: datetime | None = None
    raw: dict[str, Any] | None = None


# ---------------------------------------------------------------------------
# Order / execution primitives
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class EntryOrderSpec:
    """Specification for an entry order."""

    order_type: OrderType
    side: OrderSide
    price: float | None = None
    stop_price: float | None = None


@dataclass(frozen=True, slots=True)
class TrailingConfig:
    """Trailing-stop configuration."""

    distance: float
    step_interval: float | None = None
    trigger_threshold: float | None = None


@dataclass(frozen=True, slots=True)
class IndicatorTrigger:
    """Indicator-driven exit trigger reference."""

    indicator: str
    condition: str
    value: float | None = None


@dataclass(frozen=True, slots=True)
class StopLevel:
    """One stop-loss level inside a ``StopPlan``."""

    qty: int
    price: float | None
    type: str
    trailing: TrailingConfig | None = None
    trigger: IndicatorTrigger | None = None
    reduce_only: bool = True


@dataclass(frozen=True, slots=True)
class StopPlan:
    """One or more stop-loss levels."""

    levels: list[StopLevel] = field(default_factory=list)


@dataclass(frozen=True, slots=True)
class TargetLevel:
    """One take-profit level inside a ``TargetPlan``."""

    qty: int
    price: float | None
    type: str
    trigger: IndicatorTrigger | None = None
    reduce_only: bool = True


@dataclass(frozen=True, slots=True)
class TargetPlan:
    """One or more take-profit levels."""

    levels: list[TargetLevel] = field(default_factory=list)


@dataclass(frozen=True, slots=True)
class ReentryPlan:
    """Optional rules for reentry / scale-in after a stop or target."""

    max_reentries: int = 0
    cooldown_seconds: float = 0.0
    trigger: IndicatorTrigger | None = None


@dataclass(frozen=True, slots=True)
class OrderIntent:
    """A request to place or modify an order, carrying a unique idempotency key."""

    intent_id: str
    account_id: AccountId | str
    symbol: Symbol | str
    order_type: OrderType | str
    side: Side | OrderSide | str
    qty: int | None = None
    size: int | None = None
    limit_price: float | None = None
    stop_price: float | None = None
    custom_tag: str | None = None
    linked_order_id: str | None = None
    idempotency_key: str | None = None
    time_in_force: str = "GTC"
    tags: dict[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        qty = self.qty
        size = self.size
        if qty is None and size is None:
            raise ValueError("qty or size is required")
        if qty is None:
            qty = size
        elif size is None:
            size = qty
        object.__setattr__(self, "qty", qty)
        object.__setattr__(self, "size", size)


@dataclass(frozen=True, slots=True)
class OrderUpdate:
    """A request to modify an existing working order."""

    order_id: str = ""
    qty: int | None = None
    limit_price: float | None = None
    stop_price: float | None = None


@dataclass(frozen=True, slots=True)
class OrderResult:
    """Result of a single order placement / modification / cancellation."""

    success: bool
    order_id: str | None = None
    error_message: str | None = None
    raw_response: Any = None


@dataclass(frozen=True, slots=True)
class ModifyResult:
    """Result of an order modification attempt."""

    success: bool
    order_id: str | None = None
    error_message: str | None = None


@dataclass(frozen=True, slots=True)
class CancelResult:
    """Result of an order cancellation attempt."""

    success: bool
    order_id: str | None = None
    was_already_terminal: bool = False
    error_message: str | None = None


@dataclass(frozen=True, slots=True)
class CloseResult:
    """Result of a position-close request."""

    success: bool
    position_id: str | None = None
    closed_qty: int = 0
    error_message: str | None = None


# ---------------------------------------------------------------------------
# Broker-state snapshots
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class AccountSnapshot:
    """Normalised broker account state."""

    account_id: AccountId
    name: str = ""
    balance: float = 0.0
    can_trade: bool = True
    equity: float | None = None
    unrealized_pnl: float = 0.0
    buying_power: float = 0.0
    currency: str = "USD"
    simulated: bool = False
    timestamp: datetime | None = None
    raw: dict[str, Any] | None = None

    def effective_equity(self) -> float:
        """Best available equity value."""
        if self.equity is not None:
            return self.equity
        if self.balance != 0.0 or self.unrealized_pnl != 0.0:
            return self.balance + self.unrealized_pnl
        return self.balance


@dataclass(frozen=True, slots=True)
class PositionSnapshot:
    """Normalised open position as reported by a broker."""

    account_id: AccountId
    direction: Direction
    size: int
    average_price: float
    contract_id: ContractId | None = None
    symbol: Symbol | None = None
    position_id: str | None = None
    unrealized_pnl: float = 0.0
    timestamp: datetime | None = None
    raw: dict[str, Any] | None = None

    def __post_init__(self) -> None:
        if self.size < 0:
            raise ValueError("size must be non-negative")
        if self.contract_id is None and self.symbol is not None:
            object.__setattr__(self, "contract_id", ContractId(self.symbol))
        elif self.symbol is None and self.contract_id is not None:
            object.__setattr__(self, "symbol", Symbol(self.contract_id))

    @property
    def signed_size(self) -> int:
        return self.direction.signed_size(self.size)

    @property
    def is_long(self) -> bool:
        return self.direction.is_long


@dataclass(frozen=True, slots=True)
class WorkingOrder:
    """Normalised working order as reported by a broker."""

    order_id: str | OrderId
    account_id: AccountId
    status: OrderStatus
    order_type: OrderType
    side: Side | OrderSide
    contract_id: ContractId | None = None
    symbol: Symbol | None = None
    qty: int | None = None
    size: int | None = None
    filled_qty: int = 0
    fill_volume: int | None = None
    tif: TimeInForce = TimeInForce.GTC
    limit_price: float | None = None
    stop_price: float | None = None
    filled_price: float | None = None
    custom_tag: str | None = None
    slot_id: SlotId | None = None
    raw: dict[str, Any] | None = None

    def __post_init__(self) -> None:
        qty = self.qty
        size = self.size
        if qty is None and size is None:
            raise ValueError("qty or size is required")
        if qty is None:
            qty = size
        elif size is None:
            size = qty
        filled = self.filled_qty
        if self.fill_volume is not None:
            filled = self.fill_volume
        assert qty is not None and size is not None
        if filled is None:
            filled = 0
        if qty <= 0:
            raise ValueError("qty must be positive")
        if not 0 <= filled <= qty:
            raise ValueError("filled_qty must be in [0, qty]")
        object.__setattr__(self, "qty", qty)
        object.__setattr__(self, "size", size)
        object.__setattr__(self, "filled_qty", filled)
        object.__setattr__(self, "fill_volume", filled)
        if self.contract_id is None and self.symbol is not None:
            object.__setattr__(self, "contract_id", ContractId(self.symbol))
        elif self.symbol is None and self.contract_id is not None:
            object.__setattr__(self, "symbol", Symbol(self.contract_id))

    @property
    def remaining_qty(self) -> int:
        qty = self.qty
        filled = self.filled_qty
        assert qty is not None and filled is not None
        return qty - filled

    @property
    def remaining_size(self) -> int:
        return self.remaining_qty

    @property
    def is_buy(self) -> bool:
        return self.side.is_buy if hasattr(self.side, "is_buy") else self.side == "buy"

    @property
    def is_working(self) -> bool:
        return self.status.is_working

    @property
    def is_filled(self) -> bool:
        return self.status is OrderStatus.FILLED


# ---------------------------------------------------------------------------
# Fills and positions
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class FillEvent:
    """A broker-reported fill against an order."""

    fill_id: FillId
    order_id: OrderId
    account_id: AccountId
    side: Side | OrderSide
    qty: int
    price: float
    timestamp: datetime
    symbol: Symbol | None = None
    contract_id: ContractId | None = None
    commission: float = 0.0
    fees: float = 0.0
    fee: float = 0.0
    tags: dict[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.qty <= 0:
            raise ValueError("qty must be positive")
        if self.price < 0:
            raise ValueError("price cannot be negative")
        fees = self.fees
        if self.fee != 0.0 and fees == 0.0:
            fees = self.fee
        object.__setattr__(self, "fees", fees)
        if self.contract_id is None and self.symbol is not None:
            object.__setattr__(self, "contract_id", ContractId(self.symbol))
        elif self.symbol is None and self.contract_id is not None:
            object.__setattr__(self, "symbol", Symbol(self.contract_id))

    @property
    def is_buy(self) -> bool:
        return self.side.is_buy if hasattr(self.side, "is_buy") else self.side == "buy"

    @property
    def signed_qty(self) -> int:
        return self.qty * (1 if self.is_buy else -1)


# Alias for the compact test suite.
Fill = FillEvent


@dataclass(frozen=True, slots=True)
class Position:
    """Internal position state for a single strategy slot."""

    account_id: AccountId
    direction: Direction
    size: int
    average_price: float
    slot_id: SlotId | None = None
    symbol: Symbol | None = None
    contract_id: ContractId | None = None
    unrealized_pnl: float = 0.0
    realized_pnl: float = 0.0
    tags: dict[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.size < 0:
            raise ValueError("size must be non-negative")
        if self.size == 0 and self.average_price != 0.0:
            raise ValueError("average_price=0.0")
        if self.contract_id is None and self.symbol is not None:
            object.__setattr__(self, "contract_id", ContractId(self.symbol))
        elif self.symbol is None and self.contract_id is not None:
            object.__setattr__(self, "symbol", Symbol(self.contract_id))

    @property
    def signed_size(self) -> int:
        return self.direction.signed_size(self.size)

    @property
    def is_flat(self) -> bool:
        return self.size == 0

    @property
    def is_long(self) -> bool:
        return self.direction.is_long


# ---------------------------------------------------------------------------
# Risk
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class RiskCheck:
    """Result of a risk-guard pre-flight check."""

    allow: bool
    reason: str = ""
    limit_hit: str | None = None
    max_qty: int = 0
    metadata: dict[str, Any] = field(default_factory=dict)

    @property
    def denied(self) -> bool:
        return not self.allow


__all__ = [
    "AccountId",
    "AccountSnapshot",
    "Bar",
    "CancelResult",
    "CloseResult",
    "ContractId",
    "Direction",
    "EntryOrderSpec",
    "Fill",
    "FillEvent",
    "FillId",
    "IndicatorTrigger",
    "ModifyResult",
    "OrderId",
    "OrderIntent",
    "OrderResult",
    "OrderSide",
    "OrderStatus",
    "OrderType",
    "OrderUpdate",
    "Position",
    "PositionSnapshot",
    "Price",
    "Quantity",
    "Quote",
    "ReentryPlan",
    "RiskCheck",
    "Side",
    "SlotId",
    "StopLevel",
    "StopPlan",
    "Symbol",
    "TargetLevel",
    "TargetPlan",
    "TimeInForce",
    "TrailingConfig",
    "WorkingOrder",
]
