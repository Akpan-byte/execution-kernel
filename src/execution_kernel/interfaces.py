# CHANGE_SUMMARY
# 2026-08-09  kilo
#   - Created execution_kernel.interfaces with adapter ABCs and command/result
#     dataclasses.
# 2026-08-09  coder
#   - Replaced local definitions of OrderIntent, OrderUpdate, OrderResult, and
#     CloseResult with imports from execution_kernel.types (the canonical source).
#   - Kept ModifyResult, CancelResult, and SubscribeResult defined here because
#     they are interface-specific and not duplicated in types.py.
# 2026-08-09  coder
#   - Moved ModifyResult and CancelResult definitions to execution_kernel.types.
#   - Moved BrokerAdapter ABC to execution_kernel.broker.adapter.
#   - Kept interfaces.py re-exporting BrokerAdapter, CancelResult, ModifyResult,
#     and SubscribeResult so existing imports remain valid.
# 2026-08-09  coder
#   - Restored BrokerAdapter as a re-export from execution_kernel.broker.adapter.
#   - broker.adapter sources all its signatures from execution_kernel.types, so
#     there is no circular import between interfaces.py and broker.adapter.
# 2026-08-10  qa-agent
#   - Kept the ``yield`` placeholder in ``MarketDataAdapter.on_event`` and added
#     ``# type: ignore[misc]`` so mypy accepts the abstract async generator.
# 2026-08-10  qa-agent
#   - Moved the ``BrokerAdapter`` re-export to the top-level import block so
#     ruff no longer reports E402 (module-level import not at top of file).
# WHY: A bare ``yield`` preserves the async-generator return type for subclasses;
#     ``...`` would make the base method a coroutine and break overrides.

"""Abstract adapter interfaces for the execution kernel.

This module is pure-Python: it does not import broker SDKs. Concrete
implementations live in ``broker/``, ``feed/``, and ``strategy/``.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import AsyncGenerator
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

# The canonical BrokerAdapter ABC lives in execution_kernel.broker.adapter so
# it can source all method signatures from execution_kernel.types without a
# circular import.  interfaces.py re-exports it for backwards compatibility.
from execution_kernel.broker.adapter import BrokerAdapter

if TYPE_CHECKING:
    from execution_kernel.events import BrokerEvent
    from execution_kernel.strategy.commands import StrategyCommand
    from execution_kernel.types import Bar, Quote

from execution_kernel.types import (
    CancelResult,
    CloseResult,
    ModifyResult,
    OrderIntent,
    OrderResult,
    OrderUpdate,
)

# ---------------------------------------------------------------------------
# Interface-specific command / result dataclasses
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class SubscribeResult:
    """Result of a market-data subscription request."""

    success: bool
    subscription_id: str | None = None
    error_message: str | None = None


# ---------------------------------------------------------------------------
# Adapter ABCs
# ---------------------------------------------------------------------------


class MarketDataAdapter(ABC):
    """Broker-agnostic contract for market data subscriptions."""

    @property
    @abstractmethod
    def name(self) -> str:
        """Human-readable adapter name."""

    @abstractmethod
    async def connect(self) -> None:
        """Establish connection to the market data feed."""

    @abstractmethod
    async def subscribe(self, symbol: str) -> SubscribeResult:
        """Subscribe to market data for ``symbol``."""

    @abstractmethod
    async def unsubscribe(self, symbol: str) -> None:
        """Unsubscribe from market data for ``symbol``."""

    @abstractmethod
    async def on_event(self) -> AsyncGenerator[BrokerEvent, None]:
        """Yield market data events."""
        yield  # type: ignore[misc]  # pragma: no cover


class StrategyContext(ABC):
    """Context object passed to strategy adapters during callbacks."""

    @property
    @abstractmethod
    def slot_id(self) -> str:
        """Return the strategy slot identifier."""

    @abstractmethod
    async def get_position(self) -> Any:
        """Return the current position for this slot, if any."""

    @abstractmethod
    async def get_orders(self) -> list[Any]:
        """Return working orders attributed to this slot."""


class StrategyAdapter(ABC):
    """Strategy-agnostic contract for trading logic."""

    @property
    @abstractmethod
    def tag(self) -> str:
        """Unique strategy tag used for attribution and logging."""

    @abstractmethod
    async def on_bar(self, bar: Bar, ctx: StrategyContext) -> list[StrategyCommand]:
        """React to a bar and emit strategy events."""

    @abstractmethod
    async def on_quote(self, quote: Quote, ctx: StrategyContext) -> list[StrategyCommand]:
        """React to a quote and emit strategy events."""

    @abstractmethod
    async def on_fill(self, fill: Any, ctx: StrategyContext) -> list[StrategyCommand]:
        """React to a fill and emit strategy events."""

    @abstractmethod
    async def on_position_update(
        self, position: Any, ctx: StrategyContext
    ) -> list[StrategyCommand]:
        """React to a position update and emit strategy events."""


__all__ = [
    "BrokerAdapter",
    "CancelResult",
    "CloseResult",
    "MarketDataAdapter",
    "ModifyResult",
    "OrderIntent",
    "OrderResult",
    "OrderUpdate",
    "StrategyAdapter",
    "StrategyContext",
    "SubscribeResult",
]
