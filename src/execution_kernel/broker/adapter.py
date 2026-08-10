# CHANGE_SUMMARY
# 2026-08-09  kilo
#   - Created execution_kernel.broker.adapter re-export stub.
# 2026-08-09  coder
#   - Moved the canonical ``BrokerAdapter`` ABC here from interfaces.py.
#   - Sourced result dataclasses from ``execution_kernel.types`` to keep this
#     module independent of ``interfaces.py`` and avoid circular imports.
# WHY: The broker package needs a type-safe base class.  Defining it here and
#      importing only from ``types.py`` breaks the import cycle between
#      ``interfaces.py`` and ``broker.adapter``.

"""Broker adapter entry point and abstract base class."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import AsyncGenerator
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from execution_kernel.events import BrokerEvent

from execution_kernel.types import (
    AccountId,
    CancelResult,
    CloseResult,
    ModifyResult,
    OrderId,
    OrderIntent,
    OrderResult,
    OrderUpdate,
    PositionSnapshot,
    Symbol,
    WorkingOrder,
)


class BrokerAdapter(ABC):
    """Broker-agnostic contract for order and position operations."""

    @abstractmethod
    async def connect(self) -> None:
        """Establish connection to the broker."""

    @abstractmethod
    async def place_order(self, intent: OrderIntent) -> OrderResult:
        """Place a new order."""

    @abstractmethod
    async def modify_order(
        self, order_id: str | OrderId, update: OrderUpdate
    ) -> ModifyResult:
        """Modify an existing working order."""

    @abstractmethod
    async def cancel_order(self, order_id: str | OrderId) -> CancelResult:
        """Cancel a working order."""

    @abstractmethod
    async def get_positions(self, account: str | AccountId) -> list[PositionSnapshot]:
        """Return current broker positions for the account."""

    @abstractmethod
    async def get_orders(self, account: str | AccountId) -> list[WorkingOrder]:
        """Return current broker working orders for the account."""

    @abstractmethod
    async def close_position(
        self, account: str | AccountId, symbol: str | Symbol
    ) -> CloseResult:
        """Flatten the position for the given account and symbol."""

    @abstractmethod
    async def on_event(self) -> AsyncGenerator["BrokerEvent", None]:
        """Yield broker events (fills, cancels, position updates)."""
        yield  # pragma: no cover


__all__ = ["BrokerAdapter"]
