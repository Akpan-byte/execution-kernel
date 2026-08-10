# CHANGE_SUMMARY
# 2026-08-09  kilo
#   - Created execution_kernel.broker.tradovate stub.
# 2026-08-10  qa-agent
#   - Converted the stub from a frozen dataclass into a regular class so it
#     correctly implements the ``BrokerAdapter`` ABC without dataclass/ABC
#     conflicts.
#   - Added full type annotations and an async-generator ``on_event`` signature
#     matching ``BrokerAdapter``.
# WHY: Future Tradovate adapter development needs a valid, type-checkable
#      skeleton; the previous stub failed mypy and did not satisfy the ABC.

"""Tradovate broker adapter (future)."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from typing import TYPE_CHECKING

from execution_kernel.broker.adapter import BrokerAdapter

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


class TradovateAdapter(BrokerAdapter):
    """BrokerAdapter implementation for Tradovate (future)."""

    async def connect(self) -> None:
        """Establish connection to Tradovate."""
        raise NotImplementedError

    async def place_order(self, intent: OrderIntent) -> OrderResult:
        """Place an order with Tradovate."""
        raise NotImplementedError

    async def modify_order(
        self, order_id: str | OrderId, update: OrderUpdate
    ) -> ModifyResult:
        """Modify an existing working order."""
        raise NotImplementedError

    async def cancel_order(self, order_id: str | OrderId) -> CancelResult:
        """Cancel a working order."""
        raise NotImplementedError

    async def get_positions(self, account: str | AccountId) -> list[PositionSnapshot]:
        """Return current positions for the account."""
        raise NotImplementedError

    async def get_orders(self, account: str | AccountId) -> list[WorkingOrder]:
        """Return current working orders for the account."""
        raise NotImplementedError

    async def close_position(
        self, account: str | AccountId, symbol: str | Symbol
    ) -> CloseResult:
        """Flatten the position for the given account and symbol."""
        raise NotImplementedError

    async def on_event(self) -> AsyncGenerator[BrokerEvent, None]:
        """Yield broker events from the Tradovate feed."""
        yield  # type: ignore[misc]


__all__ = ["TradovateAdapter"]
