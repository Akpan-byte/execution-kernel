# CHANGE_SUMMARY
# 2026-08-09  kilo
#   - Created execution_kernel.broker.tradovate stub.
# WHY: Tradovate adapter is planned for a future phase.

"""Tradovate broker adapter (future)."""

from __future__ import annotations

from dataclasses import dataclass

from execution_kernel.interfaces import BrokerAdapter


@dataclass(frozen=True, slots=True)
class TradovateAdapter(BrokerAdapter):
    """BrokerAdapter implementation for Tradovate (future)."""

    async def connect(self) -> None:
        raise NotImplementedError

    async def place_order(self, intent):
        raise NotImplementedError

    async def modify_order(self, order_id, update):
        raise NotImplementedError

    async def cancel_order(self, order_id):
        raise NotImplementedError

    async def get_positions(self, account):
        raise NotImplementedError

    async def get_orders(self, account):
        raise NotImplementedError

    async def close_position(self, account, symbol):
        raise NotImplementedError

    def on_event(self):
        raise NotImplementedError


__all__ = ["TradovateAdapter"]
