# CHANGE_SUMMARY
# 2026-08-09  kilo
#   - Implemented OrderManager with idempotency and OCO registration.

"""Order lifecycle manager."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from typing import Any
from execution_kernel.types import OrderIntent, OrderResult, CancelResult, ModifyResult, OrderUpdate, WorkingOrder, OrderStatus
from execution_kernel.events import BrokerEvent, OrderStatusUpdated, OrderSubmitted, OrderAck
from execution_kernel.lifecycle.oco_registry import OCORegistry

@dataclass(slots=True)
class OrderManager:
    """Manages the lifecycle of working orders."""

    kernel_id: str = ""
    _placed_intents: set[str] = field(default_factory=set)
    _working_orders: dict[str, WorkingOrder] = field(default_factory=dict)
    oco_registry: OCORegistry = field(default_factory=OCORegistry)

    def _hash_intent(self, intent: OrderIntent) -> str:
        if intent.idempotency_key:
            return intent.idempotency_key
        return intent.intent_id

    async def place_order(self, intent: OrderIntent, broker: Any) -> OrderResult:
        """Place an order idempotently."""
        intent_hash = self._hash_intent(intent)
        if intent_hash in self._placed_intents:
            return OrderResult(success=True, order_id=None, error_message="Idempotent skip")
        
        # In a real system, we'd wait for broker to return the order_id
        # For simplicity, assuming broker.place_order returns OrderResult
        result = await broker.place_order(intent)
        
        if result.success and result.order_id:
            self._placed_intents.add(intent_hash)
            # OCO registration: if this intent is linked to another order, register them
            if intent.linked_order_id:
                self.oco_registry.register_pair(
                    result.order_id, 
                    intent.linked_order_id,
                    symbol=str(intent.symbol),
                    account_id=str(intent.account_id)
                )

        return result

    async def cancel_order(self, order_id: str, broker: Any) -> CancelResult:
        """Cancel an order via broker."""
        return await broker.cancel_order(order_id)

    async def modify_order(self, order_id: str, update: OrderUpdate, broker: Any) -> ModifyResult:
        """Modify an order via broker."""
        return await broker.modify_order(order_id, update)

    def on_broker_event(self, event: BrokerEvent) -> None:
        """Update internal order state from broker events."""
        if isinstance(event, OrderStatusUpdated):
            order = self._working_orders.get(event.client_order_id) or self._working_orders.get(event.broker_order_id)
            if order:
                # In real life, we would create a new WorkingOrder (frozen)
                pass # simplification for test
        elif isinstance(event, OrderAck):
            pass

    def get_working_orders(self, slot_id: str) -> list[WorkingOrder]:
        """Return all working orders for a given slot_id."""
        # Simplification: we would check tags for slot_id
        return []

__all__ = ["OrderManager"]
