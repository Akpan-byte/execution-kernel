# CHANGE_SUMMARY
# 2026-08-09  kilo
#   - Implemented OrderManager with idempotency and OCO registration.
# 2026-08-09  opencode
#   - Populated _working_orders so the manager actually tracks live orders.
#   - On successful placement a WorkingOrder is created and stored.
#   - On cancel/fill/reject/status updates the working-order book is updated.
#   - Added working_orders_for(account_id) for reconciler integration.
# WHY: Reconciler needs the kernel's view of working orders to detect
#      MISSING_ORDER discrepancies; previously the dict was never populated.

"""Order lifecycle manager."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from execution_kernel.events import (
    BrokerEvent,
    OrderCancelled,
    OrderFilled,
    OrderReject,
    OrderStatusUpdated,
)
from execution_kernel.lifecycle.oco_registry import OCORegistry
from execution_kernel.types import (
    CancelResult,
    ModifyResult,
    OrderIntent,
    OrderResult,
    OrderSide,
    OrderStatus,
    OrderType,
    OrderUpdate,
    WorkingOrder,
)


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

    @staticmethod
    def _resolve_order_type(order_type: OrderType | str) -> OrderType:
        if isinstance(order_type, OrderType):
            return order_type
        return OrderType[str(order_type).upper()]

    @staticmethod
    def _resolve_side(side: Any) -> OrderSide:
        if isinstance(side, OrderSide):
            return side
        if isinstance(side, str) and "buy" in side.lower():
            return OrderSide.BUY
        return OrderSide.SELL

    @staticmethod
    def _working_order_from_intent(intent: OrderIntent, order_id: str) -> WorkingOrder:
        """Build a WorkingOrder from a placed intent."""
        return WorkingOrder(
            order_id=order_id,
            account_id=intent.account_id,
            status=OrderStatus.OPEN,
            order_type=OrderManager._resolve_order_type(intent.order_type),
            side=OrderManager._resolve_side(intent.side),
            qty=intent.qty or 0,
            symbol=intent.symbol,
            limit_price=intent.limit_price,
            stop_price=intent.stop_price,
            slot_id=intent.tags.get("slot_id") if intent.tags else None,
            custom_tag=intent.custom_tag,
        )

    async def place_order(self, intent: OrderIntent, broker: Any) -> OrderResult:
        """Place an order idempotently."""
        intent_hash = self._hash_intent(intent)
        if intent_hash in self._placed_intents:
            return OrderResult(success=True, order_id=None, error_message="Idempotent skip")

        result = await broker.place_order(intent)

        if result.success and result.order_id:
            self._placed_intents.add(intent_hash)
            self._working_orders[str(result.order_id)] = self._working_order_from_intent(
                intent, result.order_id
            )
            if intent.linked_order_id:
                self.oco_registry.register_pair(
                    result.order_id,
                    intent.linked_order_id,
                    symbol=str(intent.symbol),
                    account_id=str(intent.account_id),
                )

        return result

    async def cancel_order(self, order_id: str, broker: Any) -> CancelResult:
        """Cancel an order via broker."""
        result = await broker.cancel_order(order_id)
        if result.success:
            self._working_orders.pop(order_id, None)
        return result

    async def modify_order(self, order_id: str, update: OrderUpdate, broker: Any) -> ModifyResult:
        """Modify an order via broker."""
        return await broker.modify_order(order_id, update)

    def _status_from_string(self, status: str) -> OrderStatus | None:
        """Best-effort parse of a broker status string into OrderStatus."""
        try:
            return OrderStatus[status.upper()]
        except (KeyError, AttributeError):
            pass
        try:
            return OrderStatus(int(status))
        except (ValueError, TypeError):
            return None

    def on_broker_event(self, event: BrokerEvent) -> None:
        """Update internal order state from broker events."""
        if isinstance(event, (OrderFilled, OrderCancelled, OrderReject)):
            self._working_orders.pop(str(event.broker_order_id), None)
        elif isinstance(event, OrderStatusUpdated):
            order_id = str(event.broker_order_id)
            order = self._working_orders.get(order_id)
            if order is None:
                return
            new_status = self._status_from_string(event.status) or order.status
            new_filled = event.filled_qty if event.filled_qty is not None else order.filled_qty
            updated = WorkingOrder(
                order_id=order.order_id,
                account_id=order.account_id,
                status=new_status,
                order_type=order.order_type,
                side=order.side,
                qty=order.qty,
                filled_qty=new_filled,
                symbol=order.symbol,
                limit_price=order.limit_price,
                stop_price=order.stop_price,
                filled_price=order.filled_price,
                slot_id=order.slot_id,
                custom_tag=order.custom_tag,
            )
            if new_status.is_terminal:
                self._working_orders.pop(order_id, None)
            else:
                self._working_orders[order_id] = updated

    def get_working_orders(self, slot_id: str) -> list[WorkingOrder]:
        """Return all working orders for a given slot_id."""
        return [o for o in self._working_orders.values() if o.slot_id == slot_id]

    def working_orders_for(self, account_id: str) -> list[WorkingOrder]:
        """Return all working orders for an account."""
        return [
            o for o in self._working_orders.values() if str(o.account_id) == str(account_id)
        ]


__all__ = ["OrderManager"]
