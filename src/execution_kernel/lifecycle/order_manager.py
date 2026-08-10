# CHANGE_SUMMARY
# 2026-08-10  kilo
#   - Registered both ``idempotency_key`` and ``custom_tag`` in
#     ``_pending_intent_slots`` during ``place_order`` so fill events that arrive
#     before the broker response can be correlated regardless of whether the
#     adapter echoes the stable idempotency key or the unique broker-facing tag.
# 2026-08-10  kilo
#   - Added get_working_order(order_id) so the kernel can resolve the slot that
#     owns an order before the working-order book is mutated by a terminal fill.
# 2026-08-10  swarm_impl
#   - Added remove_working_order() so the reconciler can purge stale internal
#     orders that the broker no longer reports.
# WHY: Two-way order reconciliation requires both canceling unknown broker
#      orders and dropping internal orders that have silently disappeared.
# 2026-08-09  kilo
#   - Implemented OrderManager with idempotency and OCO registration.
# 2026-08-09  opencode
#   - Populated _working_orders so the manager actually tracks live orders.
#   - On successful placement a WorkingOrder is created and stored.
#   - On cancel/fill/reject/status updates the working-order book is updated.
#   - Added working_orders_for(account_id) for reconciler integration.
# 2026-08-10  qa-agent
#   - Hardened place_order to require a truthy order_id before writing state.
#   - Added explicit type casts for WorkingOrder construction (mypy strict).
#   - Updated local WorkingOrder on successful modify_order.
#   - Treated OrderFilled with remaining_qty > 0 as PARTIAL instead of terminal.
#   - Cleared OCO registry entries when orders reach terminal/cancelled state.
# WHY: Prevents None-keyed working orders, stale prices after modify, and
#      premature removal of partially-filled orders during partial-fill events.
# 2026-08-10  qa-agent
#   - cancel_order no longer removes the working order from _working_orders on
#     RPC success; the book is updated only when an OrderCancelled broker event
#     arrives via on_broker_event().
# WHY: Broker-authoritative state means the order is not terminal until the
#      broker says so; a successful cancel RPC can still fail or race with a fill.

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
    AccountId,
    CancelResult,
    ModifyResult,
    OrderIntent,
    OrderResult,
    OrderSide,
    OrderStatus,
    OrderType,
    OrderUpdate,
    SlotId,
    Symbol,
    WorkingOrder,
)


@dataclass(slots=True)
class OrderManager:
    """Manages the lifecycle of working orders."""

    kernel_id: str = ""
    _placed_intents: set[str] = field(default_factory=set)
    _working_orders: dict[str, WorkingOrder] = field(default_factory=dict)
    _pending_intent_slots: dict[str, str] = field(default_factory=dict)
    _terminal_order_ids: set[str] = field(default_factory=set)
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
        slot_id = intent.tags.get("slot_id") if intent.tags else None
        return WorkingOrder(
            order_id=order_id,
            account_id=AccountId(str(intent.account_id)),
            status=OrderStatus.OPEN,
            order_type=OrderManager._resolve_order_type(intent.order_type),
            side=OrderManager._resolve_side(intent.side),
            qty=intent.qty or 0,
            symbol=Symbol(str(intent.symbol)) if intent.symbol is not None else None,
            limit_price=intent.limit_price,
            stop_price=intent.stop_price,
            slot_id=SlotId(str(slot_id)) if slot_id is not None else None,
            custom_tag=intent.custom_tag,
        )

    async def place_order(self, intent: OrderIntent, broker: Any) -> OrderResult:
        """Place an order idempotently.

        Register a pending slot correlation before the broker await so that a
        fill event that arrives during the placement window can still resolve
        its owning slot.  If a terminal event already removed the working order
        by the time the broker response returns, skip resurrecting it.
        """
        intent_hash = self._hash_intent(intent)
        if intent_hash in self._placed_intents:
            return OrderResult(success=True, order_id=None, error_message="Idempotent skip")

        slot_id = intent.tags.get("slot_id") if intent.tags else None
        if slot_id is not None and intent.idempotency_key:
            self._pending_intent_slots[intent.idempotency_key] = str(slot_id)
            # The broker echoes custom_tag back in fill events, so also map the
            # broker-facing tag to the slot for fill correlation.
            if intent.custom_tag and intent.custom_tag != intent.idempotency_key:
                self._pending_intent_slots[intent.custom_tag] = str(slot_id)

        result: OrderResult = await broker.place_order(intent)

        if intent.idempotency_key:
            self._pending_intent_slots.pop(intent.idempotency_key, None)
        if intent.custom_tag and intent.custom_tag != intent.idempotency_key:
            self._pending_intent_slots.pop(intent.custom_tag, None)

        if result.success and result.order_id:
            order_id = str(result.order_id)
            self._placed_intents.add(intent_hash)
            if order_id not in self._terminal_order_ids:
                self._working_orders[order_id] = self._working_order_from_intent(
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
        """Cancel an order via broker.

        The local working-order book is only updated when the broker emits an
        OrderCancelled event (on_broker_event), not when the cancel RPC returns
        success, so the kernel never hallucinates a terminal state ahead of truth.
        """
        result: CancelResult = await broker.cancel_order(order_id)
        return result

    async def modify_order(self, order_id: str, update: OrderUpdate, broker: Any) -> ModifyResult:
        """Modify an order via broker and refresh local state on success."""
        result: ModifyResult = await broker.modify_order(order_id, update)
        if result.success and result.order_id:
            existing = self._working_orders.get(str(result.order_id))
            if existing is not None:
                updated = WorkingOrder(
                    order_id=existing.order_id,
                    account_id=existing.account_id,
                    status=existing.status,
                    order_type=existing.order_type,
                    side=existing.side,
                    qty=update.qty if update.qty is not None else existing.qty,
                    filled_qty=existing.filled_qty,
                    symbol=existing.symbol,
                    limit_price=(
                        update.limit_price
                        if update.limit_price is not None
                        else existing.limit_price
                    ),
                    stop_price=(
                        update.stop_price
                        if update.stop_price is not None
                        else existing.stop_price
                    ),
                    filled_price=existing.filled_price,
                    slot_id=existing.slot_id,
                    custom_tag=existing.custom_tag,
                )
                self._working_orders[str(result.order_id)] = updated
        return result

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
        """Update internal order state from broker events.

        Partial fills are kept in the working book until the broker reports no
        remaining quantity, matching the broker-authoritative model.
        """
        if isinstance(event, OrderFilled):
            order_id = str(event.broker_order_id)
            order = self._working_orders.get(order_id)
            if order is None:
                # The fill may have arrived before the broker response returned.
                # Mark the order terminal so place_order does not resurrect it.
                self._terminal_order_ids.add(order_id)
                return
            # Treat fills with remaining quantity as partial and keep tracking.
            if event.remaining_qty is not None and event.remaining_qty > 0:
                new_filled = event.fill_qty if event.fill_qty is not None else order.filled_qty
                updated = WorkingOrder(
                    order_id=order.order_id,
                    account_id=order.account_id,
                    status=OrderStatus.PARTIAL,
                    order_type=order.order_type,
                    side=order.side,
                    qty=order.qty,
                    filled_qty=new_filled,
                    symbol=order.symbol,
                    limit_price=order.limit_price,
                    stop_price=order.stop_price,
                    filled_price=event.fill_price
                    if event.fill_price is not None
                    else order.filled_price,
                    slot_id=order.slot_id,
                    custom_tag=order.custom_tag,
                )
                self._working_orders[order_id] = updated
            else:
                self._working_orders.pop(order_id, None)
                self.oco_registry.remove(order_id)
            return

        if isinstance(event, (OrderCancelled, OrderReject)):
            order_id = str(event.broker_order_id)
            self._working_orders.pop(order_id, None)
            self.oco_registry.remove(order_id)
            self._terminal_order_ids.add(order_id)
            return

        if isinstance(event, OrderStatusUpdated):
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
                limit_price=event.limit_price
                if event.limit_price is not None
                else order.limit_price,
                stop_price=event.stop_price
                if event.stop_price is not None
                else order.stop_price,
                filled_price=order.filled_price,
                slot_id=order.slot_id,
                custom_tag=order.custom_tag,
            )
            if new_status.is_terminal:
                self._working_orders.pop(order_id, None)
                self.oco_registry.remove(order_id)
            else:
                self._working_orders[order_id] = updated

    def get_working_order(self, order_id: str) -> WorkingOrder | None:
        """Return a single working order by broker order id, if known."""
        return self._working_orders.get(str(order_id))

    def get_pending_slot_id(self, idempotency_key: str) -> str | None:
        """Return the slot_id registered for an in-flight intent, if any."""
        return self._pending_intent_slots.get(idempotency_key)

    def get_working_orders(self, slot_id: str) -> list[WorkingOrder]:
        """Return all working orders for a given slot_id."""
        return [o for o in self._working_orders.values() if o.slot_id == slot_id]

    def working_orders_for(self, account_id: str) -> list[WorkingOrder]:
        """Return all working orders for an account."""
        return [
            o for o in self._working_orders.values() if str(o.account_id) == str(account_id)
        ]

    def remove_working_order(self, order_id: str) -> bool:
        """Remove a working order from the internal book.

        Used by the reconciler when the broker no longer reports the order.
        """
        key = str(order_id)
        if key not in self._working_orders:
            return False
        self._working_orders.pop(key, None)
        self.oco_registry.remove(key)
        return True


__all__ = ["OrderManager"]
