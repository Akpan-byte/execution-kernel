# CHANGE_SUMMARY
# 2026-08-09  opencode
#   - Fixed symbol-level close_position: cancels only working orders for the
#     requested (account_id, symbol) and closes only that symbol's position.
#     Internal positions are now keyed by "account:symbol".
#   - Fixed weighted average price in _fill_order when adding to an existing
#     same-side position: new_avg = (pos.size * pos.average_price + qty * price)
#     / new_size.
#   - Added STOP_LIMIT handling in set_price. Buy stop-limit triggers when
#     mid >= stop_price and fills when mid <= limit_price; sell stop-limit
#     triggers when mid <= stop_price and fills when mid >= limit_price. A
#     missing limit_price is treated as STOP_MARKET.
# WHY: close_position was account-wide, average price was reset on every add,
#      and STOP_LIMIT orders were ignored by the price engine.
#
# 2026-08-09  opencode
#   - Fixed PaperBrokerAdapter to round-trip the kernel slot_id: the intent's
#     tags["slot_id"] is stored on the WorkingOrder and re-emitted on every
#     FillEvent so ExecutionKernel.on_fill can ack the owning slot in the full
#     BarFeeder -> KernelRunner -> PaperBroker -> kernel path.
# WHY: Phase 12 E2E dry-run showed fills were dropped because the slot tag was
#      lost between place_order and _fill_order (slot stayed ENTERING forever).
#
# 2026-08-09  kilo
#   - Created paper.py with the original simulated broker adapter.

"""Simulated paper broker adapter for regression tests and dry runs."""

import asyncio
import uuid
from collections.abc import AsyncGenerator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from execution_kernel.events import (
    BrokerEvent,
    OrderAck,
    OrderCancelled,
    OrderFilled,
)
from execution_kernel.events import FillEvent as BrokerFillEvent
from execution_kernel.interfaces import (
    BrokerAdapter,
    CancelResult,
    CloseResult,
    ModifyResult,
    OrderIntent,
    OrderResult,
    OrderUpdate,
)
from execution_kernel.types import (
    Direction,
    FillEvent,
    OrderSide,
    OrderStatus,
    OrderType,
    PositionSnapshot,
    WorkingOrder,
)


@dataclass(slots=True)
class PaperBrokerAdapter(BrokerAdapter):
    """Simulated broker adapter for paper trading and regression tests."""

    slippage_ticks: int = 0
    latency_ms: int = 0
    fill_probability: float = 1.0
    oco_race_delay_ms: int = 0

    _orders: dict[str, WorkingOrder] = field(default_factory=dict)
    _positions: dict[str, PositionSnapshot] = field(default_factory=dict)
    _event_queue: asyncio.Queue = field(default_factory=asyncio.Queue)
    _mid_price: float = 0.0
    _connected: bool = False

    async def connect(self) -> None:
        """Set the broker as connected."""
        self._connected = True

    @staticmethod
    def _position_key(account_id: str, symbol: str) -> str:
        """Return the internal key for an account+symbol position."""
        return f"{account_id}:{symbol}"

    def set_price(self, bid: float, ask: float) -> None:
        """Update market price to trigger limit/stop orders."""
        self._mid_price = (bid + ask) / 2.0
        # Check limit/stop orders
        for order_id, order in list(self._orders.items()):
            if not order.is_working:
                continue
            if order.order_type == OrderType.LIMIT:
                # simplistic cross check
                cross = (
                    (order.is_buy and self._mid_price <= order.limit_price)
                    or (not order.is_buy and self._mid_price >= order.limit_price)
                )
                if cross:
                    asyncio.create_task(self._fill_order(order_id, order.limit_price, order.qty))
            elif order.order_type == OrderType.STOP_MARKET:
                cross = (
                    (order.is_buy and self._mid_price >= order.stop_price)
                    or (not order.is_buy and self._mid_price <= order.stop_price)
                )
                if cross:
                    asyncio.create_task(self._fill_order(order_id, order.stop_price, order.qty))
            elif order.order_type == OrderType.STOP_LIMIT:
                if order.limit_price is None:
                    # Treat as a plain stop-market order.
                    cross = (
                        (order.is_buy and self._mid_price >= order.stop_price)
                        or (not order.is_buy and self._mid_price <= order.stop_price)
                    )
                    fill_price = order.stop_price
                else:
                    triggered = (
                        (order.is_buy and self._mid_price >= order.stop_price)
                        or (not order.is_buy and self._mid_price <= order.stop_price)
                    )
                    cross = triggered and (
                        (order.is_buy and self._mid_price <= order.limit_price)
                        or (not order.is_buy and self._mid_price >= order.limit_price)
                    )
                    fill_price = order.limit_price
                if cross:
                    asyncio.create_task(self._fill_order(order_id, fill_price, order.qty))

    async def _fill_order(self, order_id: str, price: float, qty: int) -> None:
        if order_id not in self._orders:
            return
        order = self._orders[order_id]
        if not order.is_working:
            return

        # update order
        slot_id = order.slot_id

        updated_order = WorkingOrder(
            order_id=order.order_id,
            account_id=order.account_id,
            status=OrderStatus.FILLED,
            order_type=order.order_type,
            side=order.side,
            qty=order.qty,
            filled_qty=qty,
            limit_price=order.limit_price,
            stop_price=order.stop_price,
            filled_price=price,
            symbol=order.symbol,
            slot_id=slot_id,
        )
        self._orders[order_id] = updated_order

        # emit fill event
        fill_id = str(uuid.uuid4())
        fill = FillEvent(
            fill_id=fill_id,
            order_id=order.order_id,
            account_id=order.account_id,
            side=order.side,
            qty=qty,
            price=price,
            timestamp=datetime.now(UTC),
            symbol=order.symbol,
            tags={"slot_id": slot_id} if slot_id else None,
        )
        await self._event_queue.put(BrokerFillEvent(fill=fill))
        await self._event_queue.put(OrderFilled(
            broker_order_id=order_id,
            fill_id=fill_id,
            symbol=str(order.symbol),
            side=str(order.side),
            fill_qty=qty,
            fill_price=price
        ))

        # update position
        dir_val = Direction.LONG if order.is_buy else Direction.SHORT
        pos_key = self._position_key(str(order.account_id), str(order.symbol))
        if pos_key not in self._positions:
            self._positions[pos_key] = PositionSnapshot(
                account_id=order.account_id,
                direction=dir_val,
                size=qty,
                average_price=price,
                symbol=order.symbol
            )
        else:
            pos = self._positions[pos_key]
            # simplified position logic
            if pos.direction == dir_val:
                new_size = pos.size + qty
                new_avg = (
                    (pos.size * pos.average_price + qty * price) / new_size
                    if new_size > 0
                    else price
                )
                self._positions[pos_key] = PositionSnapshot(
                    account_id=order.account_id,
                    direction=dir_val,
                    size=new_size,
                    average_price=new_avg,
                    symbol=order.symbol
                )
            else:
                if qty >= pos.size:
                    new_size = qty - pos.size
                    self._positions[pos_key] = PositionSnapshot(
                        account_id=order.account_id,
                        direction=dir_val if new_size > 0 else Direction.LONG,
                        size=new_size,
                        average_price=price if new_size > 0 else 0.0,
                        symbol=order.symbol
                    )
                else:
                    self._positions[pos_key] = PositionSnapshot(
                        account_id=order.account_id,
                        direction=pos.direction,
                        size=pos.size - qty,
                        average_price=pos.average_price,
                        symbol=order.symbol
                    )

    async def place_order(self, intent: OrderIntent) -> OrderResult:
        """Place an order in the simulated book and emit an ack."""
        if self.latency_ms > 0:
            await asyncio.sleep(self.latency_ms / 1000.0)

        order_id = str(uuid.uuid4())
        order_type_enum = (
            intent.order_type
            if isinstance(intent.order_type, OrderType)
            else OrderType[str(intent.order_type).upper()]
        )
        order_side_enum = (
            intent.side
            if isinstance(intent.side, OrderSide)
            else OrderSide.BUY if "buy" in str(intent.side).lower() else OrderSide.SELL
        )

        order = WorkingOrder(
            order_id=order_id,
            account_id=intent.account_id,
            status=OrderStatus.OPEN,
            order_type=order_type_enum,
            side=order_side_enum,
            qty=intent.qty or 0,
            symbol=intent.symbol,
            limit_price=intent.limit_price,
            stop_price=intent.stop_price,
            slot_id=intent.tags.get("slot_id") if intent.tags else None,
        )
        self._orders[order_id] = order
        await self._event_queue.put(OrderAck(order_id=order_id))

        if order_type_enum == OrderType.MARKET:
            asyncio.create_task(self._fill_order(order_id, self._mid_price, order.qty))

        return OrderResult(success=True, order_id=order_id)

    async def modify_order(self, order_id: str, update: OrderUpdate) -> ModifyResult:
        """Modify a working order in the simulated book."""
        if order_id not in self._orders:
            return ModifyResult(success=False, error_message="Order not found")
        order = self._orders[order_id]
        new_order = WorkingOrder(
            order_id=order.order_id,
            account_id=order.account_id,
            status=order.status,
            order_type=order.order_type,
            side=order.side,
            qty=update.qty if update.qty is not None else order.qty,
            symbol=order.symbol,
            limit_price=update.limit_price if update.limit_price is not None else order.limit_price,
            stop_price=update.stop_price if update.stop_price is not None else order.stop_price
        )
        self._orders[order_id] = new_order
        return ModifyResult(success=True, order_id=order_id)

    async def cancel_order(self, order_id: str) -> CancelResult:
        """Cancel a working order, simulating an optional OCO race delay."""
        if order_id not in self._orders:
            return CancelResult(success=False, error_message="Order not found")
        order = self._orders[order_id]
        if not order.is_working:
            return CancelResult(success=True, was_already_terminal=True)

        # For OCO race simulation
        if self.oco_race_delay_ms > 0:
            await asyncio.sleep(self.oco_race_delay_ms / 1000.0)

        new_order = WorkingOrder(
            order_id=order.order_id,
            account_id=order.account_id,
            status=OrderStatus.CANCELLED,
            order_type=order.order_type,
            side=order.side,
            qty=order.qty,
            symbol=order.symbol,
            limit_price=order.limit_price,
            stop_price=order.stop_price
        )
        self._orders[order_id] = new_order
        await self._event_queue.put(OrderCancelled(broker_order_id=order_id))
        return CancelResult(success=True, order_id=order_id)

    async def get_positions(self, account: str) -> list[Any]:
        """Return broker-side positions for an account."""
        return [
            pos
            for pos in self._positions.values()
            if str(pos.account_id) == str(account) and pos.size > 0
        ]

    async def get_orders(self, account: str) -> list[Any]:
        """Return all orders on the simulated book for an account."""
        return [o for o in self._orders.values() if str(o.account_id) == str(account)]

    async def close_position(self, account: str, symbol: str) -> CloseResult:
        """Cancel working orders and market-close the account's symbol position."""
        for o in list(self._orders.values()):
            if (
                str(o.account_id) == str(account)
                and str(o.symbol) == str(symbol)
                and o.is_working
            ):
                await self.cancel_order(str(o.order_id))

        pos_key = self._position_key(str(account), str(symbol))
        if pos_key in self._positions:
            pos = self._positions[pos_key]
            if pos.size > 0:
                # Place market order to close
                intent = OrderIntent(
                    intent_id=str(uuid.uuid4()),
                    account_id=account,
                    symbol=symbol,
                    order_type=OrderType.MARKET,
                    side=OrderSide.SELL if pos.is_long else OrderSide.BUY,
                    qty=pos.size
                )
                await self.place_order(intent)
                return CloseResult(success=True, closed_qty=pos.size)
        return CloseResult(success=True, closed_qty=0)

    async def on_event(self) -> AsyncGenerator[BrokerEvent, None]:
        """Yield broker events from the simulated queue."""
        while True:
            event = await self._event_queue.get()
            yield event

__all__ = ["PaperBrokerAdapter"]
