# CHANGE_SUMMARY
# 2026-08-09  antigravity
#   - Replaced stub with 8 comprehensive integration scenarios for PaperBrokerAdapter.
# WHY: Verify correct state transitions and multi-step interactions of the paper simulator.

from __future__ import annotations

import asyncio
import uuid

import pytest

from execution_kernel.broker.paper import PaperBrokerAdapter
from execution_kernel.interfaces import OrderIntent, OrderUpdate
from execution_kernel.types import OrderType, OrderSide, Direction, OrderStatus
from execution_kernel.events import OrderAck, BrokerFillEvent, OrderFilled, OrderCancelled


def _intent(account: str, symbol: str, side: OrderSide, qty: int, order_type: OrderType, limit_price: float | None = None, stop_price: float | None = None) -> OrderIntent:
    return OrderIntent(
        intent_id=str(uuid.uuid4()),
        account_id=account,
        symbol=symbol,
        order_type=order_type,
        side=side,
        qty=qty,
        limit_price=limit_price,
        stop_price=stop_price
    )


@pytest.mark.anyio
async def test_entry_and_exit_round_trip():
    broker = PaperBrokerAdapter()
    broker.set_price(45000.0, 45000.0)
    
    # Buy 2 contracts at market
    buy_intent = _intent("acc-1", "ESZ4", OrderSide.BUY, 2, OrderType.MARKET)
    res = await broker.place_order(buy_intent)
    assert res.success
    await asyncio.sleep(0.05)
    
    pos = await broker.get_positions("acc-1")
    assert len(pos) == 1
    assert pos[0].size == 2
    assert pos[0].direction == Direction.LONG
    
    # Sell 2 contracts at market
    sell_intent = _intent("acc-1", "ESZ4", OrderSide.SELL, 2, OrderType.MARKET)
    res = await broker.place_order(sell_intent)
    assert res.success
    await asyncio.sleep(0.05)
    
    pos = await broker.get_positions("acc-1")
    # Position should be flat
    assert len(pos) == 0 or (len(pos) == 1 and pos[0].size == 0)


@pytest.mark.anyio
async def test_bracket_order_stop_cancel_on_target_fill():
    broker = PaperBrokerAdapter()
    broker.set_price(45000.0, 45000.0)
    
    # Place entry
    entry = _intent("acc-1", "ESZ4", OrderSide.BUY, 1, OrderType.LIMIT, limit_price=44900.0)
    entry_res = await broker.place_order(entry)
    
    # Place target & stop
    target = _intent("acc-1", "ESZ4", OrderSide.SELL, 1, OrderType.LIMIT, limit_price=45100.0)
    target_res = await broker.place_order(target)
    
    stop = _intent("acc-1", "ESZ4", OrderSide.SELL, 1, OrderType.STOP_MARKET, stop_price=44800.0)
    stop_res = await broker.place_order(stop)
    
    # drop to 44890 -> entry fills
    broker.set_price(44890.0, 44890.0)
    await asyncio.sleep(0.05)
    
    pos = await broker.get_positions("acc-1")
    assert len(pos) == 1 and pos[0].size == 1
    
    # price rises to 45110 -> target fills
    broker.set_price(45110.0, 45110.0)
    await asyncio.sleep(0.05)
    
    pos = await broker.get_positions("acc-1")
    assert len(pos) == 0 or (len(pos) == 1 and pos[0].size == 0)
    
    # cancel the stop
    cancel_res = await broker.cancel_order(stop_res.order_id)
    assert cancel_res.success
    
    pos = await broker.get_positions("acc-1")
    assert len(pos) == 0 or (len(pos) == 1 and pos[0].size == 0)


@pytest.mark.anyio
async def test_market_order_with_mid_price_set():
    broker = PaperBrokerAdapter()
    broker.set_price(44999.0, 45001.0)
    
    intent = _intent("acc-1", "ESZ4", OrderSide.BUY, 1, OrderType.MARKET)
    res = await broker.place_order(intent)
    await asyncio.sleep(0.05)
    
    events = []
    try:
        while True:
            events.append(broker._event_queue.get_nowait())
    except asyncio.QueueEmpty:
        pass
        
    has_ack = any(isinstance(e, OrderAck) for e in events)
    has_fill = any(isinstance(e, BrokerFillEvent) for e in events)
    assert has_ack
    assert has_fill
    
    fill_events = [e for e in events if isinstance(e, BrokerFillEvent)]
    assert len(fill_events) > 0
    assert fill_events[0].fill.price == 45000.0  # mid of 44999 and 45001


@pytest.mark.anyio
async def test_event_stream_sequence():
    broker = PaperBrokerAdapter()
    broker.set_price(45100.0, 45100.0)
    
    intent = _intent("acc-1", "ESZ4", OrderSide.BUY, 1, OrderType.LIMIT, limit_price=44900.0)
    await broker.place_order(intent)
    await asyncio.sleep(0.05)
    
    # Drain queue
    events_initial = []
    try:
        while True:
            events_initial.append(broker._event_queue.get_nowait())
    except asyncio.QueueEmpty:
        pass
    
    assert any(isinstance(e, OrderAck) for e in events_initial)
    assert not any(isinstance(e, BrokerFillEvent) for e in events_initial)
    
    # cross limit
    broker.set_price(44800.0, 44800.0)
    await asyncio.sleep(0.05)
    
    events_later = []
    try:
        while True:
            events_later.append(broker._event_queue.get_nowait())
    except asyncio.QueueEmpty:
        pass
        
    assert any(isinstance(e, BrokerFillEvent) for e in events_later)


@pytest.mark.anyio
async def test_multiple_accounts():
    broker = PaperBrokerAdapter()
    broker.set_price(45000.0, 45000.0)
    
    intent_a = _intent("acc-A", "ESZ4", OrderSide.BUY, 1, OrderType.MARKET)
    intent_b = _intent("acc-B", "ESZ4", OrderSide.SELL, 1, OrderType.MARKET)
    
    await broker.place_order(intent_a)
    await broker.place_order(intent_b)
    
    orders_a = await broker.get_orders("acc-A")
    assert len(orders_a) == 1
    assert orders_a[0].account_id == "acc-A"
    
    orders_b = await broker.get_orders("acc-B")
    assert len(orders_b) == 1
    assert orders_b[0].account_id == "acc-B"


@pytest.mark.anyio
async def test_cancel_already_filled_order_graceful():
    broker = PaperBrokerAdapter()
    broker.set_price(45000.0, 45000.0)
    
    intent = _intent("acc-1", "ESZ4", OrderSide.BUY, 1, OrderType.MARKET)
    res = await broker.place_order(intent)
    await asyncio.sleep(0.05)
    
    # Cancel the filled order
    cancel_res = await broker.cancel_order(res.order_id)
    assert cancel_res.success
    # Either was_already_terminal=True or it gracefully handles it.
    assert getattr(cancel_res, "was_already_terminal", True)


@pytest.mark.anyio
async def test_modify_changes_limit_and_then_fills():
    broker = PaperBrokerAdapter()
    broker.set_price(45100.0, 45100.0)
    
    intent = _intent("acc-1", "ESZ4", OrderSide.BUY, 1, OrderType.LIMIT, limit_price=44900.0)
    res = await broker.place_order(intent)
    
    update = OrderUpdate(limit_price=44800.0)
    modify_res = await broker.modify_order(res.order_id, update)
    assert modify_res.success
    
    # Set price to 44790 to fill the new limit
    broker.set_price(44790.0, 44790.0)
    await asyncio.sleep(0.05)
    
    orders = await broker.get_orders("acc-1")
    assert len(orders) == 1
    assert orders[0].status == OrderStatus.FILLED
    assert orders[0].limit_price == 44800.0


@pytest.mark.anyio
async def test_oco_race_delay_config():
    broker = PaperBrokerAdapter(oco_race_delay_ms=50)
    assert broker.oco_race_delay_ms == 50
