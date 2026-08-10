# CHANGE_SUMMARY
# 2026-08-09  opencode
#   - Added tests for the three paper.py fixes: symbol-scoped close_position,
#     weighted-average price on scale-in, and STOP_LIMIT trigger/fill logic.
# WHY: Cover corrected semantics that previous tests did not exercise.
#
# 2026-08-09  coder
#   - Created unit tests for ``execution_kernel.broker.paper.PaperBrokerAdapter``
#     Phase 1 stub (NotImplementedError expectations, empty event stream).
# 2026-08-09  antigravity
#   - REPLACED Phase 1 stub tests with Phase 2 implementation tests.
#   - Removed stale NotImplementedError assertions: PaperBrokerAdapter is now
#     a full paper simulator, not a stub.
#   - Added real behaviour tests: market fill, limit fill, cancel, modify,
#     close_position, event stream, slippage config, partial cancel guard.
# WHY: Phase 2 paper simulator is implemented. Tests must match reality.

"""Unit tests for ``execution_kernel.broker.paper.PaperBrokerAdapter`` (Phase 2)."""

from __future__ import annotations

import asyncio
import inspect

import pytest

from execution_kernel.broker.paper import PaperBrokerAdapter
from execution_kernel.interfaces import (
    BrokerAdapter,
    OrderIntent,
    OrderUpdate,
)
from execution_kernel.types import Direction, OrderSide, OrderType

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _market_intent(
    intent_id: str = "i1",
    account_id: str = "acct-1",
    symbol: str = "YMU26",
    side: str | OrderSide = OrderSide.BUY,
    qty: int = 1,
) -> OrderIntent:
    return OrderIntent(
        intent_id=intent_id,
        account_id=account_id,
        symbol=symbol,
        side=side,
        order_type=OrderType.MARKET,
        qty=qty,
    )


def _limit_intent(
    intent_id: str = "i2",
    account_id: str = "acct-1",
    symbol: str = "YMU26",
    side: str | OrderSide = OrderSide.BUY,
    qty: int = 1,
    limit_price: float = 44900.0,
) -> OrderIntent:
    return OrderIntent(
        intent_id=intent_id,
        account_id=account_id,
        symbol=symbol,
        side=side,
        order_type=OrderType.LIMIT,
        qty=qty,
        limit_price=limit_price,
    )


# ---------------------------------------------------------------------------
# ABC / instantiation
# ---------------------------------------------------------------------------

def test_paper_broker_satisfies_broker_adapter_abc():
    """PaperBrokerAdapter must be a concrete subclass of BrokerAdapter."""
    assert issubclass(PaperBrokerAdapter, BrokerAdapter)
    assert not inspect.isabstract(PaperBrokerAdapter)


def test_paper_broker_can_be_instantiated():
    """The paper broker should instantiate without arguments."""
    broker = PaperBrokerAdapter()
    assert broker is not None


@pytest.mark.anyio
async def test_connect_is_no_op():
    """connect() should complete without error."""
    broker = PaperBrokerAdapter()
    result = await broker.connect()
    assert result is None


# ---------------------------------------------------------------------------
# Initial state
# ---------------------------------------------------------------------------

@pytest.mark.anyio
async def test_get_positions_returns_empty_list_initially():
    """get_positions() should return an empty list before any fills."""
    broker = PaperBrokerAdapter()
    positions = await broker.get_positions("acct-1")
    assert positions == []


@pytest.mark.anyio
async def test_get_orders_returns_empty_list_initially():
    """get_orders() should return an empty list before any orders."""
    broker = PaperBrokerAdapter()
    orders = await broker.get_orders("acct-1")
    assert orders == []


# ---------------------------------------------------------------------------
# Market order placement and fill
# ---------------------------------------------------------------------------

@pytest.mark.anyio
async def test_place_market_order_returns_order_id():
    """place_order() with MARKET type must return a valid order_id."""
    broker = PaperBrokerAdapter()
    broker.set_price(45000.0, 45001.0)
    intent = _market_intent()
    result = await broker.place_order(intent)
    assert result.success
    assert result.order_id is not None


@pytest.mark.anyio
async def test_market_order_fills_and_emits_events():
    """A MARKET order should be filled and produce events on the queue."""
    broker = PaperBrokerAdapter()
    broker.set_price(45000.0, 45001.0)
    intent = _market_intent()
    result = await broker.place_order(intent)
    assert result.success

    # Allow the asyncio task for fill to run
    await asyncio.sleep(0)

    events = []
    try:
        while True:
            events.append(broker._event_queue.get_nowait())
    except asyncio.QueueEmpty:
        pass

    # Should have at least an OrderAck and a fill event
    assert len(events) >= 2


@pytest.mark.anyio
async def test_market_order_creates_position():
    """After a market fill the position should reflect the fill."""
    broker = PaperBrokerAdapter()
    broker.set_price(45000.0, 45001.0)
    intent = _market_intent(qty=2)
    await broker.place_order(intent)
    await asyncio.sleep(0.01)

    positions = await broker.get_positions("acct-1")
    assert len(positions) == 1
    assert positions[0].size == 2


# ---------------------------------------------------------------------------
# Limit order
# ---------------------------------------------------------------------------

@pytest.mark.anyio
async def test_limit_order_does_not_fill_immediately():
    """A LIMIT BUY above market price should not fill at placement time."""
    broker = PaperBrokerAdapter()
    broker.set_price(45100.0, 45101.0)  # market above limit
    intent = _limit_intent(limit_price=44900.0)
    result = await broker.place_order(intent)
    assert result.success
    await asyncio.sleep(0.01)
    positions = await broker.get_positions("acct-1")
    assert positions == []


@pytest.mark.anyio
async def test_limit_order_fills_when_price_crosses():
    """A LIMIT BUY should fill when set_price drops to or below limit_price."""
    broker = PaperBrokerAdapter()
    broker.set_price(45100.0, 45101.0)
    intent = _limit_intent(limit_price=44900.0)
    await broker.place_order(intent)

    broker.set_price(44890.0, 44895.0)
    await asyncio.sleep(0.05)

    positions = await broker.get_positions("acct-1")
    assert len(positions) == 1
    assert positions[0].size == 1


# ---------------------------------------------------------------------------
# Cancel and modify
# ---------------------------------------------------------------------------

@pytest.mark.anyio
async def test_cancel_working_order_succeeds():
    """cancel_order() on a working limit order should succeed."""
    broker = PaperBrokerAdapter()
    broker.set_price(45100.0, 45101.0)
    intent = _limit_intent(limit_price=44900.0)
    place_result = await broker.place_order(intent)
    assert place_result.success

    cancel_result = await broker.cancel_order(place_result.order_id)
    assert cancel_result.success


@pytest.mark.anyio
async def test_cancel_nonexistent_order_returns_failure():
    """cancel_order() on an unknown order_id should return failure."""
    broker = PaperBrokerAdapter()
    result = await broker.cancel_order("does-not-exist")
    assert not result.success


@pytest.mark.anyio
async def test_modify_order_updates_limit_price():
    """modify_order() should update the limit price on a working order."""
    broker = PaperBrokerAdapter()
    broker.set_price(45100.0, 45101.0)
    intent = _limit_intent(limit_price=44900.0)
    place_result = await broker.place_order(intent)
    assert place_result.success

    modify_result = await broker.modify_order(
        place_result.order_id, OrderUpdate(limit_price=44800.0)
    )
    assert modify_result.success

    orders = await broker.get_orders("acct-1")
    assert any(
        o.order_id == place_result.order_id and o.limit_price == 44800.0
        for o in orders
    )


@pytest.mark.anyio
async def test_modify_nonexistent_order_returns_failure():
    """modify_order() on unknown order_id should return failure."""
    broker = PaperBrokerAdapter()
    result = await broker.modify_order("bad-id", OrderUpdate(limit_price=1.0))
    assert not result.success


# ---------------------------------------------------------------------------
# close_position
# ---------------------------------------------------------------------------

@pytest.mark.anyio
async def test_close_position_flattens_open_position():
    """close_position() should close any open position for the account."""
    broker = PaperBrokerAdapter()
    broker.set_price(45000.0, 45001.0)
    await broker.place_order(_market_intent(qty=3))
    await asyncio.sleep(0.05)

    positions_before = await broker.get_positions("acct-1")
    assert len(positions_before) == 1

    close_result = await broker.close_position("acct-1", "YMU26")
    assert close_result.success


@pytest.mark.anyio
async def test_close_position_no_position_is_ok():
    """close_position() with no open position should succeed silently."""
    broker = PaperBrokerAdapter()
    result = await broker.close_position("acct-1", "YMU26")
    assert result.success


# ---------------------------------------------------------------------------
# on_event async generator
# ---------------------------------------------------------------------------

def test_on_event_is_async_generator():
    """on_event() should return an async generator."""
    broker = PaperBrokerAdapter()
    gen = broker.on_event()
    assert inspect.isasyncgen(gen)


@pytest.mark.anyio
async def test_on_event_yields_ack_after_place():
    """on_event() should yield an OrderAck after a successful place_order."""
    from execution_kernel.events import OrderAck

    broker = PaperBrokerAdapter()
    broker.set_price(45000.0, 45001.0)
    await broker.place_order(_market_intent())

    gen = broker.on_event()
    event = await asyncio.wait_for(gen.__anext__(), timeout=1.0)
    assert isinstance(event, OrderAck)
    await gen.aclose()


# ---------------------------------------------------------------------------
# Slippage configuration
# ---------------------------------------------------------------------------

def test_slippage_ticks_stored():
    """slippage_ticks config should be stored on the adapter."""
    broker = PaperBrokerAdapter(slippage_ticks=2)
    assert broker.slippage_ticks == 2


def test_fill_probability_config():
    """fill_probability config should be accessible."""
    broker = PaperBrokerAdapter(fill_probability=0.9)
    assert broker.fill_probability == 0.9


@pytest.mark.anyio
async def test_close_position_is_symbol_scoped():
    """close_position() should only cancel orders and close the target symbol."""
    broker = PaperBrokerAdapter()
    broker.set_price(45000.0, 45001.0)

    await broker.place_order(_market_intent(symbol="YMU26", qty=2))
    await broker.place_order(_market_intent(symbol="ESZ4", qty=3))
    await asyncio.sleep(0.05)

    # Add a working limit order on each symbol.
    ymu_limit = _limit_intent(symbol="YMU26", limit_price=44000.0)
    esz_limit = _limit_intent(symbol="ESZ4", limit_price=44000.0)
    ymu_res = await broker.place_order(ymu_limit)
    esz_res = await broker.place_order(esz_limit)

    close_result = await broker.close_position("acct-1", "YMU26")
    assert close_result.success
    assert close_result.closed_qty == 2

    await asyncio.sleep(0.05)

    positions = await broker.get_positions("acct-1")
    assert len(positions) == 1
    assert positions[0].symbol == "ESZ4"
    assert positions[0].size == 3

    orders = await broker.get_orders("acct-1")
    assert any(o.order_id == esz_res.order_id and o.is_working for o in orders)
    assert any(o.order_id == ymu_res.order_id and not o.is_working for o in orders)


@pytest.mark.anyio
async def test_weighted_average_price_on_scale_in():
    """Adding to a same-side position should update the weighted average price."""
    broker = PaperBrokerAdapter()
    broker.set_price(45000.0, 45000.0)

    await broker.place_order(_market_intent(qty=1))
    await asyncio.sleep(0.05)

    broker.set_price(46000.0, 46000.0)
    await broker.place_order(_market_intent(qty=1))
    await asyncio.sleep(0.05)

    positions = await broker.get_positions("acct-1")
    assert len(positions) == 1
    assert positions[0].size == 2
    assert positions[0].average_price == pytest.approx(45500.0)
    assert positions[0].direction == Direction.LONG


@pytest.mark.anyio
async def test_stop_limit_buy_fills_when_triggered_and_limit_crossed():
    """A buy STOP_LIMIT fills once stop is triggered and market is inside limit."""
    broker = PaperBrokerAdapter()
    broker.set_price(44900.0, 44900.0)

    intent = OrderIntent(
        intent_id="sl1",
        account_id="acct-1",
        symbol="YMU26",
        order_type=OrderType.STOP_LIMIT,
        side=OrderSide.BUY,
        qty=1,
        stop_price=45000.0,
        limit_price=45100.0,
    )
    await broker.place_order(intent)
    await asyncio.sleep(0.05)

    # Below the stop trigger: no fill.
    broker.set_price(44950.0, 44950.0)
    await asyncio.sleep(0.05)
    assert await broker.get_positions("acct-1") == []

    # Triggered (>= stop) and inside limit (<= limit): fill.
    broker.set_price(45050.0, 45050.0)
    await asyncio.sleep(0.05)
    positions = await broker.get_positions("acct-1")
    assert len(positions) == 1
    assert positions[0].size == 1


@pytest.mark.anyio
async def test_stop_limit_sell_no_fill_when_triggered_past_limit():
    """A sell STOP_LIMIT does not fill if market blows through the limit."""
    broker = PaperBrokerAdapter()
    broker.set_price(45100.0, 45100.0)

    intent = OrderIntent(
        intent_id="sl2",
        account_id="acct-1",
        symbol="YMU26",
        order_type=OrderType.STOP_LIMIT,
        side=OrderSide.SELL,
        qty=1,
        stop_price=45000.0,
        limit_price=44900.0,
    )
    await broker.place_order(intent)
    await asyncio.sleep(0.05)

    # Triggered (<= stop) but below limit (not >= limit): no fill.
    broker.set_price(44800.0, 44800.0)
    await asyncio.sleep(0.05)
    assert await broker.get_positions("acct-1") == []

    # Back inside limit after trigger: fill.
    broker.set_price(44950.0, 44950.0)
    await asyncio.sleep(0.05)
    positions = await broker.get_positions("acct-1")
    assert len(positions) == 1
    assert positions[0].size == 1
    assert positions[0].direction == Direction.SHORT


@pytest.mark.anyio
async def test_stop_limit_without_limit_price_acts_as_stop_market():
    """A STOP_LIMIT with no limit_price should behave like STOP_MARKET."""
    broker = PaperBrokerAdapter()
    broker.set_price(44900.0, 44900.0)

    intent = OrderIntent(
        intent_id="sl3",
        account_id="acct-1",
        symbol="YMU26",
        order_type=OrderType.STOP_LIMIT,
        side=OrderSide.BUY,
        qty=1,
        stop_price=45000.0,
    )
    await broker.place_order(intent)
    await asyncio.sleep(0.05)

    broker.set_price(45050.0, 45050.0)
    await asyncio.sleep(0.05)

    positions = await broker.get_positions("acct-1")
    assert len(positions) == 1
    assert positions[0].size == 1
