"""Unit tests for execution_kernel.interfaces."""

from __future__ import annotations

import asyncio
import inspect
from dataclasses import FrozenInstanceError

import pytest

from execution_kernel.interfaces import (
    BrokerAdapter,
    CancelResult,
    CloseResult,
    MarketDataAdapter,
    ModifyResult,
    OrderIntent,
    OrderResult,
    OrderUpdate,
    StrategyAdapter,
    SubscribeResult,
)


def test_order_intent_frozen_and_fields():
    intent = OrderIntent(
        intent_id="intent-1",
        account_id="acct-1",
        symbol="YMU26",
        side="buy",
        order_type="limit",
        qty=2,
        limit_price=45000.0,
        tags={"tf": "5m"},
    )
    assert intent.intent_id == "intent-1"
    assert intent.account_id == "acct-1"
    assert intent.symbol == "YMU26"
    assert intent.side == "buy"
    assert intent.order_type == "limit"
    assert intent.qty == 2
    assert intent.limit_price == 45000.0
    assert intent.tags == {"tf": "5m"}
    assert intent.idempotency_key is None

    with pytest.raises(FrozenInstanceError):
        intent.qty = 3


def test_order_update_only_sets_requested_fields():
    update = OrderUpdate(limit_price=45100.0)
    assert update.limit_price == 45100.0
    assert update.qty is None


def test_result_dataclasses_defaults():
    success_order = OrderResult(success=True, order_id="ord-1")
    assert success_order.error_message is None
    assert success_order.raw_response is None

    cancel = CancelResult(success=True, order_id="ord-1", was_already_terminal=True)
    assert cancel.was_already_terminal

    close = CloseResult(success=True, position_id="pos-1", closed_qty=2)
    assert close.closed_qty == 2

    sub = SubscribeResult(success=True, subscription_id="sub-1")
    assert sub.subscription_id == "sub-1"


def test_broker_adapter_methods_are_abstract():
    assert inspect.isabstract(BrokerAdapter)
    expected = {
        "connect",
        "place_order",
        "modify_order",
        "cancel_order",
        "get_positions",
        "get_orders",
        "close_position",
        "on_event",
    }
    abstract = set(BrokerAdapter.__abstractmethods__)
    assert expected <= abstract, abstract


def test_market_data_adapter_methods_are_abstract():
    assert inspect.isabstract(MarketDataAdapter)
    expected = {"connect", "subscribe", "unsubscribe", "on_event", "name"}
    abstract = set(MarketDataAdapter.__abstractmethods__)
    assert expected <= abstract, abstract


def test_strategy_adapter_methods_are_abstract():
    assert inspect.isabstract(StrategyAdapter)
    expected = {"tag", "on_bar", "on_quote", "on_fill", "on_position_update"}
    abstract = set(StrategyAdapter.__abstractmethods__)
    assert expected <= abstract, abstract


def test_broker_adapter_event_generator_signature():
    sig = inspect.signature(BrokerAdapter.on_event)
    assert sig.return_annotation.startswith("AsyncGenerator")


def test_subclass_must_implement_all_methods():
    class BrokenBroker(BrokerAdapter):
        pass

    with pytest.raises(TypeError):
        BrokenBroker()


class DummyBroker(BrokerAdapter):
    """Minimal concrete broker adapter for smoke testing."""

    async def connect(self) -> None:
        pass

    async def place_order(self, intent: OrderIntent) -> OrderResult:
        return OrderResult(success=True, order_id="dummy-1")

    async def modify_order(self, order_id: str, update: OrderUpdate) -> ModifyResult:
        return ModifyResult(success=True, order_id=order_id)

    async def cancel_order(self, order_id: str) -> CancelResult:
        return CancelResult(success=True, order_id=order_id)

    async def get_positions(self, account: str):
        return []

    async def get_orders(self, account: str):
        return []

    async def close_position(self, account: str, symbol: str) -> CloseResult:
        return CloseResult(success=True, closed_qty=0)

    async def on_event(self):
        if False:
            yield None


def test_dummy_broker_can_be_instantiated():
    broker = DummyBroker()
    assert broker is not None


def test_dummy_broker_place_order_runs():
    broker = DummyBroker()
    intent = OrderIntent(
        intent_id="i1",
        account_id="a1",
        symbol="YM",
        side="sell",
        order_type="market",
        qty=1,
    )
    result = asyncio.run(broker.place_order(intent))
    assert result.success
    assert result.order_id == "dummy-1"


def test_dummy_broker_event_generator_is_async_generator():
    broker = DummyBroker()
    gen = broker.on_event()
    assert inspect.isasyncgen(gen)

    async def _consume():
        with pytest.raises(StopAsyncIteration):
            await gen.asend(None)

    asyncio.run(_consume())
