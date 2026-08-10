import pytest
from unittest.mock import AsyncMock
from execution_kernel.lifecycle.order_manager import OrderManager
from execution_kernel.types import OrderIntent, OrderResult, OrderType, OrderSide, AccountId, OrderUpdate

# CHANGE_SUMMARY
# 2026-08-09  agent
#   - Added test_lifecycle_order_manager.py with tests for OrderManager

@pytest.mark.anyio
async def test_order_manager_idempotency_by_intent_id():
    manager = OrderManager()
    broker = AsyncMock()
    broker.place_order.return_value = OrderResult(success=True, order_id="ord1")
    
    intent = OrderIntent(
        intent_id="i1",
        account_id=AccountId("acc1"),
        symbol="AAPL",
        order_type=OrderType.LIMIT,
        side=OrderSide.BUY,
        qty=10,
        limit_price=150.0
    )
    
    res1 = await manager.place_order(intent, broker)
    assert res1.success is True
    assert res1.order_id == "ord1"
    
    res2 = await manager.place_order(intent, broker)
    assert res2.success is True
    assert res2.order_id is None
    
    assert broker.place_order.call_count == 1

@pytest.mark.anyio
async def test_order_manager_idempotency_by_idempotency_key():
    manager = OrderManager()
    broker = AsyncMock()
    broker.place_order.return_value = OrderResult(success=True, order_id="ord1")
    
    intent1 = OrderIntent(
        intent_id="i1",
        idempotency_key="ik1",
        account_id=AccountId("acc1"),
        symbol="AAPL",
        order_type=OrderType.LIMIT,
        side=OrderSide.BUY,
        qty=10
    )
    
    intent2 = OrderIntent(
        intent_id="i2",
        idempotency_key="ik1",
        account_id=AccountId("acc1"),
        symbol="AAPL",
        order_type=OrderType.LIMIT,
        side=OrderSide.BUY,
        qty=10
    )
    
    await manager.place_order(intent1, broker)
    res2 = await manager.place_order(intent2, broker)
    assert res2.order_id is None
    
    assert broker.place_order.call_count == 1

@pytest.mark.anyio
async def test_oco_pair_registered():
    manager = OrderManager()
    broker = AsyncMock()
    broker.place_order.return_value = OrderResult(success=True, order_id="ord1")
    
    intent = OrderIntent(
        intent_id="i1",
        account_id=AccountId("acc1"),
        symbol="AAPL",
        order_type=OrderType.LIMIT,
        side=OrderSide.BUY,
        qty=10,
        linked_order_id="ord2"
    )
    
    await manager.place_order(intent, broker)
    
    assert manager.oco_registry.sibling("ord1") == "ord2"
    assert manager.oco_registry.sibling("ord2") == "ord1"

@pytest.mark.anyio
async def test_cancel_delegates_to_broker():
    manager = OrderManager()
    broker = AsyncMock()
    
    await manager.cancel_order("ord1", broker)
    broker.cancel_order.assert_called_once_with("ord1")

@pytest.mark.anyio
async def test_modify_delegates_to_broker():
    manager = OrderManager()
    broker = AsyncMock()
    
    update = OrderUpdate(order_id="ord1", qty=20)
    await manager.modify_order("ord1", update, broker)
    broker.modify_order.assert_called_once_with("ord1", update)
