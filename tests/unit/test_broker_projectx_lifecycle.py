# CHANGE_SUMMARY
# 2026-08-09  coder
#   - Created unit tests for execution_kernel.broker.projectx lifecycle methods.
#   - Mocks project_x_py OrderManager and PositionManager (SDK not installed).
#   - Covers modify_order, cancel_order, get_positions, get_orders,
#     close_position, and the position-suspect window behavior.
# WHY: Phase 1 broker adapter must expose order/position lifecycle operations
#      and defend against the post-fill empty-position race seen in v5.

"""Unit tests for ``execution_kernel.broker.projectx`` lifecycle methods."""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock

import pytest

from execution_kernel.broker.projectx import PositionDataUnavailable, ProjectXAdapter
from execution_kernel.interfaces import CancelResult, CloseResult, ModifyResult, OrderUpdate


@pytest.fixture
def mock_order_manager() -> AsyncMock:
    """Return a mock project_x_py OrderManager."""
    manager = AsyncMock()
    manager.modify_order.return_value = True
    manager.cancel_order.return_value = True
    manager.search_open_orders.return_value = []
    manager.close_position.return_value = {"success": True, "orderId": 9876}
    manager.get_order_by_id.return_value = None
    return manager


@pytest.fixture
def mock_position_manager() -> AsyncMock:
    """Return a mock project_x_py PositionManager."""
    manager = AsyncMock()
    manager.get_all_positions.return_value = []
    manager.close_position_direct.return_value = {"success": True, "orderId": 5432}
    return manager


@pytest.fixture
def adapter(
    mock_order_manager: AsyncMock,
    mock_position_manager: AsyncMock,
) -> ProjectXAdapter:
    """Return a ProjectXAdapter wired to mock managers."""
    return ProjectXAdapter(
        order_manager=mock_order_manager,
        position_manager=mock_position_manager,
    )


# ---------------------------------------------------------------------------
# modify_order
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_modify_order_success(
    adapter: ProjectXAdapter, mock_order_manager: AsyncMock
) -> None:
    update = OrderUpdate(order_id="ord-1", qty=2, limit_price=45000.0, stop_price=44900.0)
    result = await adapter.modify_order("ord-1", update)

    assert isinstance(result, ModifyResult)
    assert result.success is True
    assert result.order_id == "ord-1"
    assert result.error_message is None
    mock_order_manager.modify_order.assert_awaited_once_with(
        "ord-1",
        limit_price=45000.0,
        stop_price=44900.0,
        size=2,
    )


@pytest.mark.anyio
async def test_modify_order_failure_returns_result(
    adapter: ProjectXAdapter, mock_order_manager: AsyncMock
) -> None:
    mock_order_manager.modify_order.return_value = False

    result = await adapter.modify_order("ord-1", OrderUpdate(limit_price=45100.0))

    assert result.success is False
    assert result.order_id == "ord-1"


@pytest.mark.anyio
async def test_modify_order_invalid_order_id(
    adapter: ProjectXAdapter, mock_order_manager: AsyncMock
) -> None:
    result = await adapter.modify_order("", OrderUpdate(limit_price=45100.0))

    assert result.success is False
    assert "order_id is required" in (result.error_message or "")
    mock_order_manager.modify_order.assert_not_awaited()


@pytest.mark.anyio
async def test_modify_order_no_manager_returns_failure(
    mock_position_manager: AsyncMock,
) -> None:
    broken = ProjectXAdapter(order_manager=None, position_manager=mock_position_manager)
    result = await broken.modify_order("ord-1", OrderUpdate(limit_price=45100.0))

    assert result.success is False
    assert "OrderManager not configured" in (result.error_message or "")


@pytest.mark.anyio
async def test_modify_order_exception_mapped_to_result(
    adapter: ProjectXAdapter, mock_order_manager: AsyncMock
) -> None:
    mock_order_manager.modify_order.side_effect = RuntimeError("sdk error")

    result = await adapter.modify_order("ord-1", OrderUpdate(limit_price=45100.0))

    assert result.success is False
    assert "sdk error" in (result.error_message or "")


@pytest.mark.anyio
async def test_modify_order_unexpected_return_type(
    adapter: ProjectXAdapter, mock_order_manager: AsyncMock
) -> None:
    mock_order_manager.modify_order.return_value = "unexpected"

    result = await adapter.modify_order("ord-1", OrderUpdate(limit_price=45100.0))

    assert result.success is False
    assert "unexpected type" in (result.error_message or "")


# ---------------------------------------------------------------------------
# cancel_order
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_cancel_order_success(
    adapter: ProjectXAdapter, mock_order_manager: AsyncMock
) -> None:
    result = await adapter.cancel_order("1")

    assert isinstance(result, CancelResult)
    assert result.success is True
    assert result.order_id == "1"
    assert result.was_already_terminal is False
    mock_order_manager.cancel_order.assert_awaited_once_with(1)


@pytest.mark.anyio
async def test_cancel_order_invalid_order_id(
    adapter: ProjectXAdapter, mock_order_manager: AsyncMock
) -> None:
    result = await adapter.cancel_order("")

    assert result.success is False
    assert "order_id is required" in (result.error_message or "")
    mock_order_manager.cancel_order.assert_not_awaited()


@pytest.mark.anyio
async def test_cancel_order_no_manager_returns_failure(
    mock_position_manager: AsyncMock,
) -> None:
    broken = ProjectXAdapter(order_manager=None, position_manager=mock_position_manager)
    result = await broken.cancel_order("1")

    assert result.success is False
    assert "OrderManager not configured" in (result.error_message or "")


@pytest.mark.anyio
async def test_cancel_order_idempotent_when_order_terminal(
    adapter: ProjectXAdapter, mock_order_manager: AsyncMock
) -> None:
    mock_order_manager.cancel_order.return_value = False
    mock_order_manager.get_order_by_id.return_value = {
        "id": "1",
        "status": 2,
        "type": 2,
        "side": 0,
        "size": 1,
        "fillVolume": 1,
    }

    result = await adapter.cancel_order("1")

    assert result.success is True
    assert result.was_already_terminal is True


@pytest.mark.anyio
async def test_cancel_order_idempotent_when_absent_from_open_orders(
    adapter: ProjectXAdapter, mock_order_manager: AsyncMock
) -> None:
    mock_order_manager.cancel_order.return_value = False
    mock_order_manager.get_order_by_id.return_value = None
    mock_order_manager.search_open_orders.return_value = [
        {"id": "2", "status": 1, "type": 1, "side": 0, "size": 1, "fillVolume": 0}
    ]

    result = await adapter.cancel_order("1")

    assert result.success is True
    assert result.was_already_terminal is True


@pytest.mark.anyio
async def test_cancel_order_failure_when_still_working(
    adapter: ProjectXAdapter, mock_order_manager: AsyncMock
) -> None:
    mock_order_manager.cancel_order.return_value = False
    mock_order_manager.get_order_by_id.return_value = {
        "id": "1",
        "status": 1,
        "type": 1,
        "side": 0,
        "size": 1,
        "fillVolume": 0,
    }
    mock_order_manager.search_open_orders.return_value = [
        {"id": "1", "status": 1, "type": 1, "side": 0, "size": 1, "fillVolume": 0}
    ]

    result = await adapter.cancel_order("1")

    assert result.success is False
    assert result.order_id == "1"


# ---------------------------------------------------------------------------
# get_positions
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_get_positions_returns_snapshot_list(
    adapter: ProjectXAdapter, mock_position_manager: AsyncMock
) -> None:
    pos1 = {"contractId": "YM", "size": 2}
    pos2 = {"contractId": "ES", "size": 1}
    mock_position_manager.get_all_positions.return_value = [pos1, pos2]

    positions = await adapter.get_positions("acct-1")

    assert len(positions) == 2
    assert positions[0].symbol == "YM"
    assert positions[0].size == 2
    assert positions[1].symbol == "ES"
    assert positions[1].size == 1
    mock_position_manager.get_all_positions.assert_awaited_once_with(account_id="acct-1")


@pytest.mark.anyio
async def test_get_positions_no_manager_raises(
    mock_order_manager: AsyncMock,
) -> None:
    adapter_without_position = ProjectXAdapter(
        order_manager=mock_order_manager,
        position_manager=None,
    )

    with pytest.raises(PositionDataUnavailable, match="PositionManager not configured"):
        await adapter_without_position.get_positions("acct-1")


@pytest.mark.anyio
async def test_get_positions_fallback_on_exception(
    adapter: ProjectXAdapter, mock_position_manager: AsyncMock
) -> None:
    pos = {"contractId": "YM", "size": 2}
    mock_position_manager.get_all_positions.side_effect = [
        RuntimeError("first call failed"),
        [pos],
    ]

    positions = await adapter.get_positions("acct-1")

    assert len(positions) == 1
    assert positions[0].symbol == "YM"
    assert positions[0].size == 2
    assert mock_position_manager.get_all_positions.await_count == 2


@pytest.mark.anyio
async def test_get_positions_typeerror_raises_position_data_unavailable(
    adapter: ProjectXAdapter, mock_position_manager: AsyncMock
) -> None:
    mock_position_manager.get_all_positions.side_effect = TypeError("unexpected kwarg")

    with pytest.raises(PositionDataUnavailable):
        await adapter.get_positions("acct-1")

    assert adapter.positions_api_healthy() is False


# ---------------------------------------------------------------------------
# get_orders
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_get_orders_returns_working_orders(
    adapter: ProjectXAdapter, mock_order_manager: AsyncMock
) -> None:
    order1 = {"id": "ord-1", "status": "OPEN", "size": 1}
    order2 = {"id": "ord-2", "status": "PENDING", "size": 1}
    mock_order_manager.search_open_orders.return_value = [order1, order2]

    orders = await adapter.get_orders("acct-1")

    assert len(orders) == 2
    assert orders[0].order_id == "ord-1"
    assert orders[0].status.name == "OPEN"
    assert orders[1].order_id == "ord-2"
    assert orders[1].status.name == "PENDING"
    mock_order_manager.search_open_orders.assert_awaited_once_with(account_id="acct-1")


@pytest.mark.anyio
async def test_get_orders_fallback_on_typeerror(
    adapter: ProjectXAdapter, mock_order_manager: AsyncMock
) -> None:
    order1 = {"id": "ord-1", "status": "OPEN", "size": 1}
    mock_order_manager.search_open_orders.side_effect = [
        TypeError("unexpected kwarg"),
        [order1],
    ]

    orders = await adapter.get_orders("acct-1")

    assert len(orders) == 1
    assert orders[0].order_id == "ord-1"
    assert orders[0].status.name == "OPEN"
    assert mock_order_manager.search_open_orders.await_count == 2


@pytest.mark.anyio
async def test_get_orders_no_manager_returns_empty(
    mock_position_manager: AsyncMock,
) -> None:
    adapter_without_order = ProjectXAdapter(
        order_manager=None,
        position_manager=mock_position_manager,
    )

    orders = await adapter_without_order.get_orders("acct-1")

    assert orders == []


# ---------------------------------------------------------------------------
# close_position
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_close_position_direct_success(
    adapter: ProjectXAdapter, mock_position_manager: AsyncMock
) -> None:
    result = await adapter.close_position("acct-1", "YM")

    assert isinstance(result, CloseResult)
    assert result.success is True
    assert result.position_id == "5432"
    mock_position_manager.close_position_direct.assert_awaited_once_with(
        "YM", account_id="acct-1"
    )


@pytest.mark.anyio
async def test_close_position_fallback_to_order_manager(
    adapter: ProjectXAdapter,
    mock_position_manager: AsyncMock,
    mock_order_manager: AsyncMock,
) -> None:
    mock_position_manager.close_position_direct.return_value = {"success": False}

    result = await adapter.close_position("acct-1", "ES")

    assert result.success is True
    assert result.position_id == "9876"
    mock_order_manager.close_position.assert_awaited_once_with(
        "ES", method="market", account_id="acct-1"
    )


@pytest.mark.anyio
async def test_close_position_treats_error_code_two_as_flat(
    adapter: ProjectXAdapter, mock_position_manager: AsyncMock
) -> None:
    mock_position_manager.close_position_direct.return_value = {
        "success": False,
        "errorCode": 2,
    }

    result = await adapter.close_position("acct-1", "YM")

    assert result.success is True
    assert result.closed_qty == 0


@pytest.mark.anyio
async def test_close_position_direct_timeout_falls_back(
    adapter: ProjectXAdapter,
    mock_position_manager: AsyncMock,
    mock_order_manager: AsyncMock,
) -> None:
    mock_position_manager.close_position_direct.side_effect = asyncio.TimeoutError

    result = await adapter.close_position("acct-1", "ES")

    assert result.success is True
    assert result.position_id == "9876"
    assert mock_position_manager.close_position_direct.await_count == 3
    mock_position_manager.close_position_direct.assert_awaited_with(
        "ES", account_id="acct-1"
    )
    mock_order_manager.close_position.assert_awaited_once_with(
        "ES", method="market", account_id="acct-1"
    )


@pytest.mark.anyio
async def test_close_position_none_position_treated_as_flat(
    adapter: ProjectXAdapter,
    mock_position_manager: AsyncMock,
    mock_order_manager: AsyncMock,
) -> None:
    mock_position_manager.close_position_direct.return_value = {"success": False}
    mock_order_manager.close_position.return_value = None

    result = await adapter.close_position("acct-1", "ES")

    assert result.success is True
    assert result.closed_qty == 0


@pytest.mark.anyio
async def test_close_position_no_managers_returns_failure() -> None:
    broken = ProjectXAdapter(order_manager=None, position_manager=None)

    result = await broken.close_position("acct-1", "YM")

    assert result.success is False
    assert "OrderManager/PositionManager not configured" in (result.error_message or "")


# ---------------------------------------------------------------------------
# Position-suspect window
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_suspect_window_empty_positions_raise(
    adapter: ProjectXAdapter, mock_position_manager: AsyncMock
) -> None:
    adapter.record_entry_fill()
    mock_position_manager.get_all_positions.return_value = []

    assert adapter.is_position_suspect_window_active() is True

    with pytest.raises(PositionDataUnavailable, match="recent entry fills recorded"):
        await adapter.get_positions("acct-1")


@pytest.mark.anyio
async def test_suspect_window_trust_empty_bypasses_check(
    adapter: ProjectXAdapter, mock_position_manager: AsyncMock
) -> None:
    adapter.record_entry_fill()
    mock_position_manager.get_all_positions.return_value = []

    positions = await adapter.get_positions("acct-1", trust_empty=True)

    assert positions == []


@pytest.mark.anyio
async def test_non_empty_positions_clear_suspect_window(
    adapter: ProjectXAdapter, mock_position_manager: AsyncMock
) -> None:
    adapter.record_entry_fill()
    pos = {"contractId": "YM", "size": 2}
    mock_position_manager.get_all_positions.return_value = [pos]

    positions = await adapter.get_positions("acct-1")

    assert len(positions) == 1
    assert positions[0].symbol == "YM"
    assert positions[0].size == 2
    assert adapter.is_position_suspect_window_active() is False


@pytest.mark.anyio
async def test_clear_entry_fill_suspect_manually(
    adapter: ProjectXAdapter, mock_position_manager: AsyncMock
) -> None:
    adapter.record_entry_fill()
    adapter.clear_entry_fill_suspect()

    mock_position_manager.get_all_positions.return_value = []
    positions = await adapter.get_positions("acct-1")

    assert positions == []
    assert adapter.is_position_suspect_window_active() is False


@pytest.mark.anyio
async def test_suspect_window_expires_after_timeout(
    adapter: ProjectXAdapter,
    mock_position_manager: AsyncMock,
) -> None:
    adapter.position_suspect_window_seconds = 0.05
    adapter.record_entry_fill()
    mock_position_manager.get_all_positions.return_value = []

    await asyncio.sleep(0.06)

    positions = await adapter.get_positions("acct-1")

    assert positions == []
    assert adapter.is_position_suspect_window_active() is False


@pytest.mark.anyio
async def test_positions_api_healthy_after_parse_error_clears(
    adapter: ProjectXAdapter,
    mock_position_manager: AsyncMock,
) -> None:
    mock_position_manager.get_all_positions.side_effect = TypeError("parse error")

    with pytest.raises(PositionDataUnavailable):
        await adapter.get_positions("acct-1")

    assert adapter.positions_api_healthy() is False
    assert adapter.positions_api_healthy(stale_seconds=0.05) is False

    await asyncio.sleep(0.06)
    assert adapter.positions_api_healthy(stale_seconds=0.05) is True
