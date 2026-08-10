# CHANGE_SUMMARY
# 2026-08-09  phase1-swarm
#   - Created unit tests for ProjectXAdapter.place_order.
# 2026-08-09  coder
#   - Aligned tests with the current ProjectXAdapter implementation:
#     keyword-arg SDK calls, custom_tag derived from intent_id/idempotency_key,
#     exception-to-result mapping, and project-style error messages.
# WHY: The adapter design evolved during the Phase 1 swarm; tests must exercise
#      the actual contract instead of an earlier draft.

"""Unit tests for ``execution_kernel.broker.projectx.ProjectXAdapter.place_order``.

These tests assume ``project_x_py`` is not installed; the OrderManager is mocked.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest

from execution_kernel.broker.projectx import ProjectXAdapter
from execution_kernel.interfaces import OrderIntent


def _make_response(
    *, success: bool = True, order_id: int = 12345, error_message: str | None = None
) -> dict[str, Any]:
    """Build a plain dict response mimicking a project_x_py OrderPlaceResponse."""
    return {
        "success": success,
        "orderId": order_id,
        "errorMessage": error_message,
        "errorCode": 0 if success else 1,
    }


@pytest.fixture
def adapter(tmp_path: Path) -> ProjectXAdapter:
    """Return a ProjectXAdapter wired to mock managers."""
    orders = AsyncMock()
    orders.place_order.return_value = _make_response()
    positions = AsyncMock()
    return ProjectXAdapter(
        order_manager=orders,
        position_manager=positions,
        max_retries=3,
        base_delay_seconds=0.0,
    )


@pytest.fixture
def orders(adapter: ProjectXAdapter) -> AsyncMock:
    """Convenience fixture for the mock order manager."""
    return adapter.order_manager  # type: ignore[no-any-return]


# ---------------------------------------------------------------------------
# Order type placement tests
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_place_market_order_success(adapter: ProjectXAdapter, orders: AsyncMock) -> None:
    intent = OrderIntent(
        intent_id="intent-market-1",
        account_id="acct-1",
        symbol="MNQ",
        side="buy",
        order_type="market",
        qty=2,
    )

    result = await adapter.place_order(intent)

    assert result.success is True
    assert result.order_id == "12345"
    orders.place_order.assert_awaited_once_with(
        contract_id="MNQ",
        order_type=2,
        side=0,
        size=2,
        limit_price=None,
        stop_price=None,
        custom_tag="intent-market-1",
    )


@pytest.mark.anyio
async def test_place_limit_order_success(adapter: ProjectXAdapter, orders: AsyncMock) -> None:
    intent = OrderIntent(
        intent_id="intent-limit-1",
        account_id="acct-1",
        symbol="MES",
        side="sell",
        order_type="limit",
        qty=1,
        limit_price=5000.0,
        idempotency_key="idem-123",
    )

    result = await adapter.place_order(intent)

    assert result.success is True
    orders.place_order.assert_awaited_once_with(
        contract_id="MES",
        order_type=1,
        side=1,
        size=1,
        limit_price=5000.0,
        stop_price=None,
        custom_tag="idem-123",
    )


@pytest.mark.anyio
async def test_place_stop_order_success(adapter: ProjectXAdapter, orders: AsyncMock) -> None:
    intent = OrderIntent(
        intent_id="intent-stop-1",
        account_id="acct-1",
        symbol="YM",
        side="sell",
        order_type="stop_market",
        qty=3,
        stop_price=45000.0,
    )

    result = await adapter.place_order(intent)

    assert result.success is True
    orders.place_order.assert_awaited_once_with(
        contract_id="YM",
        order_type=4,
        side=1,
        size=3,
        limit_price=None,
        stop_price=45000.0,
        custom_tag="intent-stop-1",
    )


@pytest.mark.anyio
async def test_place_order_with_contract_map(
    tmp_path: Path, orders: AsyncMock
) -> None:
    adapter = ProjectXAdapter(
        order_manager=orders,
        position_manager=AsyncMock(),
        contract_map={"YM": "CON.F.US.YM.U26"},
    )
    intent = OrderIntent(
        intent_id="intent-map-1",
        account_id="acct-1",
        symbol="YM",
        side="buy",
        order_type="market",
        qty=1,
    )

    await adapter.place_order(intent)

    orders.place_order.assert_awaited_once()
    assert orders.place_order.await_args.kwargs["contract_id"] == "CON.F.US.YM.U26"


# ---------------------------------------------------------------------------
# Retry / transient error tests
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_retry_on_transient_error_then_success(
    adapter: ProjectXAdapter, orders: AsyncMock
) -> None:
    orders.place_order.side_effect = [
        ConnectionError("transient connection failure"),
        _make_response(order_id=999),
    ]

    intent = OrderIntent(
        intent_id="intent-retry-1",
        account_id="acct-1",
        symbol="ES",
        side="buy",
        order_type="market",
        qty=1,
    )

    result = await adapter.place_order(intent)

    assert result.success is True
    assert result.order_id == "999"
    assert orders.place_order.await_count == 2


@pytest.mark.anyio
async def test_retry_exhausted_returns_failure(
    adapter: ProjectXAdapter, orders: AsyncMock
) -> None:
    orders.place_order.side_effect = ConnectionError("rate limited")

    intent = OrderIntent(
        intent_id="intent-retry-exhaust-1",
        account_id="acct-1",
        symbol="ES",
        side="buy",
        order_type="market",
        qty=1,
    )

    result = await adapter.place_order(intent)

    assert result.success is False
    assert "rate limited" in (result.error_message or "")
    assert orders.place_order.await_count == adapter.max_retries


@pytest.mark.anyio
async def test_non_transient_error_does_not_retry(
    adapter: ProjectXAdapter, orders: AsyncMock
) -> None:
    orders.place_order.side_effect = ValueError("bad input")

    intent = OrderIntent(
        intent_id="intent-no-retry-1",
        account_id="acct-1",
        symbol="ES",
        side="buy",
        order_type="market",
        qty=1,
    )

    result = await adapter.place_order(intent)

    assert result.success is False
    assert "bad input" in (result.error_message or "")
    assert orders.place_order.await_count == 1


# ---------------------------------------------------------------------------
# Rejection mapping
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_rejection_maps_to_order_result(
    adapter: ProjectXAdapter, orders: AsyncMock
) -> None:
    orders.place_order.return_value = _make_response(
        success=False, order_id=0, error_message="Insufficient margin"
    )

    intent = OrderIntent(
        intent_id="intent-reject-1",
        account_id="acct-1",
        symbol="ES",
        side="sell",
        order_type="market",
        qty=10,
    )

    result = await adapter.place_order(intent)

    assert result.success is False
    assert result.order_id is None
    assert "Insufficient margin" in (result.error_message or "")
    assert result.raw_response is not None


# ---------------------------------------------------------------------------
# Idempotency
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_duplicate_intent_id_rejected_without_broker_call(
    adapter: ProjectXAdapter, orders: AsyncMock
) -> None:
    intent = OrderIntent(
        intent_id="intent-dup-1",
        account_id="acct-1",
        symbol="ES",
        side="buy",
        order_type="market",
        qty=1,
    )

    first = await adapter.place_order(intent)
    assert first.success is True

    second = await adapter.place_order(intent)
    assert second.success is False
    assert "Duplicate intent_id" in (second.error_message or "")

    assert orders.place_order.await_count == 1


# ---------------------------------------------------------------------------
# Validation / edge cases
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_unsupported_order_type_raises(adapter: ProjectXAdapter) -> None:
    intent = OrderIntent(
        intent_id="intent-bad-type-1",
        account_id="acct-1",
        symbol="ES",
        side="buy",
        order_type="unsupported",  # type: ignore[arg-type]
        qty=1,
    )

    with pytest.raises(ValueError, match="Unsupported order type"):
        await adapter.place_order(intent)


@pytest.mark.anyio
async def test_missing_order_manager_returns_failure(tmp_path: Path) -> None:
    audit_adapter = ProjectXAdapter(
        order_manager=None,
        position_manager=AsyncMock(),
        max_retries=1,
        base_delay_seconds=0.0,
    )

    intent = OrderIntent(
        intent_id="intent-no-manager-1",
        account_id="acct-1",
        symbol="ES",
        side="buy",
        order_type="market",
        qty=1,
    )

    result = await audit_adapter.place_order(intent)

    assert result.success is False
    assert "OrderManager not configured" in (result.error_message or "")
