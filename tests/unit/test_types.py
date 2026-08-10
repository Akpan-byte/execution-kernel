# CHANGE_SUMMARY
# 2026-08-09  coder
#   - Added unit tests for execution_kernel.types: construction, frozen
#     immutability, helper properties, and validation guards.
# WHY: Exercise the Phase 0 type foundation before downstream modules depend on
#      it; catch breaking changes to helpers or constructors early.

from __future__ import annotations

from dataclasses import FrozenInstanceError
from datetime import datetime, timezone

import pytest

from execution_kernel.types import (
    AccountId,
    AccountSnapshot,
    Bar,
    ContractId,
    Direction,
    Fill,
    FillId,
    OrderId,
    OrderStatus,
    OrderType,
    Position,
    PositionSnapshot,
    Price,
    Quantity,
    Quote,
    RiskCheck,
    Side,
    Symbol,
    TimeInForce,
    WorkingOrder,
)


class TestEnums:
    def test_side_properties(self) -> None:
        assert Side.BUY.is_buy
        assert not Side.BUY.is_sell
        assert Side.SELL.is_sell
        assert Side.BUY.opposite is Side.SELL
        assert Side.SELL.opposite is Side.BUY

    def test_direction_properties(self) -> None:
        assert Direction.LONG.is_long
        assert Direction.LONG.sign == 1
        assert Direction.LONG.signed_size(5) == 5
        assert Direction.SHORT.signed_size(3) == -3
        assert Direction.from_side(Side.BUY) is Direction.LONG
        assert Direction.from_side(Side.SELL) is Direction.SHORT
        assert Direction.from_sign(1) is Direction.LONG
        assert Direction.from_sign(-1) is Direction.SHORT

    def test_order_status_terminal(self) -> None:
        assert OrderStatus.FILLED.is_terminal
        assert OrderStatus.CANCELLED.is_terminal
        assert OrderStatus.EXPIRED.is_terminal
        assert OrderStatus.REJECTED.is_terminal
        assert not OrderStatus.OPEN.is_terminal
        assert not OrderStatus.PARTIAL.is_terminal
        assert OrderStatus.OPEN.is_working
        assert OrderStatus.PARTIAL.is_working
        assert not OrderStatus.FILLED.is_working


class TestMarketData:
    def test_bar_construction(self) -> None:
        ts = datetime(2026, 8, 9, 10, 30, tzinfo=timezone.utc)
        bar = Bar(
            timestamp=ts,
            open=45000.0,
            high=45100.0,
            low=44900.0,
            close=45050.0,
            volume=1000,
            symbol=Symbol("YM"),
        )
        assert bar.close == 45050.0
        assert bar.volume == 1000

    def test_quote_construction(self) -> None:
        quote = Quote(
            contract_id=ContractId("CON.F.US.YM.U26"),
            bid=45000.0,
            ask=45001.0,
        )
        assert quote.bid == 45000.0
        assert quote.last_price is None


class TestFill:
    def test_fill_signed_qty(self) -> None:
        ts = datetime.now(timezone.utc)
        buy = Fill(
            fill_id=FillId("f1"),
            order_id=OrderId("o1"),
            account_id=AccountId("acc1"),
            contract_id=ContractId("YM"),
            side=Side.BUY,
            qty=2,
            price=45000.0,
            timestamp=ts,
        )
        assert buy.is_buy
        assert buy.signed_qty == 2

        sell = Fill(
            fill_id=FillId("f2"),
            order_id=OrderId("o1"),
            account_id=AccountId("acc1"),
            contract_id=ContractId("YM"),
            side=Side.SELL,
            qty=2,
            price=45100.0,
            timestamp=ts,
        )
        assert not sell.is_buy
        assert sell.signed_qty == -2

    def test_fill_validation(self) -> None:
        ts = datetime.now(timezone.utc)
        with pytest.raises(ValueError, match="qty must be positive"):
            Fill(
                fill_id=FillId("f1"),
                order_id=OrderId("o1"),
                account_id=AccountId("acc1"),
                contract_id=ContractId("YM"),
                side=Side.BUY,
                qty=0,
                price=45000.0,
                timestamp=ts,
            )
        with pytest.raises(ValueError, match="price cannot be negative"):
            Fill(
                fill_id=FillId("f1"),
                order_id=OrderId("o1"),
                account_id=AccountId("acc1"),
                contract_id=ContractId("YM"),
                side=Side.BUY,
                qty=1,
                price=-1.0,
                timestamp=ts,
            )


class TestPosition:
    def test_signed_size_and_flat(self) -> None:
        pos = Position(
            account_id=AccountId("acc1"),
            contract_id=ContractId("YM"),
            direction=Direction.SHORT,
            size=3,
            average_price=45000.0,
        )
        assert pos.signed_size == -3
        assert not pos.is_flat
        assert not pos.is_long

    def test_flat_position_requires_zero_average(self) -> None:
        with pytest.raises(ValueError, match="average_price=0.0"):
            Position(
                account_id=AccountId("acc1"),
                contract_id=ContractId("YM"),
                direction=Direction.LONG,
                size=0,
                average_price=45000.0,
            )

    def test_position_is_frozen(self) -> None:
        pos = Position(
            account_id=AccountId("acc1"),
            contract_id=ContractId("YM"),
            direction=Direction.LONG,
            size=1,
            average_price=45000.0,
        )
        with pytest.raises(FrozenInstanceError):
            pos.size = 2  # type: ignore[misc]


class TestWorkingOrder:
    def test_properties(self) -> None:
        order = WorkingOrder(
            order_id=OrderId("o1"),
            account_id=AccountId("acc1"),
            contract_id=ContractId("YM"),
            side=Side.BUY,
            order_type=OrderType.LIMIT,
            status=OrderStatus.OPEN,
            qty=5,
            filled_qty=2,
            limit_price=45000.0,
        )
        assert order.is_buy
        assert order.remaining_qty == 3
        assert order.is_working
        assert not order.is_filled

    def test_filled_state(self) -> None:
        order = WorkingOrder(
            order_id=OrderId("o2"),
            account_id=AccountId("acc1"),
            contract_id=ContractId("YM"),
            side=Side.SELL,
            order_type=OrderType.MARKET,
            status=OrderStatus.FILLED,
            qty=2,
            filled_qty=2,
        )
        assert order.is_filled
        assert not order.is_working

    def test_filled_qty_validation(self) -> None:
        with pytest.raises(ValueError, match="filled_qty must be in"):
            WorkingOrder(
                order_id=OrderId("o1"),
                account_id=AccountId("acc1"),
                contract_id=ContractId("YM"),
                side=Side.BUY,
                order_type=OrderType.LIMIT,
                status=OrderStatus.OPEN,
                qty=2,
                filled_qty=3,
            )


class TestSnapshots:
    def test_position_snapshot_signed_size(self) -> None:
        snap = PositionSnapshot(
            account_id=AccountId("acc1"),
            contract_id=ContractId("YM"),
            direction=Direction.SHORT,
            size=4,
            average_price=45000.0,
        )
        assert snap.signed_size == -4

    def test_account_snapshot_equity(self) -> None:
        snap = AccountSnapshot(
            account_id=AccountId("acc1"),
            name="Test",
            balance=50000.0,
            unrealized_pnl=-500.0,
        )
        assert snap.effective_equity() == 49500.0

        snap2 = AccountSnapshot(
            account_id=AccountId("acc2"),
            name="Test2",
            balance=50000.0,
            equity=51000.0,
        )
        assert snap2.effective_equity() == 51000.0


class TestRiskCheck:
    def test_allowed_and_denied(self) -> None:
        ok = RiskCheck(allow=True, max_qty=5)
        assert not ok.denied

        no = RiskCheck(allow=False, reason="daily loss limit", limit_hit="daily_loss")
        assert no.denied
        assert no.limit_hit == "daily_loss"


class TestImmutability:
    def test_working_order_is_frozen(self) -> None:
        order = WorkingOrder(
            order_id=OrderId("o1"),
            account_id=AccountId("acc1"),
            contract_id=ContractId("YM"),
            side=Side.BUY,
            order_type=OrderType.LIMIT,
            status=OrderStatus.OPEN,
            qty=1,
        )
        with pytest.raises(FrozenInstanceError):
            order.qty = 2  # type: ignore[misc]
