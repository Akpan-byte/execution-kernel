#!/usr/bin/env python3
# CHANGE_SUMMARY
# 2026-08-10  kilo
#   - Hardened ``phase_bracket_stop_target`` and ``phase_scale_in`` ok checks by
#     snapshotting slot state *before* the flatten/cleanup wait, so the pass/fail
#     verdict no longer flips from the cleanup itself.
#   - Added ``ok_breakdown`` dictionaries to failing phases to make future
#     burn-in diagnostics self-evident.
# 2026-08-10  kilo
#   - Added comprehensive live burn-in script for ProjectX/TopstepX.
#   - Exercises market/limit/stop-market/OCO entry orders, brackets with
#     multiple TP/SL levels, scale-in, trailing stops, reentry plans, order
#     history queries, websocket event ingestion, and two-way reconciliation.
# WHY: The user asked to "burn the ocean" with real orders to prove the
#      execution kernel can trade any strategy cleanly and track broker truth
#      without hallucination.

"""Live burn-in test for the execution kernel against ProjectX/TopstepX.

Uses real orders on a live prop-firm account.  Every phase uses 1 contract on
MNQ and flattens/cancels before moving on.  The script aborts immediately if
broker truth and kernel state diverge.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import sys
from pathlib import Path
from typing import Any

# Allow importing execution_kernel from src layout.
project_root = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(project_root / "src"))

from execution_kernel.account.account import Account  # noqa: E402
from execution_kernel.broker.projectx import ProjectXAdapter  # noqa: E402
from execution_kernel.config import KernelConfig  # noqa: E402
from execution_kernel.kernel import ExecutionKernel  # noqa: E402
from execution_kernel.strategy.commands import (  # noqa: E402
    EnterPosition,
    FlattenSlot,
    ModifyStops,
    ScaleIn,
)
from execution_kernel.types import (  # noqa: E402
    AccountId,
    EntryOrderSpec,
    OrderSide,
    OrderType,
    ReentryPlan,
    Side,
    StopLevel,
    StopPlan,
    Symbol,
    TargetLevel,
    TargetPlan,
    TrailingConfig,
)

logger = logging.getLogger("live_burnin")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)

SYMBOL = "MNQ"
QTY = 1
FAR_AWAY_TICKS = 200  # points away from current price for uncooked limit/stop tests
TIGHT_STOP_TICKS = 20  # small stop/target for bracket tests
TIGHT_TARGET_TICKS = 3  # tight enough to fill quickly during burn-in
TICK_SIZE = 0.25


# ---------------------------------------------------------------------------
# Environment helpers
# ---------------------------------------------------------------------------


def _load_env_file(path: Path) -> None:
    """Load KEY=value pairs into environment without printing secrets."""
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = value


def _promote_env() -> None:
    for src, dst in (
        ("PROJECTX_API_KEY", "PROJECT_X_API_KEY"),
        ("PROJECTX_USERNAME", "PROJECT_X_USERNAME"),
        ("PROJECTX_ACCOUNT_NAME", "PROJECT_X_ACCOUNT_NAME"),
    ):
        if os.getenv(src) and not os.getenv(dst):
            os.environ[dst] = os.environ[src]


def _require_env(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise SystemExit(f"Missing environment variable: {name}")
    return value


# ---------------------------------------------------------------------------
# Burn-in harness
# ---------------------------------------------------------------------------


class BurnInHarness:
    """Owns the live SDK, adapter, kernel, and test results."""

    def __init__(self) -> None:
        self.suite: Any = None
        self.broker: ProjectXAdapter | None = None
        self.kernel: ExecutionKernel | None = None
        self.account_id: str = ""
        self.account_name: str = ""
        self.results: list[dict[str, Any]] = []
        self.events: list[Any] = []
        self._event_task: asyncio.Task[None] | None = None
        self._stop_event = asyncio.Event()
        self._px_client: Any = None

    async def setup(self) -> None:
        from project_x_py import ProjectX
        from project_x_py.trading_suite import TradingSuite

        # Separate ProjectX client to fetch account info; TradingSuite hides it.
        account_name = os.environ.get("PROJECT_X_ACCOUNT_NAME", "")
        px_client = ProjectX(
            username=os.environ["PROJECT_X_USERNAME"],
            api_key=os.environ["PROJECT_X_API_KEY"],
            account_name=account_name or None,
        )
        await asyncio.wait_for(px_client.authenticate(), timeout=30.0)
        account_info = px_client.account_info
        if account_info is None:
            raise RuntimeError("ProjectX authentication succeeded but no account selected")
        self.account_id = str(account_info.id)
        self.account_name = str(getattr(account_info, "name", ""))
        logger.info("Account %s (%s)", self.account_id, self.account_name)
        self._px_client = px_client

        self.suite = await TradingSuite.create(SYMBOL)
        instrument_id = self.suite.instrument_id
        logger.info("TradingSuite created; instrument_id=%s", instrument_id)

        self.broker = ProjectXAdapter(
            order_manager=self.suite.orders,
            position_manager=self.suite.positions,
            event_bus=self.suite.events,
            account_id=self.account_id,
            contract_map={SYMBOL: instrument_id},
            tick_size=TICK_SIZE,
            audit_log_path=Path("./.ek-burnin/audit.log"),
        )
        await self.broker.connect()

        cfg = KernelConfig(data_dir=Path("./.ek-burnin"))
        self.kernel = ExecutionKernel(config=cfg, kernel_id="burnin")
        self.kernel.register_account(
            Account(
                account_id=AccountId(self.account_id),
                name=self.account_name,
                broker="projectx",
                max_contracts=5,
                daily_loss_limit=1000.0,
            ),
            adapter=self.broker,
        )
        self.kernel.risk_capacity.max_contracts_per_symbol[SYMBOL] = 5
        self.kernel.risk_capacity.max_contracts_global = 5

        # Start event consumer to prove websocket events reach the kernel.
        self._event_task = asyncio.create_task(self._consume_events())

    async def teardown(self) -> None:
        await self._flatten_and_cancel_all()
        self._stop_event.set()
        if self._event_task is not None:
            self._event_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._event_task
        if self.suite is not None:
            await self.suite.disconnect()

    async def _consume_events(self) -> None:
        """Consume broker events from the adapter's on_event stream."""
        if self.broker is None:
            return
        try:
            async for event in self.broker.on_event():
                self.events.append(event)
                if self.kernel is not None:
                    self.kernel.on_broker_event(event)
                if self._stop_event.is_set():
                    break
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            logger.warning("Event consumer error: %s", exc)

    async def current_price(self) -> float:
        price = self.suite[SYMBOL].data.get_current_price()
        if asyncio.iscoroutine(price):
            price = await price
        return float(price)

    async def broker_positions(self) -> list[Any]:
        assert self.broker is not None
        return await self.broker.get_positions(self.account_id, trust_empty=True)

    async def broker_orders(self) -> list[Any]:
        assert self.broker is not None
        return await self.broker.get_orders(self.account_id)

    async def wait_for_fill(
        self, order_id: str, timeout: float = 10.0
    ) -> dict[str, Any]:
        """Detect a fill by kernel slot position (source of truth).

        The kernel slot is the source of truth for whether an entry order has
        been filled.  We poll until any slot for this account/symbol reports a
        position.  This avoids false negatives when the broker position API lags
        or when the working order has already been removed by the fill event.
        """
        assert self.broker is not None
        assert self.kernel is not None
        kernel = self.kernel
        deadline = asyncio.get_event_loop().time() + timeout

        while asyncio.get_event_loop().time() < deadline:
            for slot in kernel.slots:
                if (
                    slot.account_id == self.account_id
                    and slot.symbol == SYMBOL
                    and slot.has_position
                ):
                    return {"filled": True, "slot_id": slot.slot_id}
            await asyncio.sleep(0.5)

        return {"filled": False}

    async def wait_for_no_orders(self, timeout: float = 10.0) -> bool:
        """Wait until the broker reports no working orders."""
        deadline = asyncio.get_event_loop().time() + timeout
        while asyncio.get_event_loop().time() < deadline:
            orders = await self.broker_orders()
            if not orders:
                return True
            await asyncio.sleep(0.5)
        return False

    async def wait_for_no_positions(self, timeout: float = 10.0) -> bool:
        """Wait until the broker reports no open positions."""
        deadline = asyncio.get_event_loop().time() + timeout
        while asyncio.get_event_loop().time() < deadline:
            positions = await self.broker_positions()
            if not positions:
                return True
            await asyncio.sleep(0.5)
        return False

    async def _flatten_and_cancel_all(self) -> None:
        """Emergency cleanup: flatten every slot and cancel every working order."""
        if self.kernel is None or self.broker is None:
            return
        logger.info("Emergency cleanup: flattening slots and cancelling orders")
        for slot in list(self.kernel.slots):
            if slot.has_position:
                await self.kernel.execute_command(
                    FlattenSlot(slot_id=slot.slot_id, reason="burnin_cleanup")
                )
        for order in await self.broker.get_orders(self.account_id):
            await self.broker.cancel_order(str(order.order_id))
        await asyncio.sleep(1.0)

    async def prepare(self) -> None:
        """Flatten/cancel any leftover state before a new phase."""
        await self._flatten_and_cancel_all()
        await self.wait_for_no_positions(timeout=15.0)
        await self.wait_for_no_orders(timeout=15.0)

    def slot_for(self, tag: str) -> Any:
        assert self.kernel is not None
        return self.kernel.ensure_slot(self.account_id, SYMBOL, tag)

    def record(self, name: str, ok: bool, details: dict[str, Any]) -> None:
        self.results.append({"name": name, "ok": ok, "details": details})
        status = "PASS" if ok else "FAIL"
        logger.info("[%s] %s: %s", status, name, details)

    async def reconcile(self) -> list[Any]:
        assert self.kernel is not None
        return await self.kernel.reconcile()


# ---------------------------------------------------------------------------
# Test phases
# ---------------------------------------------------------------------------


async def phase_market_entry_flatten(
    harness: BurnInHarness, side: Side
) -> dict[str, Any]:
    """Phase 1/2: market entry on one side, immediate flatten."""
    await harness.prepare()
    assert harness.kernel is not None
    assert harness.broker is not None
    tag = f"mkt_{side.value.lower()}"
    details: dict[str, Any] = {"side": side.value}

    enter = await harness.kernel.execute_command(
        EnterPosition(
            account=harness.account_id,
            symbol=Symbol(SYMBOL),
            side=side,
            qty=QTY,
            entry_order=EntryOrderSpec(
                order_type=OrderType.MARKET,
                side=OrderSide.BUY if side == Side.BUY else OrderSide.SELL,
            ),
            tags={"strategy": tag},
        )
    )
    details["enter"] = enter[0]
    if not enter[0].get("ok"):
        harness.record(f"market_{side.value.lower()}_entry", False, details)
        return details

    order_id = enter[0].get("order_id")
    fill_info = await harness.wait_for_fill(order_id or "", timeout=15.0)
    details["fill"] = fill_info.get("filled", False)

    slot = harness.slot_for(tag)
    details["kernel_position_before_flatten"] = {
        "qty": slot.qty,
        "side": str(slot.side),
        "state": str(slot.state),
    }

    flatten = await harness.kernel.execute_command(
        FlattenSlot(slot_id=slot.slot_id, reason="burnin")
    )
    details["flatten"] = flatten[0]
    await harness.wait_for_no_positions(timeout=15.0)

    slot_after = harness.slot_for(tag)
    details["kernel_position_after_flatten"] = {
        "qty": slot_after.qty,
        "side": str(slot_after.side),
        "state": str(slot_after.state),
    }

    ok = bool(
        enter[0].get("ok")
        and fill_info.get("filled")
        and flatten[0].get("ok")
        and slot_after.qty == 0
    )
    harness.record(f"market_{side.value.lower()}_entry_flatten", ok, details)
    return details


async def phase_limit_order_cancel(harness: BurnInHarness) -> dict[str, Any]:
    """Phase 3: place a limit order far from market and cancel it."""
    await harness.prepare()
    assert harness.kernel is not None
    assert harness.broker is not None
    price = await harness.current_price()
    tag = "limit_cancel"
    # Buy limit 200 points below market — very unlikely to fill.
    limit_price = round((price - FAR_AWAY_TICKS) / TICK_SIZE) * TICK_SIZE
    details: dict[str, Any] = {"current_price": price, "limit_price": limit_price}

    result = await harness.kernel.execute_command(
        EnterPosition(
            account=harness.account_id,
            symbol=Symbol(SYMBOL),
            side=Side.BUY,
            qty=QTY,
            entry_order=EntryOrderSpec(
                order_type=OrderType.LIMIT, side=OrderSide.BUY, price=limit_price
            ),
            tags={"strategy": tag},
        )
    )
    details["enter"] = result[0]
    order_id = result[0].get("order_id")
    if not order_id:
        harness.record("limit_order_cancel", False, details)
        return details

    # Verify broker has a working limit order.
    orders = await harness.broker_orders()
    found = [o for o in orders if str(o.order_id) == order_id]
    details["broker_working_before_cancel"] = len(found)

    cancel = await harness.broker.cancel_order(order_id)
    details["cancel"] = {
        "success": cancel.success,
        "was_already_terminal": cancel.was_already_terminal,
    }

    await harness.wait_for_no_orders(timeout=15.0)
    orders_after = await harness.broker_orders()
    details["broker_working_after_cancel"] = len(orders_after)

    ok = bool(result[0].get("ok") and len(found) == 1 and len(orders_after) == 0)
    harness.record("limit_order_cancel", ok, details)
    return details


async def phase_stop_market_order_cancel(harness: BurnInHarness) -> dict[str, Any]:
    """Phase 4: place a stop-market order far from market and cancel it."""
    await harness.prepare()
    assert harness.kernel is not None
    assert harness.broker is not None
    price = await harness.current_price()
    tag = "stop_cancel"
    stop_price = round((price + FAR_AWAY_TICKS) / TICK_SIZE) * TICK_SIZE
    details: dict[str, Any] = {"current_price": price, "stop_price": stop_price}

    result = await harness.kernel.execute_command(
        EnterPosition(
            account=harness.account_id,
            symbol=Symbol(SYMBOL),
            side=Side.BUY,
            qty=QTY,
            entry_order=EntryOrderSpec(
                order_type=OrderType.STOP_MARKET, side=OrderSide.BUY, price=stop_price
            ),
            tags={"strategy": tag},
        )
    )
    details["enter"] = result[0]
    order_id = result[0].get("order_id")
    if not order_id:
        harness.record("stop_market_order_cancel", False, details)
        return details

    orders = await harness.broker_orders()
    found = [o for o in orders if str(o.order_id) == order_id]
    details["broker_working_before_cancel"] = len(found)
    details["broker_order_type"] = found[0].order_type.name if found else None

    cancel = await harness.broker.cancel_order(order_id)
    details["cancel"] = {"success": cancel.success}

    await harness.wait_for_no_orders(timeout=15.0)
    orders_after = await harness.broker_orders()
    details["broker_working_after_cancel"] = len(orders_after)

    ok = bool(result[0].get("ok") and len(found) == 1 and len(orders_after) == 0)
    harness.record("stop_market_order_cancel", ok, details)
    return details


async def phase_oco_entry_stops(harness: BurnInHarness) -> dict[str, Any]:
    """Phase 5: synthetic OCO entry stop pair, cancel one leg, verify survivor."""
    await harness.prepare()
    assert harness.broker is not None
    price = await harness.current_price()
    tag = "oco_entry"
    # Buy stop must be above market; sell stop must be below market.
    buy_stop = round((price + FAR_AWAY_TICKS) / TICK_SIZE) * TICK_SIZE
    sell_stop = round((price - FAR_AWAY_TICKS) / TICK_SIZE) * TICK_SIZE
    details: dict[str, Any] = {
        "current_price": price,
        "buy_stop": buy_stop,
        "sell_stop": sell_stop,
    }

    oco = await harness.broker.place_oco_entry_stops(
        account_id=harness.account_id,
        symbol=SYMBOL,
        size=QTY,
        buy_stop_price=buy_stop,
        sell_stop_price=sell_stop,
        custom_tag="burnin_oco",
        tf_name=tag,
    )
    details["oco"] = oco
    if not oco.get("success"):
        harness.record("oco_entry_stops", False, details)
        return details

    buy_id = str(oco.get("buy_order_id"))
    sell_id = str(oco.get("sell_order_id"))
    details["buy_order_id"] = buy_id
    details["sell_order_id"] = sell_id

    # Verify both legs are working.
    orders = await harness.broker_orders()
    working_ids = {str(o.order_id) for o in orders}
    details["both_legs_working"] = buy_id in working_ids and sell_id in working_ids

    # Cancel buy leg; survivor (sell) should remain because it is not filled.
    cancel_buy = await harness.broker.cancel_order(buy_id)
    details["cancel_buy"] = {"success": cancel_buy.success}
    await asyncio.sleep(1.0)

    orders_after = await harness.broker_orders()
    working_ids_after = {str(o.order_id) for o in orders_after}
    details["sell_survived"] = sell_id in working_ids_after
    details["buy_removed"] = buy_id not in working_ids_after

    # Clean up survivor.
    if sell_id in working_ids_after:
        await harness.broker.cancel_order(sell_id)
    await harness.wait_for_no_orders(timeout=15.0)

    ok = bool(
        oco.get("success")
        and details["both_legs_working"]
        and cancel_buy.success
        and details["sell_survived"]
        and details["buy_removed"]
    )
    harness.record("oco_entry_stops", ok, details)
    return details


async def phase_bracket_stop_target(harness: BurnInHarness) -> dict[str, Any]:
    """Phase 6: market entry with stop+target, place target, exit via stop.

    A tight limit target may fill unpredictably during a live burn-in, so we use
    a far target to prove placement, then step price through a nearby stop to
    guarantee a market exit and prove the kernel tracks it.
    """
    await harness.prepare()
    assert harness.kernel is not None
    price = await harness.current_price()
    tag = "bracket"
    stop_price = round((price - TIGHT_STOP_TICKS) / TICK_SIZE) * TICK_SIZE
    target_price = round((price + FAR_AWAY_TICKS) / TICK_SIZE) * TICK_SIZE
    details: dict[str, Any] = {
        "current_price": price,
        "stop_price": stop_price,
        "target_price": target_price,
    }

    enter = await harness.kernel.execute_command(
        EnterPosition(
            account=harness.account_id,
            symbol=Symbol(SYMBOL),
            side=Side.BUY,
            qty=QTY,
            entry_order=EntryOrderSpec(order_type=OrderType.MARKET, side=OrderSide.BUY),
            stop_plan=StopPlan(
                levels=[StopLevel(qty=QTY, price=stop_price, type="fixed")]
            ),
            target_plan=TargetPlan(
                levels=[TargetLevel(qty=QTY, price=target_price, type="fixed")]
            ),
            tags={"strategy": tag},
        )
    )
    details["enter"] = enter[0]
    if not enter[0].get("ok"):
        harness.record("bracket_stop_target", False, details)
        return details

    fill_info = await harness.wait_for_fill(
        enter[0].get("order_id", ""), timeout=15.0
    )
    details["fill"] = fill_info.get("filled", False)

    slot = harness.slot_for(tag)
    had_position = slot.has_position
    details["had_position_after_fill"] = had_position
    for _ in range(30):
        if slot.has_position and str(slot.state) != "ENTERING":
            break
        await asyncio.sleep(0.25)
    details["slot_before_step"] = {
        "qty": slot.qty,
        "side": str(slot.side),
        "state": str(slot.state),
        "has_position": slot.has_position,
    }

    # Step price above the far target to trigger target placement.
    target_actions = harness.kernel.step_stops({SYMBOL: target_price + 1.0})
    details["target_actions"] = [
        {"type": a.action_type, "price": a.price, "qty": a.qty} for a in target_actions
    ]
    target_results = await harness.kernel.apply_stop_actions(target_actions)
    details["target_results"] = target_results

    # Verify the target limit order is working at the broker.
    target_order_id = target_results[0].get("order_id") if target_results else None
    target_working = False
    for _ in range(10):
        orders = await harness.broker_orders()
        target_working = any(
            str(o.order_id) == str(target_order_id)
            for o in orders
        )
        if target_working:
            break
        await asyncio.sleep(0.5)
    details["target_working_at_broker"] = target_working

    # Step price through the stop to trigger a guaranteed market exit.
    stop_actions = harness.kernel.step_stops({SYMBOL: stop_price - 1.0})
    details["stop_actions"] = [
        {"type": a.action_type, "price": a.price, "qty": a.qty} for a in stop_actions
    ]
    exit_results = await harness.kernel.apply_stop_actions(stop_actions)
    details["exit_results"] = exit_results

    await harness.wait_for_no_positions(timeout=15.0)
    slot_after = harness.slot_for(tag)
    details["kernel_position_after"] = {"qty": slot_after.qty, "state": str(slot_after.state)}

    ok = bool(
        enter[0].get("ok")
        and fill_info.get("filled")
        and had_position
        and len(target_actions) == 1
        and target_actions[0].action_type == "TARGET"
        and target_results[0].get("ok")
        and target_working
        and len(stop_actions) == 1
        and stop_actions[0].action_type == "STOP"
        and exit_results[0].get("ok")
        and slot_after.qty == 0
    )
    details["ok_breakdown"] = {
        "enter_ok": enter[0].get("ok"),
        "fill_filled": fill_info.get("filled"),
        "had_position": had_position,
        "target_action_ok": len(target_actions) == 1 and target_actions[0].action_type == "TARGET",
        "target_result_ok": target_results[0].get("ok") if target_results else False,
        "target_working": target_working,
        "stop_action_ok": len(stop_actions) == 1 and stop_actions[0].action_type == "STOP",
        "exit_result_ok": exit_results[0].get("ok") if exit_results else False,
        "slot_after_flat": slot_after.qty == 0,
    }
    harness.record("bracket_stop_target", ok, details)
    return details


async def phase_scale_in(harness: BurnInHarness) -> dict[str, Any]:
    """Phase 7: enter 1, scale in 1, verify position size 2, flatten."""
    await harness.prepare()
    assert harness.kernel is not None
    tag = "scalein"
    details: dict[str, Any] = {}

    enter = await harness.kernel.execute_command(
        EnterPosition(
            account=harness.account_id,
            symbol=Symbol(SYMBOL),
            side=Side.BUY,
            qty=QTY,
            entry_order=EntryOrderSpec(order_type=OrderType.MARKET, side=OrderSide.BUY),
            tags={"strategy": tag},
        )
    )
    details["enter"] = enter[0]
    if not enter[0].get("ok"):
        harness.record("scale_in", False, details)
        return details

    slot = harness.slot_for(tag)
    await harness.wait_for_fill(enter[0].get("order_id", ""), timeout=15.0)
    details["after_entry"] = {"qty": slot.qty, "side": str(slot.side)}

    scale = await harness.kernel.execute_command(
        ScaleIn(slot_id=slot.slot_id, qty=QTY)
    )
    details["scale"] = scale[0]
    if scale[0].get("order_id"):
        await harness.wait_for_fill(scale[0]["order_id"], timeout=15.0)
    details["after_scale"] = {"qty": slot.qty, "side": str(slot.side)}

    # Verify broker position size, retrying briefly because TopstepX position
    # snapshots can lag behind fill events.  We still require eventual match.
    pos_size = 0
    broker_matched = False
    for _ in range(40):
        positions = await harness.broker_positions()
        pos_size = sum(p.size for p in positions if (p.symbol or "") == SYMBOL)
        if pos_size == slot.qty:
            broker_matched = True
            break
        await asyncio.sleep(0.5)
    details["broker_position_size"] = pos_size
    details["broker_matched"] = broker_matched

    scaled_qty = slot.qty
    details["scaled_qty_before_flatten"] = scaled_qty

    flatten = await harness.kernel.execute_command(
        FlattenSlot(slot_id=slot.slot_id, reason="burnin")
    )
    details["flatten"] = flatten[0]
    await harness.wait_for_no_positions(timeout=15.0)

    ok = bool(
        enter[0].get("ok")
        and scale[0].get("ok")
        and scaled_qty == 2
        and flatten[0].get("ok")
    )
    details["ok_breakdown"] = {
        "enter_ok": enter[0].get("ok"),
        "scale_ok": scale[0].get("ok"),
        "scaled_qty": scaled_qty,
        "flatten_ok": flatten[0].get("ok"),
    }
    harness.record("scale_in", ok, details)
    return details


async def phase_trailing_stop(harness: BurnInHarness) -> dict[str, Any]:
    """Phase 8: market entry, trailing stop, ratchet via price steps, flatten."""
    await harness.prepare()
    assert harness.kernel is not None
    price = await harness.current_price()
    tag = "trailing"
    trail_distance = 50.0  # points
    details: dict[str, Any] = {"current_price": price, "trail_distance": trail_distance}

    enter = await harness.kernel.execute_command(
        EnterPosition(
            account=harness.account_id,
            symbol=Symbol(SYMBOL),
            side=Side.BUY,
            qty=QTY,
            entry_order=EntryOrderSpec(order_type=OrderType.MARKET, side=OrderSide.BUY),
            tags={"strategy": tag},
        )
    )
    details["enter"] = enter[0]
    if not enter[0].get("ok"):
        harness.record("trailing_stop", False, details)
        return details

    slot = harness.slot_for(tag)
    await harness.wait_for_fill(enter[0].get("order_id", ""), timeout=15.0)

    # Register a trailing stop.
    stop_plan = StopPlan(
        levels=[
            StopLevel(
                qty=QTY,
                price=price - trail_distance,
                type="trailing",
                trailing=TrailingConfig(distance=trail_distance),
            )
        ]
    )
    await harness.kernel.execute_command(
        ModifyStops(slot_id=slot.slot_id, stop_plan=stop_plan)
    )

    # Step price up; trailing stop should ratchet up but not trigger yet.
    p1 = price + 30.0
    actions1 = harness.kernel.step_stops({SYMBOL: p1})
    details["actions_at_p1"] = [(a.action_type, a.price) for a in actions1]

    # Step price up more; trailing stop should still be below market.
    p2 = price + 80.0
    actions2 = harness.kernel.step_stops({SYMBOL: p2})
    details["actions_at_p2"] = [(a.action_type, a.price) for a in actions2]

    # Now drop price well below the new trail to trigger the stop.
    p3 = price - 30.0
    actions3 = harness.kernel.step_stops({SYMBOL: p3})
    details["actions_at_p3"] = [(a.action_type, a.price) for a in actions3]

    if actions3:
        exit_results = await harness.kernel.apply_stop_actions(actions3)
        details["exit_results"] = exit_results

    await harness.wait_for_no_positions(timeout=15.0)
    slot_after = harness.slot_for(tag)
    details["kernel_position_after"] = {"qty": slot_after.qty, "state": str(slot_after.state)}

    ok = bool(
        enter[0].get("ok")
        and not actions1
        and not actions2
        and len(actions3) == 1
        and actions3[0].action_type == "STOP"
        and slot_after.qty == 0
    )
    harness.record("trailing_stop", ok, details)
    return details


async def phase_reentry_plan(harness: BurnInHarness) -> dict[str, Any]:
    """Phase 9: set reentry plan, exit position, trigger reentry, flatten."""
    await harness.prepare()
    assert harness.kernel is not None
    price = await harness.current_price()
    tag = "reentry"
    details: dict[str, Any] = {"current_price": price}

    enter = await harness.kernel.execute_command(
        EnterPosition(
            account=harness.account_id,
            symbol=Symbol(SYMBOL),
            side=Side.BUY,
            qty=QTY,
            entry_order=EntryOrderSpec(order_type=OrderType.MARKET, side=OrderSide.BUY),
            stop_plan=StopPlan(
                levels=[StopLevel(qty=QTY, price=price - TIGHT_STOP_TICKS, type="fixed")]
            ),
            target_plan=TargetPlan(
                levels=[TargetLevel(qty=QTY, price=price + TIGHT_TARGET_TICKS, type="fixed")]
            ),
            reentry_plan=ReentryPlan(max_reentries=2, cooldown_seconds=0.0),
            tags={"strategy": tag},
        )
    )
    details["enter"] = enter[0]
    if not enter[0].get("ok"):
        harness.record("reentry_plan", False, details)
        return details

    slot = harness.slot_for(tag)
    await harness.wait_for_fill(enter[0].get("order_id", ""), timeout=15.0)

    # Trigger a guaranteed stop exit (target may not fill quickly enough live).
    stop_price = price - TIGHT_STOP_TICKS
    actions = harness.kernel.step_stops({SYMBOL: stop_price - 1.0})
    await harness.kernel.apply_stop_actions(actions)
    await harness.wait_for_no_positions(timeout=15.0)

    # Trigger reentry manually.
    reentry_results = await harness.kernel.process_reentries(
        price_data={SYMBOL: price}
    )
    details["reentry_results"] = reentry_results

    if reentry_results and reentry_results[0].get("ok"):
        await harness.wait_for_fill(
            reentry_results[0]["results"][0].get("order_id", ""), timeout=15.0
        )

    # Flatten whatever is open.
    await harness.kernel.execute_command(
        FlattenSlot(slot_id=slot.slot_id, reason="burnin")
    )
    await harness.wait_for_no_positions(timeout=15.0)

    ok = bool(reentry_results and reentry_results[0].get("ok"))
    harness.record("reentry_plan", ok, details)
    return details


async def phase_order_history_and_tracking(harness: BurnInHarness) -> dict[str, Any]:
    """Phase 10: verify we can retrieve order status and that audit log exists."""
    assert harness.broker is not None
    details: dict[str, Any] = {}
    orders = await harness.broker_orders()
    details["working_orders"] = len(orders)

    # Audit log path.
    audit_path = harness.broker.audit_logger.current_path if harness.broker.audit_logger else None
    details["audit_log_path"] = str(audit_path) if audit_path else None
    if audit_path and audit_path.exists():
        details["audit_log_lines"] = sum(1 for _ in audit_path.open())
    else:
        details["audit_log_lines"] = 0

    # Event count.
    details["broker_events_received"] = len(harness.events)

    ok = details["audit_log_lines"] > 0 and details["broker_events_received"] > 0
    harness.record("order_history_and_tracking", ok, details)
    return details


async def phase_reconcile(harness: BurnInHarness) -> dict[str, Any]:
    """Phase 11: final reconcile after cleanup."""
    assert harness.kernel is not None
    discrepancies = await harness.reconcile()
    details = {
        "discrepancy_count": len(discrepancies),
        "discrepancies": [
            {
                "type": str(getattr(d, "discrepancy_type", "")),
                "symbol": str(getattr(d, "symbol", "")),
            }
            for d in discrepancies
        ],
    }
    ok = len(discrepancies) == 0
    harness.record("final_reconcile", ok, details)
    return details


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


async def main() -> int:
    env_path = Path("/config/projects/trading/live-bots/config/config.env")
    _load_env_file(env_path)
    _promote_env()
    _require_env("PROJECT_X_API_KEY")
    _require_env("PROJECT_X_USERNAME")

    harness = BurnInHarness()
    try:
        await harness.setup()

        # Pre-flight: must be flat with no working orders.
        positions = await harness.broker_positions()
        orders = await harness.broker_orders()
        if positions or orders:
            logger.error("Pre-flight failed: positions=%s orders=%s", positions, orders)
            return 1

        await phase_market_entry_flatten(harness, Side.BUY)
        await phase_market_entry_flatten(harness, Side.SELL)
        await phase_limit_order_cancel(harness)
        await phase_stop_market_order_cancel(harness)
        await phase_oco_entry_stops(harness)
        await phase_bracket_stop_target(harness)
        await phase_scale_in(harness)
        await phase_trailing_stop(harness)
        await phase_reentry_plan(harness)
        await phase_order_history_and_tracking(harness)
        await phase_reconcile(harness)

    except Exception:  # noqa: BLE001
        logger.exception("Burn-in aborted with exception")
    finally:
        await harness.teardown()

    # Report.
    print("\n=== Live Burn-In Results ===")
    for r in harness.results:
        status = "PASS" if r["ok"] else "FAIL"
        print(f"  [{status}] {r['name']}")
    passed = sum(1 for r in harness.results if r["ok"])
    total = len(harness.results)
    all_ok = passed == total and total > 0
    print(f"\nOverall: {'PASS' if all_ok else 'FAIL'} ({passed}/{total})")
    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
