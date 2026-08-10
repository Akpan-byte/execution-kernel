#!/usr/bin/env python3
"""Minimal live debug: place one market order and inspect kernel state."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import sys
from pathlib import Path
from typing import Any

project_root = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(project_root / "src"))

from execution_kernel.account.account import Account  # noqa: E402
from execution_kernel.broker.projectx import ProjectXAdapter  # noqa: E402
from execution_kernel.config import KernelConfig  # noqa: E402
from execution_kernel.kernel import ExecutionKernel  # noqa: E402
from execution_kernel.strategy.commands import EnterPosition, FlattenSlot  # noqa: E402
from execution_kernel.types import (  # noqa: E402
    AccountId,
    EntryOrderSpec,
    OrderSide,
    OrderType,
    Side,
    Symbol,
)

logger = logging.getLogger("debug_one_fill")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)


def _load_env_file(path: Path) -> None:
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


async def main() -> None:
    env_path = Path("/config/projects/trading/live-bots/config/config.env")
    _load_env_file(env_path)
    _promote_env()
    for name in ("PROJECT_X_API_KEY", "PROJECT_X_USERNAME"):
        if not os.getenv(name):
            raise SystemExit(f"Missing env var: {name}")

    from project_x_py import ProjectX
    from project_x_py.trading_suite import TradingSuite

    account_name = os.environ.get("PROJECT_X_ACCOUNT_NAME", "")
    px_client = ProjectX(
        username=os.environ["PROJECT_X_USERNAME"],
        api_key=os.environ["PROJECT_X_API_KEY"],
        account_name=account_name or None,
    )
    await asyncio.wait_for(px_client.authenticate(), timeout=30.0)
    if px_client.account_info is None:
        raise RuntimeError("ProjectX authentication succeeded but no account selected")
    account_id = str(px_client.account_info.id)
    logger.info("Account %s", account_id)

    suite = await TradingSuite.create("MNQ")
    instrument_id = suite.instrument_id
    logger.info("Instrument %s", instrument_id)

    broker = ProjectXAdapter(
        order_manager=suite.orders,
        position_manager=suite.positions,
        event_bus=suite.events,
        account_id=account_id,
        contract_map={"MNQ": str(instrument_id)},
        tick_size=0.25,
        audit_log_path=Path("./.ek-debug/audit.log"),
    )
    await broker.connect()

    kernel = ExecutionKernel(config=KernelConfig(data_dir=Path("./.ek-debug")), kernel_id="debug")
    kernel.register_account(
        Account(
            account_id=AccountId(account_id),
            name=account_name,
            broker="projectx",
            max_contracts=5,
            daily_loss_limit=1000.0,
        ),
        adapter=broker,
    )
    kernel.risk_capacity.max_contracts_per_symbol["MNQ"] = 5
    kernel.risk_capacity.max_contracts_global = 5

    stop_event = asyncio.Event()
    events_seen: list[Any] = []

    async def consume() -> None:
        async for event in broker.on_event():
            events_seen.append(event)
            logger.info(
                "EVENT -> %s order_id=%s fill_qty=%s slot_id_tag=%s",
                type(event).__name__,
                getattr(event, "broker_order_id", None),
                getattr(event, "fill_qty", None),
                (getattr(event, "tags", None) or {}).get("slot_id"),
            )
            kernel.on_broker_event(event)
            slot = list(kernel._slots.values())[0] if kernel._slots else None
            if slot:
                logger.info(
                    "SLOT after event: state=%s qty=%s side=%s has_pos=%s pending=%s",
                    slot.state,
                    slot.qty,
                    slot.side,
                    slot.has_position,
                    slot.is_busy,
                )
            if stop_event.is_set():
                break

    consumer = asyncio.create_task(consume())

    result = await kernel.execute_command(
        EnterPosition(
            account=account_id,
            symbol=Symbol("MNQ"),
            side=Side.BUY,
            qty=1,
            entry_order=EntryOrderSpec(order_type=OrderType.MARKET, side=OrderSide.BUY),
            tags={"strategy": "debug_fill"},
        )
    )
    logger.info("ENTER result: %s", result[0])
    logger.info("WORKING orders after enter: %s", list(kernel.order_manager._working_orders.keys()))

    # Wait up to 15s for the slot to ack the fill.
    for i in range(30):
        slot = list(kernel._slots.values())[0] if kernel._slots else None
        if slot and slot.has_position:
            logger.info("Slot acked fill after %.1fs", i * 0.5)
            break
        await asyncio.sleep(0.5)
    else:
        logger.warning("Slot never acked fill")

    slot = list(kernel._slots.values())[0] if kernel._slots else None
    logger.info(
        "FINAL SLOT: state=%s qty=%s side=%s has_pos=%s pending=%s",
        slot.state if slot else None,
        slot.qty if slot else None,
        slot.side if slot else None,
        slot.has_position if slot else None,
        slot.is_busy if slot else None,
    )
    logger.info("EVENTS SEEN: %d", len(events_seen))
    for ev in events_seen:
        logger.info("  %s", ev)

    # Cleanup.
    if slot and slot.has_position:
        await kernel.execute_command(FlattenSlot(slot_id=slot.slot_id, reason="debug"))
        await asyncio.sleep(2.0)

    stop_event.set()
    consumer.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await consumer
    await suite.disconnect()


if __name__ == "__main__":
    asyncio.run(main())
