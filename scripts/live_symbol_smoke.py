#!/usr/bin/env python3
# CHANGE_SUMMARY
# 2026-08-10  kilo
#   - Added minimal live smoke test for any ProjectX/TopstepX symbol.
#   - Enters 1 contract with a market order, waits for the fill, then flattens.
#   - Used to prove the kernel works across MNQ, NQ, ES, etc. via contract_map.
# WHY: The burn-in only exercises MNQ; operators need a quick way to verify a
#      new symbol before wiring a strategy to it.

"""Minimal live smoke test for a single symbol."""

from __future__ import annotations

import argparse
import asyncio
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

logger = logging.getLogger("live_symbol_smoke")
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


async def smoke(symbol: str) -> dict[str, Any]:
    from project_x_py import ProjectX
    from project_x_py.trading_suite import TradingSuite

    account_name = os.environ.get("PROJECT_X_ACCOUNT_NAME", "")
    px_client = ProjectX(
        username=os.environ["PROJECT_X_USERNAME"],
        api_key=os.environ["PROJECT_X_API_KEY"],
        account_name=account_name or None,
    )
    await asyncio.wait_for(px_client.authenticate(), timeout=30.0)
    account_info = px_client.account_info
    if account_info is None:
        raise RuntimeError("No account selected")
    account_id = str(account_info.id)
    account_name_resolved = str(getattr(account_info, "name", ""))
    logger.info("Account %s (%s)", account_id, account_name_resolved)

    suite = await TradingSuite.create(symbol)
    instrument_id = suite.instrument_id
    if instrument_id is None:
        raise RuntimeError(f"TradingSuite returned no instrument_id for {symbol}")
    logger.info("Symbol %s -> instrument_id %s", symbol, instrument_id)

    broker = ProjectXAdapter(
        order_manager=suite.orders,
        position_manager=suite.positions,
        event_bus=suite.events,
        account_id=account_id,
        contract_map={symbol: instrument_id},
    )
    await broker.connect()

    cfg = KernelConfig(data_dir=Path(f"./.ek-smoke-{symbol.lower()}"))
    kernel = ExecutionKernel(config=cfg, kernel_id=f"smoke-{symbol.lower()}")
    kernel.register_account(
        Account(
            account_id=AccountId(account_id),
            name=account_name_resolved,
            broker="projectx",
            max_contracts=5,
            daily_loss_limit=1000.0,
        ),
        adapter=broker,
    )

    async def consume_events() -> None:
        async for event in broker.on_event():
            kernel.on_broker_event(event)

    event_task = asyncio.create_task(consume_events())

    result: dict[str, Any] = {"symbol": symbol, "instrument_id": instrument_id}
    try:
        # Pre-flight: must be flat.
        positions = await broker.get_positions(account_id)
        if positions:
            logger.error("Pre-flight failed: already has positions %s", positions)
            result["ok"] = False
            result["error"] = "account already has positions"
            return result

        # Market buy 1 contract.
        enter = await kernel.execute_command(
            EnterPosition(
                account=AccountId(account_id),
                symbol=Symbol(symbol),
                side=Side.BUY,
                qty=1,
                entry_order=EntryOrderSpec(
                    order_type=OrderType.MARKET,
                    side=OrderSide.BUY,
                ),
                tags={"smoke": "true"},
            )
        )
        result["enter"] = enter
        logger.info("Enter result: %s", enter)

        def _slots_for() -> list[Any]:
            return [
                s
                for s in kernel.slots
                if str(getattr(s, "account_id", "")) == account_id
                and str(getattr(s, "symbol", "")).upper() == symbol.upper()
            ]

        # Wait for position.
        for _ in range(50):
            if any(getattr(s, "qty", 0) > 0 for s in _slots_for()):
                break
            await asyncio.sleep(0.2)
        else:
            result["ok"] = False
            result["error"] = "entry did not fill"
            return result

        # Flatten.
        slot = [s for s in _slots_for() if getattr(s, "qty", 0) > 0][0]
        flat = await kernel.execute_command(
            FlattenSlot(slot_id=slot.slot_id, reason="smoke-test")
        )
        result["flatten"] = flat
        logger.info("Flatten result: %s", flat)

        # Wait for flat.
        for _ in range(50):
            if not any(getattr(s, "qty", 0) > 0 for s in _slots_for()):
                break
            await asyncio.sleep(0.2)
        else:
            result["ok"] = False
            result["error"] = "flatten did not complete"
            return result

        result["ok"] = True
    finally:
        event_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await event_task
        await suite.disconnect()

    return result


async def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--symbol", default="NQ")
    args = parser.parse_args()

    env_path = Path("/config/projects/trading/live-bots/config/config.env")
    _load_env_file(env_path)
    _promote_env()

    for name in ("PROJECT_X_API_KEY", "PROJECT_X_USERNAME"):
        if not os.getenv(name):
            logger.error("Missing %s", name)
            return 1

    result = await smoke(args.symbol.upper())
    print("\n=== Symbol Smoke Test ===")
    print(result)
    return 0 if result.get("ok") else 1


if __name__ == "__main__":
    import contextlib

    sys.exit(asyncio.run(main()))
