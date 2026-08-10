#!/usr/bin/env python3
"""Flatten all open positions for the configured ProjectX account."""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import sys
from pathlib import Path

project_root = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(project_root / "src"))

from execution_kernel.account.account import Account  # noqa: E402
from execution_kernel.broker.projectx import ProjectXAdapter  # noqa: E402
from execution_kernel.config import KernelConfig  # noqa: E402
from execution_kernel.kernel import ExecutionKernel  # noqa: E402
from execution_kernel.strategy.commands import FlattenSlot  # noqa: E402
from execution_kernel.types import AccountId  # noqa: E402

logger = logging.getLogger("flatten_account")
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


async def flatten_symbol(symbol: str, account_id: str, account_name: str) -> bool:
    from project_x_py.trading_suite import TradingSuite

    suite = await TradingSuite.create(symbol)
    instrument_id = suite.instrument_id
    if instrument_id is None:
        raise RuntimeError(f"TradingSuite returned no instrument_id for {symbol}")
    broker = ProjectXAdapter(
        order_manager=suite.orders,
        position_manager=suite.positions,
        event_bus=suite.events,
        account_id=account_id,
        contract_map={symbol: instrument_id},
    )
    await broker.connect()

    cfg = KernelConfig(data_dir=Path(f"./.ek-flatten-{symbol.lower()}"))
    kernel = ExecutionKernel(config=cfg, kernel_id=f"flatten-{symbol.lower()}")
    kernel.register_account(
        Account(
            account_id=AccountId(account_id),
            name=account_name,
            broker="projectx",
        ),
        adapter=broker,
    )

    async def consume() -> None:
        async for event in broker.on_event():
            kernel.on_broker_event(event)

    task = asyncio.create_task(consume())
    try:
        # Find a kernel slot for this symbol/account.
        slot = None
        for s in kernel.slots:
            if (
                str(getattr(s, "account_id", "")) == account_id
                and str(getattr(s, "symbol", "")).upper() == symbol.upper()
                and getattr(s, "qty", 0) != 0
            ):
                slot = s
                break

        if slot is not None:
            logger.info("Flattening kernel slot %s", slot.slot_id)
            await kernel.execute_command(
                FlattenSlot(slot_id=slot.slot_id, reason="manual-flatten")
            )
        else:
            logger.info("No kernel slot; flattening via broker adapter for %s", symbol)
            result = await broker.close_position(account_id, symbol)
            logger.info("Direct flatten result: %s", result)

        # Wait briefly for position to close.
        for _ in range(40):
            pos = await broker.get_positions(account_id)
            if not any(
                (getattr(p, "symbol", "") or getattr(p, "contract_id", "")).upper()
                == symbol.upper()
                for p in pos
            ):
                logger.info("%s is flat", symbol)
                return True
            await asyncio.sleep(0.5)
        logger.warning("%s may still have a position", symbol)
        return False
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        await suite.disconnect()


async def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--symbol", default="NQ")
    args = parser.parse_args()

    env_path = Path("/config/projects/trading/live-bots/config/config.env")
    _load_env_file(env_path)
    _promote_env()

    from project_x_py import ProjectX

    account_name = os.environ.get("PROJECT_X_ACCOUNT_NAME", "")
    px_client = ProjectX(
        username=os.environ["PROJECT_X_USERNAME"],
        api_key=os.environ["PROJECT_X_API_KEY"],
        account_name=account_name or None,
    )
    await asyncio.wait_for(px_client.authenticate(), timeout=30.0)
    account_info = px_client.account_info
    if account_info is None:
        logger.error("No account selected")
        return 1
    account_id = str(account_info.id)

    ok = await flatten_symbol(args.symbol.upper(), account_id, account_name)
    return 0 if ok else 1


if __name__ == "__main__":
    import contextlib

    sys.exit(asyncio.run(main()))
