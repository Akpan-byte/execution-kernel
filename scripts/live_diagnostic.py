#!/usr/bin/env python3
# CHANGE_SUMMARY
# 2026-08-10  kilo
#   - Added read-only live diagnostic for ProjectX/TopstepX.
#   - Authenticates, lists accounts, fetches positions/orders/account snapshot,
#     and verifies ExecutionKernel wiring without placing any orders.
# WHY: The user asked for a live QA run while the market is open; this script
#      proves connectivity and broker-truth alignment before any capital is risked.

"""Read-only live diagnostic for the execution kernel against ProjectX."""

from __future__ import annotations

import asyncio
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
from execution_kernel.types import AccountId  # noqa: E402

logger = logging.getLogger("live_diagnostic")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)


def _require_env(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise SystemExit(f"Missing environment variable: {name}")
    return value


async def _diagnostic() -> dict[str, Any]:
    results: dict[str, Any] = {"ok": False, "steps": []}
    account_name = os.getenv("PROJECT_X_ACCOUNT_NAME", "")
    symbol = os.getenv("EK_SYMBOL", "MNQ")

    # 1. Authenticate ProjectX client.
    try:
        from project_x_py import ProjectX

        client = ProjectX(
            username=os.environ["PROJECT_X_USERNAME"],
            api_key=os.environ["PROJECT_X_API_KEY"],
            account_name=account_name or None,
        )
        await asyncio.wait_for(client.authenticate(), timeout=30.0)
        account_info = client.account_info
        if account_info is None:
            raise RuntimeError("ProjectX authentication succeeded but no account selected")
        results["account"] = {
            "id": str(getattr(account_info, "id", "")),
            "name": str(getattr(account_info, "name", "")),
        }
        results["steps"].append({"step": "projectx_authenticate", "ok": True})
    except Exception as exc:  # noqa: BLE001
        results["steps"].append({"step": "projectx_authenticate", "ok": False, "error": str(exc)})
        return results

    account_id = str(results["account"]["id"])

    # 2. Build order/position managers and optional realtime client.
    try:
        from project_x_py import EventBus, OrderManager, PositionManager
        from project_x_py.realtime import ProjectXRealtimeClient

        event_bus = EventBus()
        order_manager = OrderManager(client, event_bus)
        realtime_client = None
        try:
            realtime_client = ProjectXRealtimeClient(
                jwt_token=client.get_session_token(),
                account_id=account_id,
                config=client.config,
            )
            await asyncio.wait_for(realtime_client.connect(), timeout=30.0)
            results["steps"].append({"step": "realtime_connect", "ok": True})
        except Exception as exc:  # noqa: BLE001
            results["steps"].append({"step": "realtime_connect", "ok": False, "error": str(exc)})

        await order_manager.initialize(realtime_client)
        position_manager = PositionManager(client, event_bus)
        await position_manager.initialize(
            realtime_client=realtime_client, order_manager=order_manager
        )
        results["steps"].append({"step": "managers_initialize", "ok": True})
    except Exception as exc:  # noqa: BLE001
        results["steps"].append({"step": "managers_initialize", "ok": False, "error": str(exc)})
        return results

    # 3. Build adapter and kernel.
    broker = ProjectXAdapter(
        order_manager=order_manager,
        position_manager=position_manager,
        event_bus=event_bus,
        account_id=account_id,
        contract_map={symbol: symbol},
    )
    kernel = ExecutionKernel(config=KernelConfig(data_dir=Path("./.ek-diagnostic")))
    kernel.register_account(
        Account(account_id=AccountId(account_id), name=account_name, broker="projectx"),
        adapter=broker,
    )
    results["steps"].append({"step": "kernel_wiring", "ok": True})

    # 4. Connect adapter.
    try:
        await broker.connect()
        results["steps"].append({"step": "adapter_connect", "ok": True})
    except Exception as exc:  # noqa: BLE001
        results["steps"].append({"step": "adapter_connect", "ok": False, "error": str(exc)})

    # 5. Fetch positions.
    try:
        positions = await broker.get_positions(account_id)
        results["positions"] = [
            {
                "symbol": str(getattr(p, "symbol", "") or getattr(p, "contract_id", "")),
                "direction": str(getattr(p, "direction", "")),
                "size": int(getattr(p, "size", 0)),
                "average_price": float(getattr(p, "average_price", 0.0)),
            }
            for p in positions
        ]
        results["steps"].append({"step": "get_positions", "ok": True, "count": len(positions)})
    except Exception as exc:  # noqa: BLE001
        results["steps"].append({"step": "get_positions", "ok": False, "error": str(exc)})

    # 6. Fetch orders.
    try:
        orders = await broker.get_orders(account_id)
        results["orders"] = [
            {
                "order_id": str(getattr(o, "order_id", "")),
                "symbol": str(getattr(o, "symbol", "") or getattr(o, "contract_id", "")),
                "side": str(getattr(o, "side", "")),
                "status": str(getattr(o, "status", "")),
                "qty": int(getattr(o, "qty", 0) or 0),
                "filled_qty": int(getattr(o, "filled_qty", 0) or 0),
            }
            for o in orders
        ]
        results["steps"].append({"step": "get_orders", "ok": True, "count": len(orders)})
    except Exception as exc:  # noqa: BLE001
        results["steps"].append({"step": "get_orders", "ok": False, "error": str(exc)})

    # 7. Account snapshot via SDK client.
    try:
        raw_account = client.account_info
        results["account_snapshot"] = {
            "balance": float(getattr(raw_account, "balance", 0.0)),
            "can_trade": bool(getattr(raw_account, "canTrade", True)),
        }
        results["steps"].append({"step": "account_snapshot", "ok": True})
    except Exception as exc:  # noqa: BLE001
        results["steps"].append({"step": "account_snapshot", "ok": False, "error": str(exc)})

    # 8. Kernel reconcile (read-only).
    try:
        discrepancies = await kernel.reconcile()
        results["reconcile"] = [
            {
                "type": str(getattr(d, "discrepancy_type", "")),
                "symbol": str(getattr(d, "symbol", "")),
                "internal": str(getattr(d, "internal_value", "")),
                "broker": str(getattr(d, "broker_value", "")),
            }
            for d in discrepancies
        ]
        results["steps"].append(
            {"step": "kernel_reconcile", "ok": True, "discrepancies": len(discrepancies)}
        )
    except Exception as exc:  # noqa: BLE001
        results["steps"].append({"step": "kernel_reconcile", "ok": False, "error": str(exc)})

    results["ok"] = all(s.get("ok", False) for s in results["steps"])
    return results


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


def main() -> None:
    # Load the same config.env the v5 bot uses.
    env_path = Path("/config/projects/trading/live-bots/config/config.env")
    _load_env_file(env_path)

    # Allow explicit env overrides.
    env_names = (
        "PROJECT_X_API_KEY",
        "PROJECTX_API_KEY",
        "PROJECT_X_USERNAME",
        "PROJECTX_USERNAME",
        "PROJECT_X_ACCOUNT_NAME",
        "PROJECTX_ACCOUNT_NAME",
    )
    for name in env_names:
        value = os.getenv(name)
        if value:
            os.environ[name] = value

    if not os.getenv("PROJECT_X_API_KEY") and os.getenv("PROJECTX_API_KEY"):
        os.environ["PROJECT_X_API_KEY"] = os.environ["PROJECTX_API_KEY"]
    if not os.getenv("PROJECT_X_USERNAME") and os.getenv("PROJECTX_USERNAME"):
        os.environ["PROJECT_X_USERNAME"] = os.environ["PROJECTX_USERNAME"]
    if not os.getenv("PROJECT_X_ACCOUNT_NAME") and os.getenv("PROJECTX_ACCOUNT_NAME"):
        os.environ["PROJECT_X_ACCOUNT_NAME"] = os.environ["PROJECTX_ACCOUNT_NAME"]

    _require_env("PROJECT_X_API_KEY")
    _require_env("PROJECT_X_USERNAME")

    results = asyncio.run(_diagnostic())

    # Print a compact, non-secret report.
    print("\n=== Live Diagnostic Results ===")
    print(f"Overall OK: {results['ok']}")
    for step in results["steps"]:
        status = "PASS" if step.get("ok") else "FAIL"
        print(f"  [{status}] {step['step']}")
        if "count" in step:
            print(f"         count={step['count']}")
        if "discrepancies" in step:
            print(f"         discrepancies={step['discrepancies']}")
        if not step.get("ok") and "error" in step:
            print(f"         error={step['error']}")

    if "account" in results:
        print(f"\nAccount: {results['account']['name']} ({results['account']['id']})")
    if "account_snapshot" in results:
        snap = results["account_snapshot"]
        print(f"Balance: {snap['balance']:.2f}  CanTrade: {snap['can_trade']}")
    if results.get("positions"):
        print("\nPositions:")
        for p in results["positions"]:
            print(f"  {p['symbol']} {p['direction']} {p['size']} @ {p['average_price']}")
    else:
        print("\nPositions: none")
    if results.get("orders"):
        print("\nWorking orders:")
        for o in results["orders"]:
            print(f"  {o['order_id']} {o['symbol']} {o['side']} {o['status']} "
                  f"{o['filled_qty']}/{o['qty']}")
    else:
        print("\nWorking orders: none")
    if results.get("reconcile"):
        print("\nReconcile discrepancies:")
        for d in results["reconcile"]:
            print(f"  {d['type']} {d['symbol']} internal={d['internal']} broker={d['broker']}")
    else:
        print("\nReconcile discrepancies: none")

    sys.exit(0 if results["ok"] else 1)


if __name__ == "__main__":
    main()
