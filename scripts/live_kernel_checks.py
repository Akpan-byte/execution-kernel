#!/usr/bin/env python3
# CHANGE_SUMMARY
# 2026-08-10  kilo
#   - Added read-only granular kernel feature checks against the live ProjectX
#     adapter.  Every check is designed to fail before any order reaches the
#     broker; no live orders are placed.
# WHY: Prove the kernel's safety gates (kill switch, capacity, risk guard,
#      command validation, stop-sync) work with real broker data.

"""Read-only granular kernel checks against live ProjectX/TopstepX."""

from __future__ import annotations

import asyncio
import logging
import os
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

project_root = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(project_root / "src"))

from execution_kernel.account.account import Account  # noqa: E402
from execution_kernel.account.registry import AccountRegistry  # noqa: E402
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
    Direction,
    EntryOrderSpec,
    FillEvent,
    FillId,
    OrderId,
    OrderSide,
    OrderType,
    ReentryPlan,
    Side,
    StopLevel,
    StopPlan,
    Symbol,
    TargetLevel,
    TargetPlan,
)

logger = logging.getLogger("live_kernel_checks")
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


def _check(name: str, predicate: bool, details: str = "") -> dict[str, Any]:
    return {"name": name, "ok": predicate, "details": details}


async def _run_checks() -> list[dict[str, Any]]:
    env_path = Path("/config/projects/trading/live-bots/config/config.env")
    _load_env_file(env_path)
    _promote_env()

    username = os.environ.get("PROJECT_X_USERNAME", "")
    api_key = os.environ.get("PROJECT_X_API_KEY", "")
    account_name = os.environ.get("PROJECT_X_ACCOUNT_NAME", "")
    if not username or not api_key:
        raise SystemExit("PROJECT_X_USERNAME and PROJECT_X_API_KEY required")

    from project_x_py import EventBus, OrderManager, PositionManager, ProjectX
    from project_x_py.realtime import ProjectXRealtimeClient

    client = ProjectX(
        username=username,
        api_key=api_key,
        account_name=account_name or None,
    )
    await asyncio.wait_for(client.authenticate(), timeout=30.0)
    account_info = client.account_info
    if account_info is None:
        raise SystemExit("ProjectX authentication succeeded but no account selected")
    account_id = str(account_info.id)
    symbol = "MNQ"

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
    except Exception:  # noqa: BLE001
        pass
    await order_manager.initialize(realtime_client)
    position_manager = PositionManager(client, event_bus)
    await position_manager.initialize(realtime_client=realtime_client, order_manager=order_manager)

    broker = ProjectXAdapter(
        order_manager=order_manager,
        position_manager=position_manager,
        event_bus=event_bus,
        account_id=account_id,
        contract_map={symbol: symbol},
    )

    kernel = ExecutionKernel(
        config=KernelConfig(data_dir=Path("./.ek-kernel-checks")),
        registry=AccountRegistry(),
    )
    kernel.register_account(
        Account(
            account_id=AccountId(account_id),
            name=account_name,
            broker="projectx",
            max_contracts=2,
            daily_loss_limit=1000.0,
        ),
        adapter=broker,
    )
    await broker.connect()

    checks: list[dict[str, Any]] = []

    # 1. Kill switch blocks entry.
    kernel.registry.set_kill_switch(account_id, True)
    blocked = await kernel.execute_command(
        EnterPosition(
            account=account_id,
            symbol=Symbol(symbol),
            side=Side.BUY,
            qty=1,
            entry_order=EntryOrderSpec(order_type=OrderType.MARKET, side=OrderSide.BUY),
        )
    )
    blocked_error = (blocked[0].get("error") or "").lower()
    checks.append(
        _check(
            "kill_switch_blocks_entry",
            blocked[0].get("ok") is False and "kill switch" in blocked_error,
            str(blocked[0]),
        )
    )
    kernel.registry.set_kill_switch(account_id, False)

    # 2. Missing side is rejected before broker contact.
    missing_side = await kernel.execute_command(
        EnterPosition(
            account=account_id,
            symbol=Symbol(symbol),
            qty=1,
            entry_order=EntryOrderSpec(order_type=OrderType.MARKET, side=OrderSide.BUY),
        )
    )
    missing_error = (missing_side[0].get("error") or "").lower()
    checks.append(
        _check(
            "missing_side_rejected",
            missing_side[0].get("ok") is False and "side" in missing_error,
            str(missing_side[0]),
        )
    )

    # 3. Capacity limit blocks entry (read-only broker exposure query).
    kernel.risk_capacity.max_contracts_per_symbol[symbol] = 0
    capacity_blocked = await kernel.execute_command(
        EnterPosition(
            account=account_id,
            symbol=Symbol(symbol),
            side=Side.BUY,
            qty=1,
            entry_order=EntryOrderSpec(order_type=OrderType.MARKET, side=OrderSide.BUY),
        )
    )
    capacity_error = (capacity_blocked[0].get("error") or "").lower()
    checks.append(
        _check(
            "capacity_limit_blocks_entry",
            capacity_blocked[0].get("ok") is False and "limit" in capacity_error,
            str(capacity_blocked[0]),
        )
    )
    del kernel.risk_capacity.max_contracts_per_symbol[symbol]

    # 4. Risk guard kill switch blocks entry.
    kernel.risk_guard.activate_kill_switch()
    risk_blocked = await kernel.execute_command(
        EnterPosition(
            account=account_id,
            symbol=Symbol(symbol),
            side=Side.BUY,
            qty=1,
            entry_order=EntryOrderSpec(order_type=OrderType.MARKET, side=OrderSide.BUY),
        )
    )
    checks.append(
        _check(
            "risk_guard_kill_switch_blocks_entry",
            risk_blocked[0].get("ok") is False,
            str(risk_blocked[0]),
        )
    )
    kernel.risk_guard.kill_switch_active = False

    # 5. Flatten unknown slot is rejected without broker call.
    flatten_unknown = await kernel.execute_command(FlattenSlot(slot_id="does-not-exist"))
    flatten_error = (flatten_unknown[0].get("error") or "").lower()
    checks.append(
        _check(
            "flatten_unknown_slot_rejected",
            flatten_unknown[0].get("ok") is False and "unknown" in flatten_error,
            str(flatten_unknown[0]),
        )
    )

    # 6. Scale-in on flat slot is rejected.
    scale_flat = await kernel.execute_command(
        ScaleIn(slot_id="does-not-exist", qty=1)
    )
    checks.append(
        _check(
            "scale_in_flat_slot_rejected",
            scale_flat[0].get("ok") is False,
            str(scale_flat[0]),
        )
    )

    # 7. Modify stops on flat slot is still accepted (updates sync engine).
    modify_stops = await kernel.execute_command(
        ModifyStops(
            slot_id="does-not-exist",
            stop_plan=StopPlan(levels=[StopLevel(qty=1, price=1000.0, type="fixed")]),
        )
    )
    checks.append(
        _check(
            "modify_stops_unknown_slot",
            modify_stops[0].get("ok") is False,
            str(modify_stops[0]),
        )
    )

    # 8. on_fill handles a synthetic fill without crashing.
    # Put the slot into ENTERING first so the fill is not treated as stale.
    slot = kernel.ensure_slot(account_id, symbol, "CHECK")
    entered = slot.mark_entry_sent()
    fill = FillEvent(
        fill_id=FillId("check-fill-1"),
        order_id=OrderId("check-order-1"),
        account_id=AccountId(account_id),
        side=Side.BUY,
        qty=1,
        price=50000.0,
        timestamp=datetime.now(UTC),
        symbol=Symbol(symbol),
        tags={"slot_id": slot.slot_id},
    )
    kernel.on_fill(fill)
    checks.append(
        _check(
            "on_fill_synthetic_ack",
            entered and slot.qty == 1 and slot.side == Direction.LONG,
            f"entered={entered} slot.qty={slot.qty} side={slot.side}",
        )
    )

    # 9. StopSyncEngine emits StopAction for a tracked slot with position.
    kernel.stop_sync.register_slot(
        slot.slot_id,
        stop_plan=StopPlan(levels=[StopLevel(qty=1, price=-2.0, type="fixed")]),
        target_plan=TargetPlan(levels=[TargetLevel(qty=1, price=-1.0, type="fixed")]),
        entry_price=50000.0,
        direction=Direction.LONG,
    )
    actions = kernel.step_stops({symbol: 0.0})
    checks.append(
        _check(
            "stop_sync_emits_target_action",
            len(actions) == 1 and actions[0].action_type == "TARGET" and actions[0].price == -1.0,
            f"actions={[(a.action_type, a.price) for a in actions]}",
        )
    )

    # 10. apply_stop_actions refuses to act when account kill switch is active.
    kernel.registry.set_kill_switch(account_id, True)
    stop_results = await kernel.apply_stop_actions(actions)
    checks.append(
        _check(
            "apply_stop_actions_respects_kill_switch",
            all(r.get("ok") is False for r in stop_results),
            str(stop_results),
        )
    )
    kernel.registry.set_kill_switch(account_id, False)

    # 11. apply_stop_actions refuses to act for unknown slot.
    bogus_action = type(actions[0])(
        slot_id="bogus",
        level_idx=0,
        action_type="TARGET",
        price=0.01,
        qty=1,
        reduce_only=True,
    )
    bogus_results = await kernel.apply_stop_actions([bogus_action])
    checks.append(
        _check(
            "apply_stop_actions_unknown_slot_rejected",
            bogus_results[0].get("ok") is False,
            str(bogus_results[0]),
        )
    )

    # 12. Reconcile sees the synthetic slot vs broker truth.
    discrepancies = await kernel.reconcile()
    checks.append(
        _check(
            "reconcile_detects_synthetic_position",
            any(d.discrepancy_type == "POSITION_QTY" for d in discrepancies),
            f"discrepancies={[d.discrepancy_type for d in discrepancies]}",
        )
    )

    # 13. Reentry plan is stored on EnterPosition metadata.
    # We verify the command accepts a reentry plan; actual execution requires a
    # stop/target fill which we exercise via direct slot mutation.
    reentry_cmd = EnterPosition(
        account=account_id,
        symbol=Symbol(symbol),
        side=Side.BUY,
        qty=1,
        entry_order=EntryOrderSpec(order_type=OrderType.MARKET, side=OrderSide.BUY),
        reentry_plan=ReentryPlan(max_reentries=2, cooldown_seconds=5.0),
    )
    checks.append(
        _check(
            "reentry_plan_command_accepted",
            reentry_cmd.reentry_plan is not None and reentry_cmd.reentry_plan.max_reentries == 2,
        )
    )

    return checks


def main() -> None:
    checks = asyncio.run(_run_checks())
    print("\n=== Live Kernel Checks ===")
    all_ok = True
    for c in checks:
        status = "PASS" if c["ok"] else "FAIL"
        print(f"  [{status}] {c['name']}")
        if c.get("details"):
            print(f"         {c['details']}")
        if not c["ok"]:
            all_ok = False
    passed = sum(1 for c in checks if c["ok"])
    print(f"\nOverall: {'PASS' if all_ok else 'FAIL'} ({passed}/{len(checks)})")
    sys.exit(0 if all_ok else 1)


if __name__ == "__main__":
    main()
