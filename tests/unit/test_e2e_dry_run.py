# CHANGE_SUMMARY
# 2026-08-09  opencode
#   - Added Phase 12 E2E dry-run tests: wire BarFeeder -> KernelRunner ->
#     PaperBrokerAdapter -> ExecutionKernel -> ControlPlane and assert fills
#     reach the slot, the broker confirms a position, a monitor snapshot is
#     produced, and the run is repeatable across restarts of the same bars.
#   - These tests regress the two Phase 12 wiring bugs: PaperBroker dropping
#     the slot tag on fills and the kernel not routing BrokerFillEvent fills.
# 2026-08-10  qa-agent
#   - Switched _build() from a hard-coded /tmp path to a unique tempfile
#     directory so parallel test runs cannot cross-contaminate state.
# 2026-08-10  qa-agent
#   - Updated hard-coded slot-id lookups to the new account-scoped format
#     (kernel_id:account_id:tag:symbol).
# WHY: A migration is only real when the full loop (feed -> strategy -> kernel
#      -> broker -> dashboard) executes end-to-end in paper mode.
#      The discovery of both bugs was reported to the mesh via 'brain log'.
# WHY: Slot IDs now include account_id to prevent cross-account contamination.

"""E2E dry-run: feed -> strategy -> kernel -> broker -> control plane."""

from __future__ import annotations

import asyncio
import datetime as dt
from contextlib import suppress
from pathlib import Path
from tempfile import mkdtemp

import pytest

from execution_kernel.account.account import Account
from execution_kernel.broker.paper import PaperBrokerAdapter
from execution_kernel.config import KernelConfig
from execution_kernel.control_plane import build_control_plane
from execution_kernel.kernel import ExecutionKernel
from execution_kernel.runner import BarFeeder, KernelRunner
from execution_kernel.strategy.orb_v5 import OrbV5Adapter
from execution_kernel.strategy.slot import SlotState
from execution_kernel.types import Bar


def _synthetic_bars(n: int = 60, base: float = 20000.0) -> list[Bar]:
    """Reuse the parity-sequence so the ORB enters long mid-run."""
    now = dt.datetime(2026, 1, 5, 9, 30)
    bars: list[Bar] = []
    price = base
    for i in range(n):
        if i < 15:
            o = price
            c = o + (1 if i % 2 else -1)
            h = max(o, c) + 2
            low_ = min(o, c) - 2
        elif i < 21:
            o = price
            c = o + 4
            h = c + 2
            low_ = o - 2
        elif i < 26:
            o = price
            c = base + 0.5
            h = o + 1
            low_ = base
        else:
            o = price
            c = o + 3
            h = c + 2
            low_ = o - 2
        bars.append(
            Bar(
                timestamp=now + dt.timedelta(minutes=i),
                open=o,
                high=h,
                low=low_,
                close=c,
                symbol="NQ",
                time_min=571 + i,
            )
        )
        price = c
    return bars


def _build() -> tuple[ExecutionKernel, PaperBrokerAdapter, KernelRunner, object, Path]:
    """Construct kernel + paper broker + runner + control plane for the dry run."""
    data_dir = Path(mkdtemp(prefix="ek-e2e-"))
    kernel = ExecutionKernel(
        config=KernelConfig(data_dir=data_dir),
        kernel_id="e2e",
    )
    broker = PaperBrokerAdapter()
    kernel.register_account(Account(account_id="paper"), adapter=broker)
    strat = OrbV5Adapter("NQ", or_min=15, buffer_pts=36.0, sl_pts=36.0, max_entries=5)
    runner = KernelRunner.from_components(
        kernel=kernel, broker=broker, strategies=[strat], account_id="paper"
    )
    plane = build_control_plane(kernel, data_dir)
    plane.create_account("paper", name="Paper SIM", broker="paper")
    plane.bind_broker("paper", broker)
    return kernel, broker, runner, plane, data_dir


def test_e2e_fill_reaches_slot_and_monitor_snapshot() -> None:
    """Full loop: bars -> ORB entry -> paper fill -> WORKING slot + monitor."""
    kernel, broker, runner, plane, _ = _build()
    loop = asyncio.new_event_loop()

    async def _run() -> None:
        consumed: list[object] = []

        async def _consume() -> None:
            async for event in broker.on_event():
                consumed.append(event)
                kernel.on_broker_event(event)

        consumer = asyncio.create_task(_consume())
        await broker.connect()
        runner.feed = BarFeeder(bars=_synthetic_bars())

        while True:
            bar = await runner.feed.next_bar()
            if bar is None:
                break
            await runner._on_bar(bar)
            broker.set_price(bar.close - 1, bar.close + 1)
            await asyncio.sleep(0.01)
        await asyncio.sleep(0.2)
        consumer.cancel()
        with suppress(asyncio.CancelledError):
            await consumer

    try:
        loop.run_until_complete(_run())
    finally:
        loop.close()

    slot = kernel.get_slot("e2e:paper:ORB_V5:NQ")
    assert slot is not None
    assert slot.state == SlotState.WORKING
    assert slot.qty == 1
    assert slot.avg_entry == pytest.approx(20004.0, rel=1e-3)

    snap = plane.monitor()
    assert snap["health"] == "ok"
    assert snap["kernel_id"] == "e2e"
    assert any(s["strategy_tag"] == "ORB_V5" for s in snap["slots"])

    positions = asyncio.run(broker.get_positions("paper"))
    assert positions, "broker should hold a paper position after the fill"
    assert positions[0].size == 1


def test_e2e_rerun_after_restart_same_bars_consistent() -> None:
    """Replaying the same bars into a fresh kernel yields the same slot state."""
    first = _build()
    kernel, broker, runner, plane, _ = first
    loop = asyncio.new_event_loop()

    async def _drive_all(r: KernelRunner, b: PaperBrokerAdapter, k: ExecutionKernel) -> None:
        async def _consume() -> None:
            async for event in b.on_event():
                k.on_broker_event(event)

        consumer = asyncio.create_task(_consume())
        await b.connect()
        r.feed = BarFeeder(bars=_synthetic_bars())
        while True:
            bar = await r.feed.next_bar()
            if bar is None:
                break
            await r._on_bar(bar)
            b.set_price(bar.close - 1, bar.close + 1)
            await asyncio.sleep(0.01)
        await asyncio.sleep(0.2)
        consumer.cancel()
        with suppress(asyncio.CancelledError):
            await consumer

    try:
        loop.run_until_complete(_drive_all(runner, broker, kernel))
    finally:
        loop.close()

    first_state = kernel.get_slot("e2e:paper:ORB_V5:NQ")
    assert first_state is not None
    first_repr = (first_state.state, first_state.qty, round(first_state.avg_entry, 2))

    # Fresh kernel + broker (simulated restart) fed the same bars.
    second = _build()
    kernel2, broker2, runner2, plane2, _ = second
    loop2 = asyncio.new_event_loop()
    try:
        loop2.run_until_complete(_drive_all(runner2, broker2, kernel2))
    finally:
        loop2.close()

    second_state = kernel2.get_slot("e2e:paper:ORB_V5:NQ")
    assert second_state is not None
    second_repr = (second_state.state, second_state.qty, round(second_state.avg_entry, 2))
    assert first_repr == second_repr


def test_control_plane_account_lifecycle_over_e2e_kernel() -> None:
    """Control plane CRUD stays consistent with the kernel used in the dry run."""
    kernel, broker, runner, plane, _ = _build()

    created = plane.create_account("extra", name="Extra SIM")
    assert created["ok"]

    listed = plane.list_accounts()
    ids = {a["account_id"] for a in listed}
    assert "extra" in ids
    assert "paper" in ids

    deleted = plane.delete_account("extra")
    assert deleted["ok"]
    ids = {a["account_id"] for a in plane.list_accounts()}
    assert "extra" not in ids

    ks = asyncio.run(plane.activate_kill_switch())
    assert ks["kill_switch"] is True
    plane.reset_kill_switch()
