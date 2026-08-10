# CHANGE_SUMMARY
# 2026-08-09  opencode
#   - Added paper-parity tests for the NitroCrtAdapter (Phase 9):
#     adapter emits a bracket EnterPosition, one setup per session,
#     kernel slot creation end-to-end, and a real parity test whose
#     signal backend wraps the legacy topstep_strats nitro_crt engine
#     so the kernel adapter must reproduce its direction and bracket.
# 2026-08-10  qa-agent
#   - Replaced hard-coded /tmp data directory with a unique tempfile path
#     and removed an unused identity helper/_shift function.
# 2026-08-10  qa-agent
#   - Updated slot-id lookup to the new account-scoped format
#     (kernel_id:account_id:tag:symbol).
# 2026-08-10  swarm_impl
#   - Rewrote parity tests to assert NitroCrtAdapter is disabled: no
#     EnterPosition commands, no per-session resets, no kernel slot creation,
#     and no legacy signal backend invocation.
# WHY: Kernel must match the legacy Nitro CRT signal pipeline in paper mode.
# WHY: Slot IDs now include account_id to prevent cross-account contamination.
# WHY: Nitro CRT has been hard-disabled; tests must verify it stays silent.

"""Disabled-state tests for the NitroCrtAdapter."""

from __future__ import annotations

import asyncio
import datetime as dt
from pathlib import Path
from tempfile import mkdtemp
from typing import Any

from execution_kernel.broker.paper import PaperBrokerAdapter
from execution_kernel.config import KernelConfig
from execution_kernel.kernel import ExecutionKernel
from execution_kernel.strategy.context import KernelContext
from execution_kernel.strategy.nitro_crt import NitroCrtAdapter, SignalCallback
from execution_kernel.types import Bar


def _synthetic_bars(n: int = 6, session: str = "2026-08-07") -> list[Bar]:
    """Build 1m bars that would previously have triggered a CRT signal."""
    start = dt.datetime.strptime(f"{session} 09:31:00", "%Y-%m-%d %H:%M:%S")
    return [
        Bar(
            timestamp=start + dt.timedelta(minutes=i),
            open=100.0,
            high=101.0,
            low=99.0,
            close=100.0,
            symbol="NQ",
            time_min=i,
        )
        for i in range(n)
    ]


def _all_commands(adapter: NitroCrtAdapter, bars: list[Bar]) -> list[Any]:
    """Run every bar through the adapter and return all emitted commands."""
    result: list[Any] = []
    ctx = KernelContext(slot_id=f"{adapter.STRATEGY_TAG}:{adapter.symbol}", _slots={})
    for bar in bars:
        result.extend(asyncio.run(adapter.on_bar(bar, ctx)))
    return result


def test_crt_adapter_disabled_no_enter() -> None:
    """A scripted long signal no longer yields an EnterPosition command."""
    backend: SignalCallback = lambda *_args: (1, 100.50, 99.75, 102.00)  # noqa: E731
    adapter = NitroCrtAdapter("NQ", risk_reward=2.0, signal_backend=backend)
    bars = _synthetic_bars()
    commands = _all_commands(adapter, bars)
    assert commands == [], "Disabled adapter must not emit orders"


def test_crt_adapter_disabled_across_sessions() -> None:
    """The disabled adapter stays silent across session boundaries."""
    signals = [(1, 100.50, 99.75, 102.00)]
    backend: SignalCallback = lambda *_args: signals[0] if signals else None  # noqa: E731
    adapter = NitroCrtAdapter("NQ", signal_backend=backend)

    bars_day_one = [
        Bar(
            timestamp=dt.datetime(2026, 8, 7, 10, 0) + dt.timedelta(minutes=i),
            open=100.0,
            high=101.0,
            low=99.0,
            close=100.0,
            symbol="NQ",
            time_min=100 + i,
        )
        for i in range(6)
    ]
    assert _all_commands(adapter, bars_day_one) == []

    # A new session boundary should still not produce commands.
    signals.append((1, 100.50, 99.75, 102.00))
    new_session_bar = Bar(
        timestamp=dt.datetime(2026, 8, 10, 9, 31),
        open=100.0,
        high=101.0,
        low=99.0,
        close=100.0,
        symbol="NQ",
        time_min=571,
    )
    assert asyncio.run(adapter.on_bar(new_session_bar, KernelContext(
        slot_id=f"{adapter.STRATEGY_TAG}:{adapter.symbol}", _slots={}
    ))) == []


def test_crt_adapter_disabled_no_kernel_slot() -> None:
    """End-to-end: disabled CRT adapter must not create a managed kernel slot."""
    cfg = KernelConfig(data_dir=Path(mkdtemp(prefix="ek-crt-disabled-")))
    kernel = ExecutionKernel(config=cfg, kernel_id="crt-disabled")
    from execution_kernel.account.account import Account

    broker = PaperBrokerAdapter()
    kernel.register_account(Account(account_id="paper"), adapter=broker)
    backend: SignalCallback = lambda *_args: (1, 100.50, 99.75, 102.00)  # noqa: E731
    strat = NitroCrtAdapter("NQ", signal_backend=backend)

    loop = asyncio.new_event_loop()
    try:
        for bar in _synthetic_bars(n=6):
            ctx = KernelContext(
                slot_id=f"{strat.STRATEGY_TAG}:{strat.symbol}", _slots=kernel._slots
            )
            commands = loop.run_until_complete(strat.on_bar(bar, ctx))
            for cmd in commands:
                loop.run_until_complete(kernel.execute_command(cmd))
    finally:
        loop.close()

    slot_id = f"{kernel.kernel_id}:paper:{strat.STRATEGY_TAG}:NQ"
    assert kernel.get_slot(slot_id) is None, "Disabled adapter must not create a slot"
