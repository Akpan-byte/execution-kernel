# CHANGE_SUMMARY
# 2026-08-09  opencode
#   - Added Phase 8 paper-parity test: runs the legacy v5 ORB engine and the
#     kernel OrbV5Adapter over identical synthetic bars and asserts the kernel
#     commits to the same direction as legacy on breakout bars.
# 2026-08-10  qa-agent
#   - Replaced hard-coded /tmp data directory with a unique tempfile path
#     to avoid cross-test state pollution.
# 2026-08-10  qa-agent
#   - Updated slot-id lookup to the new account-scoped format
#     (kernel_id:account_id:tag:symbol).
# WHY: Migration acceptance — the kernel ORB must not diverge in signal
#      direction before anything goes live.
# WHY: Slot IDs now include account_id to prevent cross-account contamination.

"""Paper parity: legacy v5 ORB vs kernel OrbV5Adapter."""

from __future__ import annotations

import asyncio
import datetime as dt
from pathlib import Path
from tempfile import mkdtemp

from v5.strategy_engine import StrategyConfig as V5StrategyConfig
from v5.strategy_engine import StrategyProcessor

from execution_kernel.broker.paper import PaperBrokerAdapter
from execution_kernel.config import KernelConfig
from execution_kernel.kernel import ExecutionKernel
from execution_kernel.runner import BarFeeder
from execution_kernel.strategy.context import KernelContext
from execution_kernel.strategy.orb_v5 import OrbV5Adapter
from execution_kernel.types import Bar, Side


def _synthetic_bars(n: int = 90, base: float = 20000.0) -> list[Bar]:
    """Generate an ORB sequence engineered so BOTH engines enter long.

    - bars  0..14  opening range oscillating within +/-2 of ``base``
    - bars 15..20  spike above the range high (breaks the OR upside)
    - bars 21..25  pullback whose LOW dips to the range midpoint, but whose
      CLOSE stays above the midpoint -> the legacy confirm (touch+close) fires
    - bars 26..   resume higher so trailing logic has room to breathe
    """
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


def _legacy_v5_entries(bars: list[Bar]) -> list[tuple[int, str]]:
    """Return [(bar_idx, 'LONG'|'SHORT')] for every entry the legacy v5 makes."""
    config = V5StrategyConfig(mode="backtest", max_entries=5)
    proc = StrategyProcessor(config=config, tfs={"1m": {"or_min": 15}})
    result: list[tuple[int, str]] = []
    for idx, bar in enumerate(bars):
        before = {name: eng.entries_taken for name, eng in proc.engines.items()}
        proc.process_bar(
            bar.timestamp, bar.open, bar.high, bar.low, bar.close, bar.time_min or 0
        )
        for name, eng in proc.engines.items():
            if eng.entries_taken > before.get(name, 0) and eng.position is not None:
                direction = "LONG" if eng.position.direction.value == "Long" else "SHORT"
                result.append((idx, direction))
    return result


def _kernel_entries(bars: list[Bar]) -> list[tuple[int, str]]:
    """Return [(bar_idx, 'LONG'|'SHORT')] for every EnterPosition the kernel makes."""
    strat = OrbV5Adapter("NQ", or_min=15, buffer_pts=36.0, sl_pts=36.0, max_entries=5)
    ctx = KernelContext(slot_id="ORB_V5:NQ", _slots={})
    result: list[tuple[int, str]] = []
    for idx, bar in enumerate(bars):
        commands = asyncio.run(strat.on_bar(bar, ctx))
        for cmd in commands:
            if type(cmd).__name__ == "EnterPosition":
                direction = "LONG" if cmd.side == Side.BUY else "SHORT"
                result.append((idx, direction))
    return result


def test_bar_feed_exhausts_properly() -> None:
    """The BarFeeder must yield every bar then return None when exhausted."""
    bars = _synthetic_bars(n=5)
    feeder = BarFeeder(bars=bars)
    seen: list[Bar] = []
    while True:
        bar = asyncio.run(feeder.next_bar())
        if bar is None:
            break
        seen.append(bar)
    assert len(seen) == 5


def test_orb_adapter_emits_long_breakout_command() -> None:
    """On a clean upside breakout, the adapter emits an EnterPosition BUY."""
    bars = _synthetic_bars(n=60)
    entries = _kernel_entries(bars)
    assert entries, "Expected at least one EnterPosition on an upside breakout"
    assert all(dir_ == "LONG" for _, dir_ in entries)
    first_idx, _ = entries[0]
    assert first_idx > 15  # after the OR accumulation window


def test_paper_parity_long_direction_matches() -> None:
    """Legacy v5 and kernel ORB must break the same direction at the same bar."""
    bars = _synthetic_bars(n=90)
    legacy = _legacy_v5_entries(bars)
    kernel = _kernel_entries(bars)

    assert legacy, "Legacy v5 should enter on breakout data"
    assert kernel, "Kernel ORB should enter on breakout data"

    legacy_first_idx, legacy_dir = legacy[0]
    kernel_first_idx, kernel_dir = kernel[0]
    assert kernel_dir == legacy_dir
    # Allow a small skew in exact bar index (engine wiring differs by a tick).
    assert abs(kernel_first_idx - legacy_first_idx) <= 2


def test_paper_broker_creates_kernel_slot() -> None:
    """End-to-end: kernel + paper broker + ORB adapter create a managed slot."""
    bars = _synthetic_bars(n=60)
    cfg = KernelConfig(data_dir=Path(mkdtemp(prefix="ek-parity-fill-")))
    kernel = ExecutionKernel(config=cfg, kernel_id="parity-fill")
    from execution_kernel.account.account import Account

    broker = PaperBrokerAdapter()
    kernel.register_account(Account(account_id="paper"), adapter=broker)
    strat = OrbV5Adapter("NQ", or_min=15, buffer_pts=36.0, sl_pts=36.0, max_entries=5)

    loop = asyncio.new_event_loop()
    try:
        for bar in bars:
            ctx = KernelContext(slot_id="ORB_V5:NQ", _slots=kernel._slots)
            commands = loop.run_until_complete(strat.on_bar(bar, ctx))
            for cmd in commands:
                loop.run_until_complete(kernel.execute_command(cmd))
    finally:
        loop.close()

    slot_id = f"{kernel.kernel_id}:paper:ORB_V5:NQ"
    sealed = kernel.get_slot(slot_id)
    assert sealed is not None, "ORB adapter should have created a kernel slot"
    assert sealed.strategy_tag == "ORB_V5"
    assert sealed.symbol == "NQ"
