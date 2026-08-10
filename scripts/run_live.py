# CHANGE_SUMMARY
# 2026-08-09  opencode
#   - Added live burn-in entrypoint: wires the real ProjectX SDK (TradingSuite)
#     into the ExecutionKernel via ProjectXAdapter + ProjectXFeedAdapter, hooks a
#     strategy on a small eval account, enables reconcile on startup + periodic,
#     serves the FastAPI dashboard, and arms the kill switch with risk caps.
#   - Supports --dry-run (PaperBrokerAdapter + BarFeeder) so the full wiring can
#     be exercised before any real credentials are used.
#   - Burn-in parameters come from env vars (EK_*); secrets stay in env
#     (PROJECT_X_API_KEY / PROJECT_X_USERNAME / PROJECT_X_ACCOUNT_NAME).
# 2026-08-10  swarm_impl
#   - Rejected EK_STRATEGY=nitro_crt in burn-in validation so the live harness
#     cannot accidentally arm a disabled strategy.
# WHY: The kernel has never touched a live broker; this is the harness that
#      proves "structurally better" means "runs at least as well as the best
#      legacy single engine" on a small Topstep eval account.

"""Live burn-in entrypoint for the execution kernel.

Run with real ProjectX credentials and the live SDK:

    export PROJECT_X_API_KEY=... PROJECT_X_USERNAME=...
    export PROJECT_X_ACCOUNT_NAME=...
    export EK_STRATEGY=orb_v5 EK_SYMBOL=MNQ EK_MAX_SIZE=1
    python scripts/run_live.py

Or without any credentials (paper dry-run, exercises the same wiring):

    python scripts/run_live.py --dry-run

The runner wires: ProjectX SDK ─► ProjectXAdapter/ProjectXFeedAdapter ─►
ExecutionKernel ─► strategy adapter; serves the dashboard; reconciles on
startup and every EK_RECONCILE_INTERVAL_S; arms kill switch on risk caps.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import logging
import os
import signal
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from execution_kernel.broker.paper import PaperBrokerAdapter
from execution_kernel.broker.projectx import ProjectXAdapter
from execution_kernel.config import KernelConfig
from execution_kernel.control_plane.api import build_control_plane_app
from execution_kernel.control_plane.credentials import CredentialStore
from execution_kernel.control_plane.plane import ControlPlane
from execution_kernel.kernel import ExecutionKernel
from execution_kernel.risk.guard import RiskGuard
from execution_kernel.runner import BarFeeder, KernelRunner
from execution_kernel.strategy.orb_v5 import OrbV5Adapter
from execution_kernel.types import Bar

logger = logging.getLogger("run_live")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)


def _env(name: str, default: Any = None) -> Any:
    value = os.getenv(name)
    return default if value is None or value == "" else value


def _env_int(name: str, default: int) -> int:
    value = _env(name)
    try:
        return int(value) if value is not None else default
    except (TypeError, ValueError):
        return default


def _env_float(name: str, default: float) -> float:
    value = _env(name)
    try:
        return float(value) if value is not None else default
    except (TypeError, ValueError):
        return default


class _BurnInConfig:
    """Burn-in parameters from the environment."""

    def __init__(self) -> None:
        self.symbol: str = str(_env("EK_SYMBOL", "MNQ")).upper()
        self.strategy: str = str(_env("EK_STRATEGY", "orb_v5"))
        self.account_id: str = str(_env("EK_ACCOUNT_ID", "burnin"))
        self.max_size: int = _env_int("EK_MAX_SIZE", 1)
        self.max_entries: int = _env_int("EK_MAX_ENTRIES", 3)
        self.max_daily_loss: float = _env_float("EK_MAX_DAILY_LOSS", 250.0)
        self.max_drawdown_pct: float = _env_float("EK_MAX_DRAWDOWN_PCT", 0.15)
        self.reconcile_interval: float = _env_float("EK_RECONCILE_INTERVAL_S", 60.0)
        self.api_host: str = str(_env("EK_API_HOST", "0.0.0.0"))
        self.api_port: int = _env_int("EK_API_PORT", 8000)
        self.data_dir: Path = Path(str(_env("EK_DATA_DIR", "./.ek-data"))).resolve()

    def validate(self) -> list[str]:
        errors: list[str] = []
        if self.strategy == "nitro_crt":
            errors.append("EK_STRATEGY=nitro_crt is disabled; use orb_v5")
        if self.max_size < 1:
            errors.append("EK_MAX_SIZE must be >= 1")
        if self.max_entries < 1:
            errors.append("EK_MAX_ENTRIES must be >= 1")
        if self.max_daily_loss <= 0:
            errors.append("EK_MAX_DAILY_LOSS must be > 0")
        if not (0 < self.max_drawdown_pct < 1):
            errors.append("EK_MAX_DRAWDOWN_PCT must be in (0, 1)")
        return errors


async def _build_live_broker_and_feed(
    config: _BurnInConfig,
) -> tuple[Any, Any, Any]:
    """Build the real ProjectX adapter + feed from the installed SDK.

    Uses ``TradingSuite.create`` so auth, WebSocket, order/position managers,
    and market data all come from ``project_x_py``. Returns
    (broker_adapter, feed_adapter, suite) so the suite can be kept alive.
    """
    from project_x_py.trading_suite import TradingSuite  # SDK import deferred

    suite = await TradingSuite.create(config.symbol)

    broker = ProjectXAdapter(
        order_manager=suite.orders,
        position_manager=suite.positions,
        event_bus=suite.events,
        account_id=config.account_id,
        contract_map={config.symbol: config.symbol},
    )

    feed = suite_events_to_feed(suite, config.symbol)
    return broker, feed, suite


def suite_events_to_feed(suite: Any, symbol: str) -> Any:
    """Adapt the TradingSuite's realtime client to the kernel feed contract.

    The kernel's ProjectXFeedAdapter subscribes a ProjectXRealtimeClient.
    ``TradingSuite`` keeps that client at ``suite.realtime``; we expose it via
    the kernel feed adapter which expects ``realtime_client``.
    """
    from execution_kernel.feed.projectx_feed import ProjectXFeedAdapter

    return ProjectXFeedAdapter(
        realtime_client=getattr(suite, "realtime", None),
        name="projectx-live",
        contract_map={symbol: symbol},
    )


def _build_dry_run_broker_and_feed(config: _BurnInConfig) -> tuple[Any, Any, BarFeeder]:
    broker = PaperBrokerAdapter()
    bars = _synthetic_or_bars(symbol=config.symbol)
    return broker, _PricedBarFeeder(broker=broker, bars=bars), None


def _synthetic_or_bars(symbol: str, n: int = 60, base: float = 20000.0) -> list[Bar]:
    """Replicate the parity-sequence bar recipe so the ORB enters long mid-run.

    Mirrors tests/unit/test_e2e_dry_run.py::_synthetic_bars (a proven trigger):
    a tight range, an upside burst that punches past the OR high, then a
    pullback to the midpoint and a confirmed resumption — so the ORB adapter
    emits a long entry that the paper broker fills.
    """
    from datetime import timedelta as _td

    start = _datetime_now_minute()
    price = base
    bars: list[Bar] = []
    for i in range(n):
        if i < 15:
            o = price
            c = o + (1 if i % 2 else -1)
            h = max(o, c) + 2
            lo = min(o, c) - 2
        elif i < 21:
            o = price
            c = o + 4
            h = c + 2
            lo = o - 2
        elif i < 26:
            o = price
            c = base + 0.5
            h = o + 1
            lo = base
        else:
            o = price
            c = o + 3
            h = c + 2
            lo = o - 2
        bars.append(
            Bar(
                timestamp=start + _td(minutes=i),
                open=o,
                high=h,
                low=lo,
                close=c,
                symbol=symbol,
                time_min=571 + i,
            )
        )
        price = c
    return bars


def _datetime_now_minute() -> datetime:
    now = datetime.now(UTC)
    return now.replace(second=0, microsecond=0)


class _PricedBarFeeder(BarFeeder):
    """Feed bars and drive the paper broker's price so stops actually cross."""

    def __init__(self, broker: PaperBrokerAdapter, bars: list[Any]) -> None:
        super().__init__(bars=bars)
        self._broker = broker

    async def next_bar(self) -> Any | None:
        bar = await super().next_bar()
        if bar is not None:
            self._broker.set_price(bar.close - 0.5, bar.close + 0.5)
        return bar


def _build_strategy(config: _BurnInConfig) -> Any:
    # Nitro CRT is hard-disabled; validation above should reject it, but guard
    # here as well in case this helper is called directly.
    if config.strategy == "nitro_crt":
        raise ValueError("EK_STRATEGY=nitro_crt is disabled; use orb_v5")
    return OrbV5Adapter(
        symbol=config.symbol,
        max_entries=config.max_entries,
        max_size=config.max_size,
        account=config.account_id,
    )


async def _reconcile_loop(kernel: ExecutionKernel, interval: float) -> None:
    """Periodically compare kernel state against broker truth."""
    while True:
        try:
            discrepancies = await kernel.reconcile()
            if discrepancies:
                logger.warning("RECONCILE DISCREPANCIES: %s", discrepancies)
            else:
                logger.info("reconcile ok (%d slots)", len(kernel.slots))
        except Exception:  # noqa: BLE001
            logger.exception("reconcile failed")
        await asyncio.sleep(interval)


async def _run(
    config: _BurnInConfig, dry_run: bool, serve_dashboard: bool, stop_event: asyncio.Event
) -> None:
    data_dir = config.data_dir
    data_dir.mkdir(parents=True, exist_ok=True)

    kernel_config = KernelConfig(
        data_dir=data_dir,
        reconciler_interval_seconds=min(config.reconcile_interval, 300.0),
    )

    # Risk caps for a small eval account.
    risk_guard = RiskGuard(
        kernel_id="burnin",
        max_daily_loss=config.max_daily_loss,
        max_drawdown_pct=config.max_drawdown_pct,
    )

    kernel = ExecutionKernel(
        config=kernel_config,
        kernel_id="burnin",
        risk_guard=risk_guard,
    )
    kernel.risk_capacity.max_contracts_per_symbol = {config.symbol: config.max_size}
    kernel.risk_capacity.max_contracts_global = config.max_size

    exchange = (
        await _build_live_broker_and_feed(config)
        if not dry_run
        else _build_dry_run_broker_and_feed(config)
    )
    broker, feed, third = exchange

    strategy = _build_strategy(config)
    runner = KernelRunner(
        kernel=kernel,
        broker=broker,
        strategies=[strategy],
        feed=feed,
        poll_interval=0.5,
    )

    plane = ControlPlane(
        kernel=kernel,
        credentials=CredentialStore(
            key_path=data_dir / "credentials" / "control.key",
            store_path=data_dir / "credentials" / "store.json",
        ),
    )
    plane.create_account(config.account_id, name="Burn-in eval", broker="projectx")
    plane.bind_broker(config.account_id, broker)
    plane.hook_strategy(strategy.tag, config.account_id, config.symbol, adapter=strategy)

    # Startup reconcile before any order is placed.
    logger.info("startup reconcile...")
    discrepancies = await kernel.reconcile()
    if discrepancies:
        logger.warning("startup discrepancies: %s", discrepancies)

    # Settings printed for the audit trail.
    logger.info("burn-in config: %s", config.__dict__)
    logger.info("strategy=%s symbol=%s max_size=%d", strategy.tag, config.symbol, config.max_size)

    # Periodic reconcile.
    reconcile_task = asyncio.create_task(
        _reconcile_loop(kernel, config.reconcile_interval)
    )

    # Dashboard (in-process uvicorn).
    import uvicorn  # SDK import deferred

    server_task: asyncio.Task[Any] | None = None
    if serve_dashboard:
        app = build_control_plane_app(plane)
        server_config = uvicorn.Config(
            app, host=config.api_host, port=config.api_port, log_level="warning"
        )
        server = uvicorn.Server(server_config)
        server_task = asyncio.create_task(server.serve())

    try:
        await runner.run()
        # Live mode blocks inside runner.run(); the dry-run exhausts its bars
        # quickly, so keep serving the dashboard until a stop signal arrives.
        if serve_dashboard:
            await stop_event.wait()
    finally:
        reconcile_task.cancel()
        if server_task is not None:
            server_task.cancel()
        if serve_dashboard and server.config.app is not None:
            logger.info("dashboard stopped")


async def _main() -> None:
    parser = argparse.ArgumentParser(description="Execution kernel live burn-in")
    parser.add_argument("--dry-run", action="store_true", help="paper broker + replay feed")
    parser.add_argument("--no-dashboard", action="store_true", help="do not serve the API")
    args = parser.parse_args()

    config = _BurnInConfig()
    errors = config.validate()
    if errors:
        raise SystemExit("Invalid burn-in config:\n  " + "\n  ".join(errors))

    loop = asyncio.get_running_loop()
    stop_event = asyncio.Event()

    def _sig() -> None:
        stop_event.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, _sig)

    await _run(
        config,
        dry_run=args.dry_run,
        serve_dashboard=not args.no_dashboard,
        stop_event=stop_event,
    )


if __name__ == "__main__":
    try:
        asyncio.run(_main())
    except KeyboardInterrupt:
        print("\nburn-in stopped")

