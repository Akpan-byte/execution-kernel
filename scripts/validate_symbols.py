#!/usr/bin/env python3
# CHANGE_SUMMARY
# 2026-08-10  kilo
#   - Created read-only symbol-discovery script for ProjectX/TopstepX.
#   - Authenticates once, then attempts TradingSuite.create for each candidate
#     symbol and reports the resolved instrument_id (broker contract id).
#   - Does NOT place orders; used to validate which kernel symbols can be mapped
#     before adding them to a live contract_map.
# WHY: Only MNQ has been live-tested; operators need a safe way to discover
#      which broker-provided indices the kernel can resolve without risking
#      live orders.

"""Read-only ProjectX symbol validator.

Reports whether each kernel symbol resolves to a broker contract id via the
ProjectX TradingSuite.  No orders are placed.

Example:
    python scripts/validate_symbols.py
    python scripts/validate_symbols.py --symbols MNQ NQ ES YM MES MYM M2K RTY
"""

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

logger = logging.getLogger("validate_symbols")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)

DEFAULT_SYMBOLS = ("MNQ", "NQ", "ES", "YM", "MES", "MYM", "M2K", "RTY")

ENV_PATH = Path("/config/projects/trading/live-bots/config/config.env")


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
    """Allow PROJECTX_* aliases for the canonical PROJECT_X_* names."""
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
# Symbol resolution
# ---------------------------------------------------------------------------


async def authenticate() -> Any:
    """Authenticate with ProjectX and return the raw client/account id."""
    try:
        from project_x_py import ProjectX
    except ImportError as exc:
        raise SystemExit(
            "project_x_py SDK is not installed; cannot validate symbols."
        ) from exc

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
    account_id = str(account_info.id)
    account_name_resolved = str(getattr(account_info, "name", ""))
    logger.info("Authenticated account %s (%s)", account_id, account_name_resolved)
    return px_client


async def resolve_symbol(symbol: str) -> dict[str, Any]:
    """Create a TradingSuite for ``symbol`` and return the instrument_id.

    Returns a dict with keys:
        symbol, success, instrument_id, error, elapsed_ms
    """
    from project_x_py.trading_suite import TradingSuite

    symbol = symbol.upper()
    started = asyncio.get_event_loop().time()
    result: dict[str, Any] = {
        "symbol": symbol,
        "success": False,
        "instrument_id": None,
        "error": None,
        "elapsed_ms": 0.0,
    }
    try:
        suite = await asyncio.wait_for(TradingSuite.create(symbol), timeout=30.0)
        instrument_id = getattr(suite, "instrument_id", None)
        result["success"] = instrument_id is not None and bool(instrument_id)
        result["instrument_id"] = instrument_id
        await suite.disconnect()
    except asyncio.TimeoutError:
        result["error"] = "Timed out creating TradingSuite"
    except Exception as exc:  # noqa: BLE001
        result["error"] = f"{type(exc).__name__}: {exc}"

    result["elapsed_ms"] = round((asyncio.get_event_loop().time() - started) * 1000, 1)
    return result


async def main() -> int:
    parser = argparse.ArgumentParser(
        description="Read-only ProjectX symbol/contract-id validator"
    )
    parser.add_argument(
        "--symbols",
        nargs="+",
        default=list(DEFAULT_SYMBOLS),
        help="Kernel symbols to validate (default: %(default)s)",
    )
    parser.add_argument(
        "--env",
        type=Path,
        default=ENV_PATH,
        help="Path to env file containing ProjectX credentials",
    )
    args = parser.parse_args()

    _load_env_file(args.env)
    _promote_env()
    _require_env("PROJECT_X_API_KEY")
    _require_env("PROJECT_X_USERNAME")

    await authenticate()

    results: list[dict[str, Any]] = []
    for symbol in args.symbols:
        logger.info("Resolving %s ...", symbol)
        result = await resolve_symbol(symbol)
        results.append(result)

    print("\n=== ProjectX Symbol Validation ===")
    print(f"{'Symbol':<8} {'Status':<10} {'Contract Id':<30} {'Time(ms)':<10} Error")
    for r in results:
        status = "OK" if r["success"] else "FAIL"
        contract_id = r["instrument_id"] or "-"
        error = (r["error"] or "")[:40]
        print(
            f"{r['symbol']:<8} {status:<10} {str(contract_id):<30} "
            f"{r['elapsed_ms']:<10} {error}"
        )

    ok_count = sum(1 for r in results if r["success"])
    total = len(results)
    print(f"\nResolved: {ok_count}/{total}")

    # Return non-zero if any symbol failed so CI/automation can react.
    return 0 if ok_count == total else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
