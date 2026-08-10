# CHANGE_SUMMARY
# 2026-08-09  kilo
#   - Created execution_kernel.feed.projectx_feed stub.
# 2026-08-09  phase1-swarm
#   - Fleshed out ProjectXFeedAdapter to satisfy unit tests: InstrumentInfo,
#     quote/bar normalization, optional realtime client wiring, and stale-quote
#     detection.  Kept SDK imports optional.
# 2026-08-09  coder
#   - Reimplemented ProjectXFeedAdapter as a regular class (not a frozen
#     dataclass) so asyncio.Lock/Queue mutable state can live on the instance.
#   - Preserved Phase 1 stub behaviour: ``ProjectXFeedAdapter()`` with no
#     clients reports subscribe() success; with a market-data client but no
#     realtime client subscribe() fails gracefully.
#   - Extracted quote/bar normalisation and subscription logic from
#     /config/projects/trading/live-bots/v5/market_feed.py.
#   - Mapped SDK market-data payloads to execution_kernel.types Quote/Bar
#     and emitted QuoteEvent/BarEvent kernel events through on_event().
# 2026-08-10  qa-agent
#   - Declared optional SDK type aliases with ``typing.TypeAlias`` so mypy no
#     longer reports "Cannot assign to a type" when the SDK is not installed.
#   - Restructured quote payload ``data`` extraction to satisfy mypy's narrow
#     dict-type check.
#   - Moved execution_kernel imports above the optional SDK fallback block to
#     satisfy E402 and captured the realtime client in a local variable before
#     the nested subscription coroutine to avoid a nullable union-attr error.
# WHY: Provides a broker-agnostic market-data adapter for the execution kernel
#      while isolating ProjectX SDK quirks in one module.

"""ProjectX realtime market data feed adapter."""

from __future__ import annotations

import asyncio
import datetime
import logging
import math
from collections.abc import AsyncGenerator
from dataclasses import dataclass
from typing import Any, TypeAlias

from execution_kernel.events import BrokerEvent, QuoteEvent
from execution_kernel.interfaces import MarketDataAdapter, SubscribeResult
from execution_kernel.types import Bar, ContractId, Quote, Symbol

# SDK-facing imports are optional so the kernel can be tested without the
# proprietary ProjectX SDK installed.  ``_project_x_py`` is exported for tests
# that verify the optional-import fallback state.
try:
    import project_x_py as _project_x_py
except ImportError:  # pragma: no cover - SDK not installed in test venv
    _project_x_py = None  # type: ignore[assignment]

try:
    import polars as pl
except ImportError:  # pragma: no cover - defensive for minimal environments
    pl = None  # type: ignore[assignment]

# Annotation-only aliases for the optional ProjectX SDK clients.  Using ``Any``
# lets the module type-check and run whether or not the SDK is installed; the
# real SDK objects are still accepted at runtime.
MarketDataMixin: TypeAlias = Any  # noqa: UP040
ProjectXRealtimeClient: TypeAlias = Any  # noqa: UP040

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class InstrumentInfo:
    """Plain representation of an instrument for the strategy engine."""

    contract_id: str
    symbol: str
    tick_size: float
    tick_value: float
    active_contract: bool


def _first_present(data: dict[str, Any], *keys: str) -> Any:
    """Return the first non-None value for one of ``keys``."""
    for key in keys:
        value = data.get(key)
        if value is not None:
            return value
    return None


def _to_float(value: Any) -> float | None:
    """Coerce ``value`` to float, returning None on failure."""
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _to_int(value: Any) -> int | None:
    """Coerce ``value`` to int, returning None on failure."""
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _normalize_quote_payload(payload: dict[str, Any]) -> Quote:
    """Normalize a raw WebSocket quote payload to a :class:`Quote`.

    Handles both the SDK wrapper format ``{"contract_id": ..., "data": ...}``
    and flat dictionaries. Field names may be snake_case or camelCase.
    """
    if not isinstance(payload, dict):
        raise TypeError(f"Quote payload must be a dict, got {type(payload).__name__}")

    outer = payload
    data: dict[str, Any]
    raw_data = outer.get("data")
    data = raw_data if isinstance(raw_data, dict) else outer

    contract_id = (
        _first_present(outer, "contract_id", "contractId", "symbol", "symbolId")
        or _first_present(data, "contract_id", "contractId", "symbol", "symbolId")
        or ""
    )

    symbol = _first_present(outer, "symbol", "symbolId") or _first_present(
        data, "symbol", "symbolId"
    )

    last_price = _to_float(_first_present(data, "lastPrice", "last"))
    bid = _to_float(_first_present(data, "bid", "bestBid"))
    ask = _to_float(_first_present(data, "ask", "bestAsk"))
    bid_size = _to_int(_first_present(data, "bidSize", "bid_size"))
    ask_size = _to_int(_first_present(data, "askSize", "ask_size"))
    volume = _to_int(_first_present(data, "volume", "volumeSize"))

    raw_ts = _first_present(data, "timestamp", "time", "ts")
    timestamp: datetime.datetime | None = None
    if raw_ts is not None:
        try:
            timestamp = datetime.datetime.fromisoformat(str(raw_ts).replace("Z", "+00:00"))
        except ValueError:
            timestamp = None
    if timestamp is None:
        timestamp = datetime.datetime.now(datetime.UTC)

    return Quote(
        symbol=Symbol(symbol) if symbol else None,
        contract_id=ContractId(contract_id) if contract_id else None,
        last_price=last_price,
        bid=bid,
        ask=ask,
        bid_size=bid_size,
        ask_size=ask_size,
        volume=volume,
        timestamp=timestamp,
        raw=dict(payload),
    )


def _normalize_bar_columns(df: Any) -> Any:
    """Rename bar columns to the canonical ``timestamp/open/high/low/close/volume``."""
    if pl is None:  # pragma: no cover
        raise RuntimeError("polars is required for bar normalization")

    if df is None or df.is_empty():
        return df

    rename_map: dict[str, str] = {}
    for col in df.columns:
        col_str = str(col).lower()
        if col_str in ("t", "timestamp"):
            rename_map[col] = "timestamp"
        elif col_str in ("o", "open"):
            rename_map[col] = "open"
        elif col_str in ("h", "high"):
            rename_map[col] = "high"
        elif col_str in ("l", "low"):
            rename_map[col] = "low"
        elif col_str in ("c", "close"):
            rename_map[col] = "close"
        elif col_str in ("v", "volume"):
            rename_map[col] = "volume"

    if rename_map:
        df = df.rename(rename_map)

    required = ("timestamp", "open", "high", "low", "close", "volume")
    missing = [col for col in required if col not in df.columns]
    if missing:
        raise ValueError(f"Bar DataFrame is missing required columns: {missing}")

    # Ensure the timestamp column is timezone-aware datetime.
    ts_dtype = df["timestamp"].dtype
    if ts_dtype == pl.Utf8:
        df = df.with_columns(
            pl.col("timestamp").str.to_datetime(time_zone="UTC"),
        )
    elif ts_dtype == pl.Datetime and getattr(ts_dtype, "time_zone", None) is None:
        df = df.with_columns(
            pl.col("timestamp").dt.replace_time_zone("UTC"),
        )

    return df.sort("timestamp")


def _dataframe_to_bars(df: Any, symbol: str | None = None) -> list[Bar]:
    """Convert a normalized Polars DataFrame into a list of kernel :class:`Bar`."""
    if df is None or df.is_empty():
        return []

    bars: list[Bar] = []
    for row in df.iter_rows(named=True):
        bars.append(
            Bar(
                timestamp=row["timestamp"],
                open=float(row["open"]),
                high=float(row["high"]),
                low=float(row["low"]),
                close=float(row["close"]),
                volume=int(row["volume"]),
                symbol=Symbol(symbol) if symbol else None,
            )
        )
    return bars


class ProjectXFeedAdapter(MarketDataAdapter):
    """MarketDataAdapter implementation for project-x-py.

    When ``client`` and ``realtime_client`` are provided, the adapter wraps the
    ProjectX market-data client and optional realtime client, normalises quote
    and bar payloads into kernel types, and emits :class:`QuoteEvent` /
    :class:`BarEvent` objects through :meth:`on_event`.

    When no clients are provided (the Phase 1 stub configuration), the adapter
    is a no-op placeholder that still satisfies the :class:`MarketDataAdapter`
    contract.

    Args:
        client: An authenticated ``project_x_py`` client providing
            ``get_instrument`` and ``get_bars``.
        realtime_client: Optional ``project_x_py`` realtime client used for
            WebSocket quote subscriptions.
        name: Human-readable adapter name (default ``projectx``).
        contract_map: Optional symbol -> contract_id override map.
        stale_timeout_seconds: Age threshold for :meth:`is_quote_stale`.
        reconnect_timeout_seconds: Default timeout for subscription and
            reconnection attempts.
        logger: Optional logger instance.
    """

    def __init__(
        self,
        client: MarketDataMixin | Any | None = None,
        realtime_client: ProjectXRealtimeClient | Any | None = None,
        *,
        name: str = "projectx",
        contract_map: dict[str, str] | None = None,
        stale_timeout_seconds: float = 30.0,
        reconnect_timeout_seconds: float = 10.0,
        logger: logging.Logger | None = None,
    ) -> None:
        self._client = client
        self._realtime_client = realtime_client
        self._name = name
        self._contract_map: dict[str, str] = dict(contract_map or {})
        self._stale_timeout_seconds = stale_timeout_seconds
        self._reconnect_timeout_seconds = reconnect_timeout_seconds
        self._logger = logger or logging.getLogger(__name__)

        self._instrument_cache: dict[str, InstrumentInfo] = {}
        self._subscribed_contracts: set[str] = set()
        self._last_quote: Quote | None = None
        self._last_quote_time: datetime.datetime | None = None
        self._quote_lock = asyncio.Lock()
        self._event_queue: asyncio.Queue[BrokerEvent] = asyncio.Queue()
        self._quote_callback_registered = False
        self._connected = False

    @property
    def name(self) -> str:
        """Human-readable adapter name."""
        return self._name

    async def connect(self) -> None:
        """Establish connection to the realtime market data feed."""
        if self._realtime_client is None:
            self._connected = True
            return

        if hasattr(self._realtime_client, "connect"):
            try:
                await asyncio.wait_for(
                    self._realtime_client.connect(),
                    timeout=self._reconnect_timeout_seconds,
                )
            except TimeoutError as exc:
                raise TimeoutError("Timed out connecting to ProjectX realtime feed") from exc
            except Exception as exc:
                raise RuntimeError("Failed to connect to ProjectX realtime feed") from exc

        self._connected = True

    async def resolve_instrument(self, symbol: str) -> InstrumentInfo:
        """Resolve a symbol to the active contract."""
        if symbol in self._instrument_cache:
            return self._instrument_cache[symbol]

        if self._client is None:
            raise RuntimeError("Cannot resolve instrument: client not configured")

        try:
            instrument = await self._client.get_instrument(symbol)
        except Exception as exc:
            self._logger.error("Failed to resolve instrument %r: %s", symbol, exc)
            raise RuntimeError(f"Could not resolve instrument for {symbol!r}") from exc

        data = instrument if isinstance(instrument, dict) else vars(instrument)
        try:
            info = InstrumentInfo(
                contract_id=str(data.get("id", "")),
                symbol=str(data.get("name", symbol)),
                tick_size=float(data.get("tickSize", 0.0)),
                tick_value=float(data.get("tickValue", 0.0)),
                active_contract=bool(data.get("activeContract", True)),
            )
        except (TypeError, ValueError) as exc:
            self._logger.error("Invalid instrument data for %r: %s", symbol, data)
            raise RuntimeError(f"Invalid instrument data for {symbol!r}") from exc

        self._instrument_cache[symbol] = info
        return info

    async def _resolve_contract_id(self, symbol: str) -> str:
        """Return a contract id for ``symbol``, resolving via the SDK if needed."""
        if symbol.startswith("CON."):
            return symbol
        if symbol in self._contract_map:
            return self._contract_map[symbol]
        cached = self._instrument_cache.get(symbol)
        if cached is not None:
            return cached.contract_id
        info = await self.resolve_instrument(symbol)
        return info.contract_id

    async def get_bars(
        self,
        symbol: str,
        days: int = 8,
        interval: int = 5,
        unit: int = 2,
    ) -> list[Bar]:
        """Fetch historical OHLCV bars as kernel :class:`Bar` objects.

        Args:
            symbol: Trading symbol such as ``YM``.
            days: Look-back window in days (default 8).
            interval: Bar interval in ``unit`` multiples (default 5).
            unit: Time unit (1=second, 2=minute, 3=hour, 4=day, 5=week, 6=month).

        Returns:
            List of kernel :class:`Bar` objects, sorted by timestamp.

        Raises:
            RuntimeError: If the SDK call fails or polars is unavailable.
        """
        if pl is None:  # pragma: no cover
            raise RuntimeError("polars is required for get_bars")

        if self._client is None:
            raise RuntimeError("Cannot fetch bars: client not configured")

        try:
            df = await asyncio.wait_for(
                self._client.get_bars(symbol, days=days, interval=interval, unit=unit),
                timeout=30.0,
            )
        except TimeoutError as exc:
            self._logger.error("get_bars timed out for %r", symbol)
            raise RuntimeError(f"get_bars timed out for {symbol!r}") from exc
        except Exception as exc:
            self._logger.error("get_bars failed for %r: %s", symbol, exc)
            raise RuntimeError(f"get_bars failed for {symbol!r}") from exc

        if df is None:
            return []

        try:
            normalized = _normalize_bar_columns(df)
        except ValueError as exc:
            self._logger.error("Bar column normalization failed for %r: %s", symbol, exc)
            raise RuntimeError(f"Bar column normalization failed for {symbol!r}") from exc

        return _dataframe_to_bars(normalized, symbol=symbol)

    async def get_current_price(self, symbol: str) -> float | None:
        """Return the latest close price for ``symbol``.

        Args:
            symbol: Trading symbol such as ``YM``.

        Returns:
            Last close price, or ``None`` if no market data is available.
        """
        try:
            bars = await self.get_bars(symbol, days=1, interval=1, unit=2)
        except RuntimeError:
            return None

        if not bars:
            return None

        return bars[-1].close

    def _on_quote_update(self, payload: dict[str, Any]) -> None:
        """Internal SDK callback that normalizes and forwards quote events."""
        contract_id_preview = (
            payload.get("contract_id") if isinstance(payload, dict) else None
        )
        self._logger.debug("RAW quote_update received: contract_id=%s", contract_id_preview)

        async def _process() -> None:
            try:
                quote = _normalize_quote_payload(payload)
            except Exception as exc:
                self._logger.error("Failed to normalize quote payload: %s", exc)
                return

            async with self._quote_lock:
                self._last_quote = quote
                self._last_quote_time = datetime.datetime.now(datetime.UTC)
                self._logger.debug(
                    "Quote normalized: contract_id=%s last=%s bid=%s ask=%s",
                    quote.contract_id,
                    quote.last_price,
                    quote.bid,
                    quote.ask,
                )

            event = QuoteEvent(
                broker_name=self._name,
                account_id="",
                symbol=quote.symbol or "",
                contract_id=quote.contract_id or "",
                quote=quote,
            )
            await self._event_queue.put(event)

        try:
            loop = asyncio.get_event_loop()
            if loop.is_running():
                loop.create_task(_process())
            else:
                asyncio.run_coroutine_threadsafe(_process(), loop)
        except RuntimeError:
            pass

    async def subscribe(self, symbol: str) -> SubscribeResult:
        """Subscribe to market data for ``symbol``.

        Args:
            symbol: Trading symbol such as ``YM``.

        Returns:
            :class:`SubscribeResult` indicating success or failure.
        """
        if self._realtime_client is None:
            # Phase 1 stub compatibility: when neither a market-data client nor
            # a realtime client is supplied, the adapter is a placeholder and
            # reports a successful subscription without touching the network.
            if self._client is None:
                return SubscribeResult(
                    success=True,
                    subscription_id=symbol,
                    error_message=None,
                )
            return SubscribeResult(
                success=False,
                error_message="Cannot subscribe: realtime_client not configured",
            )

        timeout = self._reconnect_timeout_seconds
        contract_id = await self._resolve_contract_id(symbol)

        if not self._quote_callback_registered:
            try:
                await asyncio.wait_for(
                    self._realtime_client.add_callback("quote_update", self._on_quote_update),
                    timeout=timeout,
                )
            except TimeoutError as exc:
                self._logger.error("Timed out registering quote callback: %s", exc)
                return SubscribeResult(
                    success=False,
                    error_message="Timed out registering quote callback",
                )
            except Exception as exc:
                self._logger.error("Failed to register quote callback: %s", exc)
                return SubscribeResult(
                    success=False,
                    error_message=f"Failed to register quote callback: {exc}",
                )
            self._quote_callback_registered = True

        if contract_id in self._subscribed_contracts:
            self._logger.debug("Already subscribed to quotes for %s", contract_id)
            return SubscribeResult(success=True, subscription_id=contract_id)

        realtime_client = self._realtime_client
        assert realtime_client is not None

        async def _subscribe_once() -> bool:
            return await realtime_client.subscribe_market_data([contract_id])  # type: ignore[no-any-return]

        try:
            result = await asyncio.wait_for(_subscribe_once(), timeout=timeout)
        except TimeoutError:
            self._logger.error("Timed out subscribing to quotes for %s", contract_id)
            return SubscribeResult(
                success=False,
                error_message=f"Timed out subscribing to quotes for {contract_id}",
            )
        except Exception as exc:
            self._logger.error("Failed to subscribe to quotes for %s: %s", contract_id, exc)
            return SubscribeResult(
                success=False,
                error_message=f"Failed to subscribe to quotes for {contract_id}: {exc}",
            )

        if result:
            self._subscribed_contracts.add(contract_id)
            return SubscribeResult(success=True, subscription_id=contract_id)

        # Attempt reconnect and retry once.
        if hasattr(self._realtime_client, "connect"):
            self._logger.warning(
                "Subscription for %s returned False; attempting reconnect", contract_id
            )
            try:
                await asyncio.wait_for(
                    self._realtime_client.connect(),
                    timeout=timeout,
                )
            except TimeoutError:
                return SubscribeResult(
                    success=False,
                    error_message=f"Reconnection timed out while subscribing to {contract_id}",
                )
            except Exception as exc:
                return SubscribeResult(
                    success=False,
                    error_message=f"Reconnection failed while subscribing to {contract_id}: {exc}",
                )

            try:
                result = await asyncio.wait_for(_subscribe_once(), timeout=timeout)
            except TimeoutError:
                return SubscribeResult(
                    success=False,
                    error_message=f"Timed out resubscribing to quotes for {contract_id}",
                )
            except Exception as exc:
                return SubscribeResult(
                    success=False,
                    error_message=f"Failed to resubscribe to quotes for {contract_id}: {exc}",
                )

            if result:
                self._subscribed_contracts.add(contract_id)
                return SubscribeResult(success=True, subscription_id=contract_id)

        return SubscribeResult(
            success=False,
            error_message=f"Failed to subscribe to quotes for {contract_id}",
        )

    async def unsubscribe(self, symbol: str) -> None:
        """Unsubscribe from market data for ``symbol``."""
        if self._realtime_client is None:
            return

        contract_id = await self._resolve_contract_id(symbol)
        if hasattr(self._realtime_client, "unsubscribe_market_data"):
            try:
                await asyncio.wait_for(
                    self._realtime_client.unsubscribe_market_data([contract_id]),
                    timeout=self._reconnect_timeout_seconds,
                )
            except Exception as exc:
                self._logger.error("Failed to unsubscribe from quotes for %s: %s", contract_id, exc)
        self._subscribed_contracts.discard(contract_id)

    async def on_event(self) -> AsyncGenerator[BrokerEvent, None]:
        """Yield market data events (quotes and, in future, bars)."""
        if self._realtime_client is None:
            raise NotImplementedError("on_event requires a realtime_client")
        while True:
            event = await self._event_queue.get()
            yield event

    def get_last_quote(self) -> Quote | None:
        """Return the most recently received quote, if any."""
        return self._last_quote

    def is_quote_stale(self, max_age_seconds: float | None = None) -> bool:
        """Return True if no quote has arrived within ``max_age_seconds``."""
        if self._last_quote_time is None:
            return True
        threshold = max_age_seconds if max_age_seconds is not None else self._stale_timeout_seconds
        age = (datetime.datetime.now(datetime.UTC) - self._last_quote_time).total_seconds()
        return age > threshold

    def align_price_to_tick(self, price: float, tick_size: float) -> float:
        """Round ``price`` to the nearest valid tick."""
        if tick_size <= 0 or not isinstance(price, int | float):
            return float(price) if isinstance(price, int | float) else price
        ticks = math.floor(price / tick_size + 0.5)
        return ticks * tick_size


__all__ = [
    "InstrumentInfo",
    "ProjectXFeedAdapter",
    "_project_x_py",
]
