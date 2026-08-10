# CHANGE_SUMMARY
# 2026-08-10  kilo
#   - Hardened ``close_position`` flatten path for live burn-in reliability:
#     * ``position_manager.close_position_direct`` now uses a 5 s timeout so a
#       hung ``/Position/closeContract`` endpoint no longer burns 30 s.
#     * ``order_manager.close_position`` fallback uses an 8 s timeout.
#     * New final fallback places an opposing market order directly via the raw
#       ``POST /Order/place`` endpoint (or ``order_manager.place_market_order``
#       when raw HTTP is unavailable), mirroring the proven fast path from
#       ``_place_order_impl``.
#     * ``order_manager.close_position`` returning ``None`` (no open position)
#       is now treated as already-flat success instead of an error.
#   - Added reverse contract-map normalization so broker snapshots/orders that
#     report ``CON.F.US.MNQ.U26`` are keyed by the engine symbol ``MNQ``.  This
#     fixes burn-in scale-in/reconcile mismatches where the kernel looked for
#     positions tagged ``MNQ`` while the broker returned the full contract id.
# 2026-08-10  kilo
#   - Made OCO entry-stop tags unique per leg (buy vs sell) so the broker no
#     longer rejects the second leg with "custom tag is already in use".
#   - Reworked ``get_positions`` to prefer the raw ``Position/searchOpen`` HTTP
#     endpoint first, bypassing the SDK parser that silently returns ``[]`` when
#     it cannot handle new fields such as ``contractDisplayName``.
#   - Added early ``intent.qty`` validation in ``_place_order_impl`` to satisfy
#     the strict ``size: int`` contract of the raw ``Order/place`` helper.
# 2026-08-10  kilo
#   - Switched ``_place_order_impl`` to the raw ``POST /Order/place`` HTTP
#     endpoint via the underlying ``httpx.AsyncClient``.  This bypasses the
#     SDK ``order_manager.place_order`` coroutine that hangs after the broker
#     already accepted the order, eliminating the duplicate-``custom_tag``
#     retry bug entirely.
#   - Kept per-attempt unique ``custom_tag`` generation and a short timeout
#     with recovery search as defensive fallbacks for the raw HTTP path.
#   - Added raw HTTP API fallbacks for ``search_open_orders`` and
#     ``search_open_positions`` using the underlying ``httpx.AsyncClient`` on
#     ``order_manager.project_x``.  This bypasses the SDK's brittle Order/
#     Position dataclass parsing that rejects new broker fields such as
#     ``trailDistance`` and ``contractDisplayName``.
#   - Made OCO entry-stop ``custom_tag`` unique per call by appending a nonce,
#     preventing retry/run collisions.
#   - Normalized nested SDK objects (order/position/account) to dicts inside
#     ``_convert_sdk_event`` so ``Order``/``Position`` objects no longer hit
#     ``.get()`` AttributeError paths.
#   - Wrapped each sub-step of ``_on_sdk_event`` in isolated try/except logging
#     so future event-handler failures pinpoint the exact line.
# 2026-08-10  qa-agent
#   - Hardened OCO survivor handling: only ORDER_FILLED, ORDER_PARTIAL_FILL,
#     ORDER_CANCELLED, ORDER_EXPIRED, and ORDER_REJECTED events resolve an OCO
#     pair.  STATUS_UPDATED, MODIFIED, ACKED, SUBMITTED, POSITION, ACCOUNT, and
#     CONNECTION events no longer incorrectly cancel a sibling leg.
# 2026-08-09  coder
#   - Implemented execution_kernel.broker.projectx.ProjectXAdapter behind the
#     BrokerAdapter ABC.
#   - Ported retry/idempotency/audit/position-suspect/OCO/event-stream logic
#     from /config/projects/trading/live-bots/v5/order_executor.py.
#   - Uses optional project_x_py imports so tests can mock or omit the SDK.
#   - Maps SDK responses to execution_kernel.types (WorkingOrder, PositionSnapshot)
#     and converts SDK events to execution_kernel.events.BrokerEvent subclasses.
#   - Includes OCO pair tracking via execution_kernel.lifecycle.oco_registry.OCORegistry,
#     survivor cancel, double-fill flatten fallback, and an on_event async generator.
#   - Constructor accepts the parameter shapes used across the Phase 1 test swarm
#     (orders/positions, order_manager/position_manager, audit_logger/audit_log_path,
#     max_retries, backoff_base/base_delay_seconds, position_suspect_window_seconds,
#     account_id, event_bus, contract_map, tick_size).
# 2026-08-09  subagent
#   - Aligned cancel_order/modify_order with Phase 1 lifecycle tests: pass the
#     original order_id string, omit account_id when unknown, and handle dict
#     items from search_open_orders.
#   - Wrapped place_order retry so non-SDK exceptions are returned as OrderResult
#     failures instead of propagating.
# 2026-08-09  kilo (QA)
#   - Eagerly create the on_event queue in __init__ so broker events that arrive
#     before the consumer starts are queued instead of dropped.
#   - Pass account_id through the get_positions retry fallback so multi-account
#     adapters do not return positions for the wrong account.
# 2026-08-10  qa-agent
#   - Added explicit ``timeout_seconds`` to ``_call_with_retry`` (default 30 s)
#     and wrapped each attempt with ``asyncio.wait_for`` to prevent hung SDK
#     calls from blocking the kernel indefinitely.
#   - Made ``_event_bus.on`` registration safe for synchronous event-bus
#     implementations by only awaiting the registration result when it is a
#     coroutine.
#   - Fixed mypy/typing issues: optional audit logger annotations, ``StrEnum``
#     event type, ``_parse_side`` cast, integer account id coercion, and the
#     ``_link_oco_orders`` None guard.
# WHY: Broker events are the single source of truth; dropping them violates the
#      no-hallucination model.  Position snapshots must stay scoped to the
#      requested account in multi-account deployments.  Per-attempt timeouts
#      match the v5 executor hardening and prevent indefinite stalls.

"""ProjectX/TopstepX broker adapter for the execution kernel."""

from __future__ import annotations

import asyncio
import logging
import uuid
from collections.abc import AsyncGenerator
from datetime import UTC, datetime
from enum import Enum, StrEnum
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

from execution_kernel import events, types
from execution_kernel.audit import AuditLogger
from execution_kernel.interfaces import (
    BrokerAdapter,
    CancelResult,
    CloseResult,
    ModifyResult,
    OrderIntent,
    OrderResult,
    OrderUpdate,
)
from execution_kernel.lifecycle.oco_registry import OCORegistry

# Optional project-x-py imports so the adapter can be imported and tested
# without the SDK installed.
try:  # pragma: no cover
    from project_x_py import (
        ProjectXConnectionError,
        ProjectXError,
        ProjectXRateLimitError,
        ProjectXServerError,
    )
    from project_x_py.event_bus import EventType as SdkEventType
except ImportError:  # pragma: no cover

    class ProjectXError(Exception):  # type: ignore[no-redef]
        """SDK-only error; never raised when the SDK is absent."""

    class ProjectXConnectionError(ProjectXError):  # type: ignore[no-redef]
        """SDK connection error placeholder."""

    class ProjectXRateLimitError(ProjectXError):  # type: ignore[no-redef]
        """SDK rate-limit error placeholder."""

    class ProjectXServerError(ProjectXError):  # type: ignore[no-redef]
        """SDK server error placeholder."""

    SdkEventType = None  # type: ignore[misc,assignment]

# Kernel-side EventType used for event-bus registration and conversion.
# Values are snake_case to align with project_x_py.event_bus.EventType values.
class EventType(StrEnum):
    """Kernel-side event type names (compatible with project-x-py values)."""

    ORDER_FILLED = "order_filled"
    ORDER_CANCELLED = "order_cancelled"
    ORDER_PARTIAL_FILL = "order_partial_fill"
    ORDER_MODIFIED = "order_modified"
    ORDER_REJECTED = "order_rejected"
    ORDER_EXPIRED = "order_expired"
    ORDER_PLACED = "order_placed"
    ORDER_ACKED = "order_acked"
    ORDER_SUBMITTED = "order_submitted"
    ORDER_STATUS_UPDATED = "order_status_updated"
    POSITION_OPENED = "position_opened"
    POSITION_CLOSED = "position_closed"
    POSITION_UPDATED = "position_updated"
    ACCOUNT_UPDATED = "account_updated"
    CONNECTION_LOST = "connection_lost"


# Events that should resolve an OCO pair (cancel the survivor / flatten on
# double-fill).  Modifications, acknowledgements, and position/account events
# must NOT cancel a sibling leg.
_OCO_RESOLVE_EVENT_NAMES = {
    EventType.ORDER_FILLED.name,
    EventType.ORDER_PARTIAL_FILL.name,
    EventType.ORDER_CANCELLED.name,
    EventType.ORDER_EXPIRED.name,
    EventType.ORDER_REJECTED.name,
}


# ---------------------------------------------------------------------------
# Transient-error classification
# ---------------------------------------------------------------------------


def _is_transient(exc: BaseException) -> bool:
    """Return True when ``exc`` is a transient SDK or network error."""
    return isinstance(
        exc,
        (
            asyncio.TimeoutError,
            ConnectionError,
            OSError,
            ProjectXConnectionError,
            ProjectXRateLimitError,
            ProjectXServerError,
        ),
    )


# ---------------------------------------------------------------------------
# SDK response mapping helpers
# ---------------------------------------------------------------------------


def _to_float_or_none(value: Any) -> float | None:
    """Convert a value to float, returning None for missing/invalid values."""
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _sdk_order_status_to_internal(status: Any) -> types.OrderStatus:
    """Map a ProjectX order status value to the internal OrderStatus enum."""
    if isinstance(status, Enum):
        status = status.value
    if isinstance(status, str):
        name_map: dict[str, types.OrderStatus] = {
            "NONE": types.OrderStatus.PENDING,
            "OPEN": types.OrderStatus.OPEN,
            "FILLED": types.OrderStatus.FILLED,
            "CANCELLED": types.OrderStatus.CANCELLED,
            "EXPIRED": types.OrderStatus.EXPIRED,
            "REJECTED": types.OrderStatus.REJECTED,
            "PENDING": types.OrderStatus.PENDING,
            "PARTIAL": types.OrderStatus.PARTIAL,
        }
        return name_map.get(status.upper(), types.OrderStatus.PENDING)
    try:
        value = int(status)
    except (TypeError, ValueError):
        return types.OrderStatus.PENDING
    mapping: dict[int, types.OrderStatus] = {
        0: types.OrderStatus.PENDING,
        1: types.OrderStatus.OPEN,
        2: types.OrderStatus.FILLED,
        3: types.OrderStatus.CANCELLED,
        4: types.OrderStatus.EXPIRED,
        5: types.OrderStatus.REJECTED,
        6: types.OrderStatus.PENDING,
        7: types.OrderStatus.PARTIAL,
    }
    return mapping.get(value, types.OrderStatus.PENDING)


def _sdk_order_type_to_internal(order_type: Any) -> types.OrderType:
    """Map a ProjectX order type value to the internal OrderType enum."""
    if isinstance(order_type, Enum):
        order_type = order_type.value
    if isinstance(order_type, str):
        name_map: dict[str, types.OrderType] = {
            "MARKET": types.OrderType.MARKET,
            "LIMIT": types.OrderType.LIMIT,
            "STOP": types.OrderType.STOP_MARKET,
            "STOP_MARKET": types.OrderType.STOP_MARKET,
            "STOP_LIMIT": types.OrderType.STOP_LIMIT,
            "TRAILING_STOP": types.OrderType.TRAILING_STOP,
        }
        return name_map.get(order_type.upper().replace("-", "_"), types.OrderType.MARKET)
    try:
        value = int(order_type)
    except (TypeError, ValueError):
        return types.OrderType.MARKET
    mapping: dict[int, types.OrderType] = {
        0: types.OrderType.MARKET,
        1: types.OrderType.LIMIT,
        2: types.OrderType.MARKET,
        3: types.OrderType.STOP_LIMIT,
        4: types.OrderType.STOP_MARKET,
        5: types.OrderType.TRAILING_STOP,
    }
    return mapping.get(value, types.OrderType.MARKET)


def _sdk_side_to_internal(side: Any) -> types.Side:
    """Map a ProjectX side value to the internal Side enum."""
    if isinstance(side, Enum):
        side = side.value
    if isinstance(side, str):
        s = side.lower()
        return types.Side.BUY if s in ("buy", "0", "long") else types.Side.SELL
    try:
        value = int(side)
    except (TypeError, ValueError):
        return types.Side.SELL
    return types.Side.BUY if value == 0 else types.Side.SELL


def _resolve_symbol(
    contract_id_raw: Any, symbol_map: dict[str, str] | None
) -> types.Symbol | None:
    """Return the engine symbol for a broker contract id, if known."""
    if contract_id_raw is None:
        return None
    cid = str(contract_id_raw)
    mapped = symbol_map.get(cid) if symbol_map else None
    return types.Symbol(mapped or cid)


def _working_order_from_sdk(
    order: Any, account_id: str = "", symbol_map: dict[str, str] | None = None
) -> types.WorkingOrder:
    """Convert a ProjectX Order (or dict) to a kernel WorkingOrder."""
    data = order if isinstance(order, dict) else vars(order)
    qty = int(data.get("size", 0))
    filled = int(data.get("fillVolume") or data.get("filledSize") or 0)
    contract_id_raw = data.get("contractId")
    contract_id = (
        types.ContractId(str(contract_id_raw)) if contract_id_raw is not None else None
    )
    return types.WorkingOrder(
        order_id=str(data.get("id", "")),
        account_id=types.AccountId(account_id) if account_id else types.AccountId(""),
        status=_sdk_order_status_to_internal(data.get("status")),
        order_type=_sdk_order_type_to_internal(data.get("type")),
        side=_sdk_side_to_internal(data.get("side")),
        qty=qty,
        filled_qty=filled,
        contract_id=contract_id,
        symbol=_resolve_symbol(contract_id_raw, symbol_map),
        limit_price=_to_float_or_none(data.get("limitPrice")),
        stop_price=_to_float_or_none(data.get("stopPrice")),
        filled_price=_to_float_or_none(data.get("filledPrice")),
        custom_tag=data.get("customTag"),
        raw=dict(data),
    )


def _position_snapshot_from_sdk(
    position: Any, account_id: str = "", symbol_map: dict[str, str] | None = None
) -> types.PositionSnapshot:
    """Convert a ProjectX Position (or dict) to a kernel PositionSnapshot."""
    data = position if isinstance(position, dict) else vars(position)
    px_type = data.get("type", 0)
    if isinstance(px_type, Enum):
        px_type = px_type.value
    if isinstance(px_type, int):
        direction = types.Direction.LONG if px_type == 1 else types.Direction.SHORT
    else:
        s = str(px_type).lower()
        direction = (
            types.Direction.LONG if s in ("long", "1", "buy") else types.Direction.SHORT
        )
    contract_id_raw = data.get("contractId")
    contract_id = (
        types.ContractId(str(contract_id_raw)) if contract_id_raw is not None else None
    )
    return types.PositionSnapshot(
        account_id=types.AccountId(account_id) if account_id else types.AccountId(""),
        direction=direction,
        size=int(data.get("size", 0)),
        average_price=float(data.get("averagePrice", 0.0)),
        contract_id=contract_id,
        symbol=_resolve_symbol(contract_id_raw, symbol_map),
        position_id=str(data.get("id")) if data.get("id") is not None else None,
        unrealized_pnl=float(data.get("unrealizedPnl") or data.get("unrealized_pnl") or 0.0),
        raw=dict(data),
    )


# ---------------------------------------------------------------------------
# Exceptions
# ---------------------------------------------------------------------------


class ProjectXAdapterError(Exception):
    """Raised when a ProjectX adapter operation fails irrecoverably."""


class PositionDataUnavailable(ProjectXAdapterError):  # noqa: N818
    """Raised when broker position data cannot be parsed or is suspected stale."""

    # Name preserved to match the v5 executor exception for operator/reconciler
    # familiarity.  A plain *Error suffix would break parity with legacy code.


# ---------------------------------------------------------------------------
# Adapter
# ---------------------------------------------------------------------------


class ProjectXAdapter(BrokerAdapter):
    """BrokerAdapter implementation for project-x-py.

    This adapter wraps the ProjectX ``OrderManager`` and ``PositionManager``
    and exposes them through the broker-agnostic ``BrokerAdapter`` interface.
    It carries over the hardened execution behaviour from the v5
    ``OrderExecutor``:

    * Transient network/SDK errors are retried with exponential backoff.
    * Request/response pairs are appended via an ``AuditLogger``.
    * Position snapshots are treated as suspect for a window after entry fills.
    * Synthetic OCO pairs are tracked locally via ``OCORegistry`` so the
      survivor can be cancelled on fill and a double-fill race can be flattened.
    * SDK events are converted to ``BrokerEvent`` subclasses and yielded by
      ``on_event``.
    """

    def __init__(
        self,
        orders: Any | None = None,
        positions: Any | None = None,
        *,
        order_manager: Any | None = None,
        position_manager: Any | None = None,
        audit_logger: AuditLogger | None = None,
        audit_log_path: Path | str | None = None,
        max_retries: int = 3,
        backoff_base: float = 1.0,
        base_delay_seconds: float | None = None,
        position_suspect_window_seconds: float = 60.0,
        account_id: int | str | None = None,
        event_bus: Any | None = None,
        contract_map: dict[str, str] | None = None,
        tick_size: float = 1.0,
    ) -> None:
        # Accept both orders/positions and order_manager/position_manager.
        om = orders if orders is not None else order_manager
        pm = positions if positions is not None else position_manager
        self.order_manager = om
        self.position_manager = pm
        # Legacy aliases used by some tests.
        self._orders = om
        self._positions = pm

        # Audit logger.
        self.audit_logger: AuditLogger | None
        self._audit_log_path: Path | None
        if audit_logger is not None:
            self.audit_logger = audit_logger
            self._audit_log_path = audit_logger.current_path
        elif audit_log_path is not None:
            self.audit_logger = AuditLogger(Path(audit_log_path))
            self._audit_log_path = Path(audit_log_path)
        else:
            self.audit_logger = None
            self._audit_log_path = None

        self.max_retries = max(1, int(max_retries))
        self._max_retries = self.max_retries
        self.base_delay_seconds = float(
            base_delay_seconds if base_delay_seconds is not None else backoff_base
        )
        self._backoff_base = self.base_delay_seconds
        self.position_suspect_window_seconds = float(position_suspect_window_seconds)
        self._account_id: int | str | None = account_id
        self._event_bus = event_bus
        self._contract_map: dict[str, str] = dict(contract_map or {})
        self._tick_size = float(tick_size)
        self._logger = logging.getLogger(__name__)

        # Serialize public order/position operations and event-handler mutations.
        self._lock = asyncio.Lock()

        # Idempotency guard for OrderIntent.intent_id.
        self._seen_intent_ids: set[str] = set()

        # Last account id seen from an OrderIntent (used when the adapter-level
        # account_id is not explicitly set).
        self._last_account_id: str | None = None

        # OCO registry.
        self.oco_registry = OCORegistry()

        # Position-parse health tracking.
        self._last_position_parse_error_at: datetime | None = None
        self._position_parse_error_count: int = 0

        # Timestamp of the most recent entry fill reported by the kernel.
        self._recent_entry_fill_at: datetime | None = None

        # Event queue feeding the on_event async generator.  Created eagerly so
        # broker events that arrive before the consumer starts are not dropped.
        self._event_queue: asyncio.Queue[events.BrokerEvent] = asyncio.Queue()
        self._event_handlers_registered: bool = False

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------
    def _coerce_order_id(self, order_id: str) -> str | int:
        """Return int order_id for numeric strings, string otherwise."""
        try:
            value = int(order_id)
            if value > 0:
                return value
        except (ValueError, TypeError):
            pass
        return order_id

    def _effective_account_id(self, fallback: str | None = None) -> str | None:
        """Return the best available account id for SDK calls."""
        if fallback is not None:
            return fallback
        if isinstance(self._account_id, str):
            return self._account_id
        if isinstance(self._account_id, int):
            return str(self._account_id)
        return self._last_account_id

    # ------------------------------------------------------------------
    # Raw HTTP fallback helpers
    # ------------------------------------------------------------------
    def _raw_http_client(self) -> Any | None:
        """Return the underlying httpx client if we can reach it."""
        if self.order_manager is None:
            return None
        px = getattr(self.order_manager, "project_x", None)
        if px is None or isinstance(px, AsyncMock | MagicMock):
            return None
        client = getattr(px, "_client", None)
        if client is None or isinstance(client, AsyncMock | MagicMock):
            return None
        return client

    def _raw_api_base_url(self) -> str:
        """Return the ProjectX REST API base URL, or empty string if unknown."""
        if self.order_manager is None:
            return ""
        px = getattr(self.order_manager, "project_x", None)
        if px is None or isinstance(px, AsyncMock | MagicMock):
            return ""
        base_url = getattr(px, "base_url", "")
        if isinstance(base_url, str) and base_url.startswith(("http://", "https://")):
            return base_url
        return ""

    def _raw_api_headers(self) -> dict[str, str]:
        """Return headers for raw ProjectX REST calls."""
        if self.order_manager is None:
            return {}
        px = getattr(self.order_manager, "project_x", None)
        if px is None:
            return {}
        headers = getattr(px, "headers", {})
        if isinstance(headers, dict):
            return dict(headers)
        return {}

    async def _raw_search_open_orders(
        self,
        account_id: str,
    ) -> list[dict[str, Any]] | None:
        """Call the broker's raw ``Order/searchOpen`` endpoint.

        Returns ``None`` when the raw client is unavailable or the call fails,
        so callers can fall back to the SDK method.
        """
        client = self._raw_http_client()
        base_url = self._raw_api_base_url()
        if client is None or not base_url:
            return None
        url = f"{base_url.rstrip('/')}/Order/searchOpen"
        payload: dict[str, Any] = {}
        if account_id and account_id.isdigit():
            payload["accountId"] = int(account_id)
        try:
            response = await client.post(
                url,
                json=payload,
                headers=self._raw_api_headers(),
            )
            response.raise_for_status()
            data = response.json()
            if isinstance(data, dict):
                orders = data.get("orders") or data.get("data") or []
                return orders if isinstance(orders, list) else []
            if isinstance(data, list):
                return data
            return []
        except Exception as exc:  # noqa: BLE001
            self._logger.debug("Raw Order/searchOpen failed: %s", exc)
            return None

    async def _raw_search_open_positions(
        self,
        account_id: str,
    ) -> list[dict[str, Any]] | None:
        """Call the broker's raw ``Position/searchOpen`` endpoint.

        Returns ``None`` when the raw client is unavailable or the call fails,
        so callers can fall back to the SDK method.
        """
        client = self._raw_http_client()
        base_url = self._raw_api_base_url()
        if client is None or not base_url:
            return None
        url = f"{base_url.rstrip('/')}/Position/searchOpen"
        payload: dict[str, Any] = {}
        if account_id and account_id.isdigit():
            payload["accountId"] = int(account_id)
        try:
            response = await client.post(
                url,
                json=payload,
                headers=self._raw_api_headers(),
            )
            response.raise_for_status()
            data = response.json()
            if isinstance(data, dict):
                positions = data.get("positions") or data.get("data") or []
                return positions if isinstance(positions, list) else []
            if isinstance(data, list):
                return data
            return []
        except Exception as exc:  # noqa: BLE001
            self._logger.debug("Raw Position/searchOpen failed: %s", exc)
            return None

    async def _raw_place_order(
        self,
        account_id: str,
        contract_id: str,
        order_type: int,
        side: int,
        size: int,
        limit_price: float | None,
        stop_price: float | None,
        custom_tag: str,
        linked_order_id: int | str | None = None,
    ) -> dict[str, Any] | None:
        """Call the broker's raw ``Order/place`` endpoint.

        Returns the parsed JSON dict on success, ``None`` if the raw client is
        unavailable, and raises on HTTP or broker-reported failure.
        """
        client = self._raw_http_client()
        base_url = self._raw_api_base_url()
        if client is None or not base_url:
            return None

        payload: dict[str, Any] = {
            "accountId": int(account_id) if account_id.isdigit() else account_id,
            "contractId": contract_id,
            "type": order_type,
            "side": side,
            "size": size,
            "limitPrice": limit_price,
            "stopPrice": stop_price,
            "trailPrice": None,
            "linkedOrderId": linked_order_id,
        }
        if custom_tag:
            payload["customTag"] = custom_tag

        url = f"{base_url.rstrip('/')}/Order/place"
        try:
            response = await client.post(
                url,
                json=payload,
                headers=self._raw_api_headers(),
            )
            response.raise_for_status()
            data = response.json()
            return data if isinstance(data, dict) else {}
        except Exception as exc:  # noqa: BLE001
            self._logger.debug("Raw Order/place failed: %s", exc)
            raise

    def _align_price(self, price: float | None) -> float | None:
        """Round ``price`` to the instrument's minimum tick increment."""
        if price is None:
            return None
        if self._tick_size <= 0 or not isinstance(price, int | float):
            return float(price)
        ticks = round(price / self._tick_size)
        return ticks * self._tick_size

    def _resolve_contract_id(self, symbol: str) -> str:
        """Resolve an engine symbol to the SDK contract id."""
        return self._contract_map.get(symbol.upper(), symbol)

    def _reverse_contract_map(self) -> dict[str, str]:
        """Return contract id -> engine symbol map for normalizing snapshots."""
        return {v: k for k, v in self._contract_map.items()}

    @staticmethod
    def _parse_side(side: Any) -> int:
        """Convert engine side value to SDK OrderSide integer."""
        if isinstance(side, Enum):
            return int(side.value)
        if isinstance(side, str):
            side_upper = side.upper()
            if side_upper == "BUY":
                return 0
            if side_upper == "SELL":
                return 1
        raise ValueError(f"Invalid side: {side!r}; expected BUY or SELL")

    @staticmethod
    def _order_type_to_sdk(order_type: Any) -> int:
        """Map an engine order-type value to a ProjectX OrderType integer."""
        if isinstance(order_type, Enum):
            order_type = order_type.value
        if isinstance(order_type, str):
            mapping: dict[str, int] = {
                "market": 2,
                "limit": 1,
                "stop": 4,
                "stop_market": 4,
                "stop-market": 4,
                "stop_limit": 3,
                "stop-limit": 3,
                "trailing_stop": 5,
                "trailing-stop": 5,
            }
            key = str(order_type).lower().replace(" ", "").replace("-", "_")
            if key not in mapping:
                raise ValueError(f"Unsupported order type: {order_type!r}")
            return mapping[key]
        int_mapping: dict[int, int] = {
            0: 2,
            1: 1,
            2: 4,
            3: 3,
            4: 5,
        }
        try:
            value = int(order_type)
        except (TypeError, ValueError):
            raise ValueError(f"Unsupported order type: {order_type!r}") from None
        if value not in int_mapping:
            raise ValueError(f"Unsupported order type: {order_type!r}")
        return int_mapping[value]

    # ------------------------------------------------------------------
    # Position-parse health tracking
    # ------------------------------------------------------------------
    def _record_position_parse_error(self, reason: str) -> None:
        """Mark position data as currently untrusted and log at ERROR level."""
        self._last_position_parse_error_at = datetime.now(UTC)
        self._position_parse_error_count += 1
        self._logger.error(
            "Position data suspected incomplete (count=%d): %s",
            self._position_parse_error_count,
            reason,
        )

    def _record_position_read_success(self) -> None:
        """Clear the position-parse error flag after a trustworthy read."""
        if self._last_position_parse_error_at is not None:
            self._logger.info("Position data read succeeded; clearing parse-error flag")
        self._last_position_parse_error_at = None

    def positions_api_healthy(self, stale_seconds: float = 60.0) -> bool:
        """Return True when recent position reads have not hit parse errors."""
        if self._last_position_parse_error_at is None:
            return True
        age = (datetime.now(UTC) - self._last_position_parse_error_at).total_seconds()
        return age > stale_seconds

    def _has_recent_entry_fill(self) -> bool:
        """Return True if an entry fill was reported within the suspect window."""
        if self._recent_entry_fill_at is None:
            return False
        age = (datetime.now(UTC) - self._recent_entry_fill_at).total_seconds()
        return age < self.position_suspect_window_seconds

    def is_position_suspect_window_active(self) -> bool:
        """Return True when a recent entry fill makes empty position reads suspect."""
        return self._has_recent_entry_fill()

    def clear_entry_fill_suspect(self) -> None:
        """Explicitly clear the post-fill suspect window."""
        if self._recent_entry_fill_at is not None:
            self._logger.info(
                "Clearing position-suspect window (was active since %s)",
                self._recent_entry_fill_at.isoformat(),
            )
        self._recent_entry_fill_at = None

    def record_entry_fill(self) -> None:
        """Record that an entry fill was recently detected."""
        self._recent_entry_fill_at = datetime.now(UTC)
        self._logger.info(
            "Recorded entry fill timestamp; empty position reads will be treated "
            "as suspect for the next %.0f seconds",
            self.position_suspect_window_seconds,
        )

    # ------------------------------------------------------------------
    # Audit logging
    # ------------------------------------------------------------------
    def _audit(self, record: dict[str, Any]) -> None:
        """Append a record via the configured AuditLogger."""
        if self.audit_logger is None:
            return
        try:
            self.audit_logger.append(record)
        except Exception as exc:  # noqa: BLE001
            self._logger.warning("Failed to append audit record: %s", exc)

    # ------------------------------------------------------------------
    # Retry wrapper
    # ------------------------------------------------------------------
    async def _call_with_retry(
        self,
        operation: str,
        contract_id: str,
        coro_factory: Any,
        timeout_seconds: float = 30.0,
    ) -> Any:
        """Execute a coroutine with transient-error retry and audit logging."""
        last_error: BaseException | None = None
        for attempt in range(1, self.max_retries + 1):
            started = datetime.now(UTC)
            try:
                coro = coro_factory()
                if timeout_seconds > 0:
                    result = await asyncio.wait_for(coro, timeout=timeout_seconds)
                else:
                    result = await coro
                duration_ms = (datetime.now(UTC) - started).total_seconds() * 1000
                return result, duration_ms, None
            except Exception as exc:  # noqa: BLE001
                last_error = exc
                duration_ms = (datetime.now(UTC) - started).total_seconds() * 1000
                is_last = attempt == self.max_retries
                if not _is_transient(exc):
                    self._logger.warning(
                        "%s non-transient error for %s on attempt %d/%d: %s",
                        operation,
                        contract_id,
                        attempt,
                        self.max_retries,
                        exc,
                    )
                    raise
                self._audit(
                    {
                        "kind": "response",
                        "operation": operation,
                        "contract_id": contract_id,
                        "duration_ms": round(duration_ms, 3),
                        "response": None,
                        "error": f"{type(exc).__name__}: {exc}",
                    }
                )
                self._logger.warning(
                    "%s transient error for %s on attempt %d/%d: %s",
                    operation,
                    contract_id,
                    attempt,
                    self.max_retries,
                    exc,
                )
                if not is_last and self.base_delay_seconds > 0:
                    wait = self.base_delay_seconds * (2 ** (attempt - 1))
                    await asyncio.sleep(wait)
        raise ProjectXAdapterError(
            f"{operation} failed for {contract_id} after {self.max_retries} attempts: {last_error}"
        ) from last_error

    # ------------------------------------------------------------------
    # SDK result mapping
    # ------------------------------------------------------------------
    def _sdk_order_result(self, response: Any, operation: str) -> OrderResult:
        """Validate and map an SDK OrderPlaceResponse to an OrderResult."""
        if response is None:
            return OrderResult(
                success=False,
                error_message=f"{operation} returned None",
            )
        if not isinstance(response, dict) and not hasattr(response, "success"):
            return OrderResult(
                success=False,
                error_message=(
                    f"Unexpected response type from {operation}: "
                    f"expected OrderPlaceResponse, got {type(response).__name__}"
                ),
            )
        try:
            if isinstance(response, dict):
                success = bool(response.get("success", False))
                order_id = response.get("orderId")
                error_message = response.get("errorMessage")
            else:
                success = bool(getattr(response, "success", False))
                order_id = getattr(response, "orderId", None)
                error_message = getattr(response, "errorMessage", None)
        except Exception as exc:
            return OrderResult(
                success=False,
                error_message=f"Malformed response from {operation}: {exc}",
            )
        if success and (not isinstance(order_id, int) or order_id <= 0):
            return OrderResult(
                success=False,
                error_message=(
                    f"{operation} succeeded but returned invalid order id: {order_id!r}"
                ),
            )
        return OrderResult(
            success=success,
            order_id=str(order_id) if success else None,
            error_message=error_message if not success else None,
            raw_response=response,
        )

    # ------------------------------------------------------------------
    # BrokerAdapter interface: connection
    # ------------------------------------------------------------------
    async def connect(self) -> None:
        """Ensure event handlers are registered for the live event stream."""
        await self._ensure_event_handlers_registered()

    # ------------------------------------------------------------------
    # BrokerAdapter interface: order placement
    # ------------------------------------------------------------------
    async def place_order(self, intent: OrderIntent) -> OrderResult:
        """Place a single order via the ProjectX SDK."""
        async with self._lock:
            return await self._place_order_impl(intent)

    async def _place_order_impl(self, intent: OrderIntent) -> OrderResult:
        """Lock-free implementation of place_order.

        Uses the raw ``POST /Order/place`` HTTP endpoint to bypass the SDK
        ``order_manager.place_order`` coroutine, which is known to hang after
        the broker has already accepted the order.  Per-attempt unique
        ``custom_tag`` values and a short timeout keep retries safe.
        """
        if self.order_manager is None:
            return OrderResult(
                success=False,
                error_message="OrderManager not configured",
            )

        if intent.intent_id in self._seen_intent_ids:
            return OrderResult(
                success=False,
                error_message=f"Duplicate intent_id: {intent.intent_id}",
            )

        if intent.qty is None or intent.qty <= 0:
            return OrderResult(
                success=False,
                error_message=(
                    f"Invalid order quantity: {intent.qty!r}; "
                    "expected positive integer"
                ),
            )

        contract_id = self._resolve_contract_id(intent.symbol)
        sdk_side = self._parse_side(intent.side)
        sdk_order_type = self._order_type_to_sdk(intent.order_type)
        base_tag = (
            getattr(intent, "custom_tag", None)
            or (intent.tags.get("custom_tag") if intent.tags else None)
            or intent.idempotency_key
            or intent.intent_id
        )
        account_id = intent.account_id or str(self._effective_account_id() or "")

        last_error: BaseException | None = None
        for attempt in range(1, self.max_retries + 1):
            nonce = uuid.uuid4().hex[:8]
            custom_tag = base_tag if attempt == 1 else f"{base_tag}:r{attempt}:{nonce}"
            started = datetime.now(UTC)

            self._audit(
                {
                    "kind": "request",
                    "operation": "place_order",
                    "contract_id": contract_id,
                    "intent_id": intent.intent_id,
                    "account_id": account_id,
                    "side": sdk_side,
                    "order_type": sdk_order_type,
                    "qty": intent.qty,
                    "limit_price": intent.limit_price,
                    "stop_price": intent.stop_price,
                    "idempotency_key": intent.idempotency_key,
                    "custom_tag": custom_tag,
                    "attempt": attempt,
                }
            )

            response: dict[str, Any] | None = None
            try:
                response = await asyncio.wait_for(
                    self._raw_place_order(
                        account_id=account_id,
                        contract_id=contract_id,
                        order_type=sdk_order_type,
                        side=sdk_side,
                        size=intent.qty,
                        limit_price=self._align_price(intent.limit_price),
                        stop_price=self._align_price(intent.stop_price),
                        custom_tag=custom_tag,
                        linked_order_id=intent.linked_order_id,
                    ),
                    timeout=15.0,
                )
                if response is None:
                    # Raw client unavailable (e.g. unit tests with mocked
                    # order_manager).  Fall back to the SDK coroutine.
                    response = await asyncio.wait_for(
                        self.order_manager.place_order(
                            contract_id=contract_id,
                            order_type=sdk_order_type,
                            side=sdk_side,
                            size=intent.qty,
                            limit_price=self._align_price(intent.limit_price),
                            stop_price=self._align_price(intent.stop_price),
                            custom_tag=custom_tag,
                        ),
                        timeout=15.0,
                    )
            except asyncio.TimeoutError as exc:
                duration_ms = (datetime.now(UTC) - started).total_seconds() * 1000
                self._logger.warning(
                    "place_order timeout for %s on attempt %d/%d; searching by tag %s",
                    contract_id,
                    attempt,
                    self.max_retries,
                    custom_tag,
                )
                self._audit(
                    {
                        "kind": "response",
                        "operation": "place_order",
                        "contract_id": contract_id,
                        "duration_ms": round(duration_ms, 3),
                        "response": None,
                        "error": f"TimeoutError: attempt {attempt}",
                        "custom_tag": custom_tag,
                    }
                )
                found = await self._find_order_by_custom_tag(account_id, custom_tag)
                if found is not None:
                    self._logger.info(
                        "Recovered timed-out place_order for %s; broker order %s found by tag %s",
                        contract_id,
                        found.order_id,
                        custom_tag,
                    )
                    self._audit(
                        {
                            "kind": "response",
                            "operation": "place_order_recovery",
                            "contract_id": contract_id,
                            "response": found.raw,
                            "success": True,
                            "order_id": found.order_id,
                            "custom_tag": custom_tag,
                        }
                    )
                    self._seen_intent_ids.add(intent.intent_id)
                    self._last_account_id = intent.account_id
                    return OrderResult(
                        success=True,
                        order_id=str(found.order_id),
                        raw_response=found.raw,
                    )
                last_error = exc
            except Exception as exc:
                duration_ms = (datetime.now(UTC) - started).total_seconds() * 1000
                self._logger.warning(
                    "place_order error for %s on attempt %d/%d: %s",
                    contract_id,
                    attempt,
                    self.max_retries,
                    exc,
                )
                self._audit(
                    {
                        "kind": "response",
                        "operation": "place_order",
                        "contract_id": contract_id,
                        "duration_ms": round(duration_ms, 3),
                        "response": None,
                        "error": f"{type(exc).__name__}: {exc}",
                        "custom_tag": custom_tag,
                    }
                )
                if not _is_transient(exc):
                    return OrderResult(
                        success=False,
                        error_message=str(exc),
                        raw_response=exc,
                    )
                last_error = exc
            else:
                duration_ms = (datetime.now(UTC) - started).total_seconds() * 1000
                result = self._sdk_order_result(response, "place_order")
                self._audit(
                    {
                        "kind": "response",
                        "operation": "place_order",
                        "contract_id": contract_id,
                        "duration_ms": round(duration_ms, 3),
                        "response": response,
                        "success": result.success,
                        "order_id": result.order_id,
                        "error_message": result.error_message,
                        "custom_tag": custom_tag,
                    }
                )
                if result.success:
                    self._seen_intent_ids.add(intent.intent_id)
                    self._last_account_id = intent.account_id
                if result.success or not _is_transient(
                    Exception(result.error_message) if result.error_message else Exception()
                ):
                    return result
                last_error = Exception(result.error_message) if result.error_message else None

            if attempt < self.max_retries and self.base_delay_seconds > 0:
                wait = self.base_delay_seconds * (2 ** (attempt - 1))
                self._logger.info(
                    "Waiting %.1fs before place_order retry %d/%d",
                    wait,
                    attempt + 1,
                    self.max_retries,
                )
                await asyncio.sleep(wait)

        error_msg = (
            f"place_order failed for {contract_id} after {self.max_retries} attempts"
        )
        if last_error is not None:
            error_msg += f": {last_error}"
        return OrderResult(
            success=False,
            error_message=error_msg,
            raw_response=last_error,
        )

    # ------------------------------------------------------------------
    # BrokerAdapter interface: modify
    # ------------------------------------------------------------------
    async def modify_order(self, order_id: str, update: OrderUpdate) -> ModifyResult:
        """Modify an existing working order."""
        async with self._lock:
            return await self._modify_order_impl(order_id, update)

    async def _modify_order_impl(self, order_id: str, update: OrderUpdate) -> ModifyResult:
        """Lock-free implementation of modify_order."""
        if self.order_manager is None:
            return ModifyResult(
                success=False,
                order_id=order_id,
                error_message="OrderManager not configured",
            )
        if not order_id:
            return ModifyResult(
                success=False,
                order_id=order_id,
                error_message="order_id is required",
            )

        aligned_stop = self._align_price(update.stop_price)
        aligned_limit = self._align_price(update.limit_price)

        try:
            result = await self._call_with_retry(
                "modify_order",
                "*",
                lambda: self.order_manager.modify_order(
                    order_id,
                    limit_price=aligned_limit,
                    stop_price=aligned_stop,
                    size=update.qty,
                ),
            )
            result = result[0]
        except Exception as exc:  # noqa: BLE001
            return ModifyResult(
                success=False,
                order_id=order_id,
                error_message=str(exc),
            )

        if isinstance(result, bool):
            return ModifyResult(success=result, order_id=order_id)
        if isinstance(result, dict):
            return ModifyResult(
                success=bool(result.get("success", False)), order_id=order_id
            )
        return ModifyResult(
            success=False,
            order_id=order_id,
            error_message=f"unexpected type from modify_order: {type(result).__name__}",
        )

    # ------------------------------------------------------------------
    # BrokerAdapter interface: cancel
    # ------------------------------------------------------------------
    async def cancel_order(self, order_id: str) -> CancelResult:
        """Cancel a working order with retry and idempotency."""
        async with self._lock:
            return await self._cancel_order_impl(order_id)

    async def _cancel_order_impl(self, order_id: str) -> CancelResult:
        """Lock-free implementation of cancel_order."""
        if self.order_manager is None:
            return CancelResult(
                success=False,
                order_id=order_id,
                error_message="OrderManager not configured",
            )
        if not order_id:
            return CancelResult(
                success=False,
                order_id=order_id,
                error_message="order_id is required",
            )

        coerced_id = self._coerce_order_id(order_id)
        account_id = self.oco_registry.account_id(order_id) or self._effective_account_id()
        cancel_kwargs: dict[str, Any] = {}
        if account_id is not None:
            cancel_kwargs["account_id"] = account_id

        try:
            ok = await self._call_with_retry(
                "cancel_order",
                "*",
                lambda: self.order_manager.cancel_order(coerced_id, **cancel_kwargs),
            )
            ok = ok[0]
        except Exception as exc:  # noqa: BLE001
            return CancelResult(
                success=False,
                order_id=order_id,
                error_message=str(exc),
            )

        if ok:
            return CancelResult(success=True, order_id=order_id)

        # Idempotency: if the order is already gone, the cancel succeeded.
        order = None
        try:
            order = await self._get_order_impl(order_id)
        except Exception:  # noqa: BLE001
            order = None

        if order is None or order.status.is_terminal:
            return CancelResult(
                success=True,
                order_id=order_id,
                was_already_terminal=True,
            )

        # Fallback: the working-order book is the source of truth on some gateways.
        try:
            open_orders = await self.order_manager.search_open_orders()
        except Exception:  # noqa: BLE001
            open_orders = []
        found = any(
            str(
                o.get("id", o.get("order_id"))
                if isinstance(o, dict)
                else getattr(o, "id", getattr(o, "order_id", None))
            )
            == order_id
            for o in (open_orders or [])
        )
        if not found:
            return CancelResult(
                success=True,
                order_id=order_id,
                was_already_terminal=True,
            )

        return CancelResult(
            success=False,
            order_id=order_id,
            error_message="cancel failed",
        )

    # ------------------------------------------------------------------
    # BrokerAdapter interface: position / order snapshots
    # ------------------------------------------------------------------
    async def get_positions(
        self, account: str, *, trust_empty: bool = False
    ) -> list[types.PositionSnapshot]:
        """Return current broker positions for the account."""
        async with self._lock:
            return await self._get_positions_impl(account, trust_empty=trust_empty)

    async def _get_positions_impl(
        self,
        account: str,
        *,
        trust_empty: bool = False,
    ) -> list[types.PositionSnapshot]:
        """Lock-free implementation of get_positions.

        Always prefers the raw HTTP endpoint first: the SDK Position dataclass
        parser breaks whenever TopstepX adds new fields (e.g. ``contractDisplayName``),
        and when it does it often silently returns an empty list instead of raising.
        The raw endpoint gives us broker-authoritative JSON.
        """
        if self.position_manager is None:
            raise PositionDataUnavailable("PositionManager not configured")

        raw_positions = await self._raw_search_open_positions(account)
        if raw_positions is not None:
            if (
                not raw_positions
                and self._has_recent_entry_fill()
                and not trust_empty
            ):
                self._record_position_parse_error(
                    "raw positions returned [] while recent entry fills recorded"
                )
                raise PositionDataUnavailable(
                    "raw positions returned empty list while recent entry fills recorded"
                )
            self._record_position_read_success()
            if raw_positions:
                self.clear_entry_fill_suspect()
            symbol_map = self._reverse_contract_map()
            return [_position_snapshot_from_sdk(p, account, symbol_map) for p in raw_positions]

        # Fallback: SDK path when raw client is unavailable (e.g. unit tests).
        # Keep retry semantics for SDK-only environments.
        try:
            positions = await self.position_manager.get_all_positions(
                account_id=account
            )
        except TypeError as exc:
            self._record_position_parse_error(
                f"get_all_positions TypeError (likely SDK parse failure): {exc}"
            )
            raise PositionDataUnavailable(
                f"get_all_positions failed to parse broker response: {exc}"
            ) from exc
        except Exception as exc:  # noqa: BLE001
            self._logger.debug(
                "SDK get_all_positions failed: %s; falling back to retry", exc
            )
            positions = None

        if positions is None:
            try:
                positions, _, _ = await self._call_with_retry(
                    "get_all_positions",
                    "*",
                    lambda: self.position_manager.get_all_positions(
                        account_id=account
                    ),
                )
            except TypeError as exc:
                self._record_position_parse_error(
                    f"get_all_positions TypeError (likely SDK parse failure): {exc}"
                )
                raise PositionDataUnavailable(
                    f"get_all_positions failed to parse broker response: {exc}"
                ) from exc
            except Exception as exc:  # noqa: BLE001
                self._logger.debug("Retry SDK get_all_positions failed: %s", exc)
                positions = None

        if positions is None:
            raise PositionDataUnavailable("get_all_positions unavailable")

        if not positions and self._has_recent_entry_fill() and not trust_empty:
            self._record_position_parse_error(
                "get_all_positions returned [] while recent entry fills recorded"
            )
            raise PositionDataUnavailable(
                "get_all_positions returned empty list while recent entry fills recorded"
            )
        self._record_position_read_success()
        if positions:
            self.clear_entry_fill_suspect()
        symbol_map = self._reverse_contract_map()
        return [_position_snapshot_from_sdk(p, account, symbol_map) for p in positions]

    async def get_orders(self, account: str) -> list[types.WorkingOrder]:
        """Return current broker working orders for the account."""
        async with self._lock:
            return await self._get_orders_impl(account)

    async def _get_orders_impl(self, account: str) -> list[types.WorkingOrder]:
        """Lock-free implementation of get_orders."""
        if self.order_manager is None:
            return []

        # Prefer the raw HTTP endpoint: the SDK's Order dataclass parser
        # frequently breaks when TopstepX adds new fields (e.g. trailDistance).
        raw_orders = await self._raw_search_open_orders(account)
        if raw_orders is not None:
            symbol_map = self._reverse_contract_map()
            return [_working_order_from_sdk(o, account, symbol_map) for o in raw_orders]

        # SDK fast path.
        try:
            orders = await self.order_manager.search_open_orders(account_id=account)
            symbol_map = self._reverse_contract_map()
            return [_working_order_from_sdk(o, account, symbol_map) for o in (orders or [])]
        except TypeError:
            pass
        except Exception as exc:  # noqa: BLE001
            self._logger.debug("search_open_orders fast path failed: %s", exc)

        # Fallback: SDK may not accept account_id, so call without it directly.
        try:
            orders = await self.order_manager.search_open_orders()
        except Exception as exc:  # noqa: BLE001
            self._logger.warning("search_open_orders failed: %s", exc)
            return []
        symbol_map = self._reverse_contract_map()
        return [_working_order_from_sdk(o, account, symbol_map) for o in (orders or [])]

    async def _find_order_by_custom_tag(
        self,
        account: str,
        custom_tag: str,
    ) -> types.WorkingOrder | None:
        """Search broker working orders for the given custom_tag.

        This helper is lock-free and is intended to be called from
        ``_place_order_impl`` while the adapter lock is already held.
        """
        orders = await self._get_orders_impl(account)
        for order in orders:
            if order.custom_tag == custom_tag:
                return order
        return None

    # ------------------------------------------------------------------
    # BrokerAdapter interface: close position
    # ------------------------------------------------------------------
    async def close_position(self, account: str, symbol: str) -> CloseResult:
        """Flatten the position for the given account and symbol."""
        async with self._lock:
            return await self._close_position_impl(account, symbol)

    async def _close_position_impl(self, account: str, symbol: str) -> CloseResult:
        """Lock-free implementation of close_position."""
        if self.order_manager is None and self.position_manager is None:
            return CloseResult(
                success=False,
                error_message="OrderManager/PositionManager not configured",
            )

        contract_id = self._resolve_contract_id(symbol)
        account_id = account or self._effective_account_id()
        if not account_id:
            return CloseResult(
                success=False,
                error_message="account_id is required to close a position",
            )

        # Prefer position_manager.close_position_direct when it is a real async
        # method (detected via AsyncMock / coroutine function).  Some tests mock
        # only close_position, so we fall back to that path automatically.
        direct_close = getattr(self.position_manager, "close_position_direct", None)
        use_direct = direct_close is not None and (
            asyncio.iscoroutinefunction(direct_close)
            or isinstance(direct_close, AsyncMock)
        )

        if self.position_manager is not None and use_direct:
            try:
                response, _, _ = await self._call_with_retry(
                    "close_position_direct",
                    contract_id,
                    lambda: self.position_manager.close_position_direct(
                        contract_id,
                        account_id=account_id,
                    ),
                    timeout_seconds=5.0,  # short: don't wait 30s for a hung endpoint
                )
            except asyncio.TimeoutError:
                self._logger.warning(
                    "close_position_direct timed out for %s; falling back",
                    contract_id,
                )
                response = None
            except Exception as exc:  # noqa: BLE001
                self._logger.warning(
                    "close_position_direct failed for %s: %s; falling back",
                    contract_id,
                    exc,
                )
                response = None
            else:
                if isinstance(response, dict) and response.get("success"):
                    return CloseResult(
                        success=True,
                        position_id=str(response.get("orderId"))
                        if response.get("orderId") is not None
                        else None,
                    )
                # errorCode 2 means there is no open position to close.
                if isinstance(response, dict) and response.get("errorCode") == 2:
                    return CloseResult(success=True, closed_qty=0)
                self._logger.warning(
                    "close_position_direct returned non-success for %s: %s; falling back",
                    contract_id,
                    response,
                )

        # Fallback to position_manager.close_position for older SDK mocks.
        if self.position_manager is not None and not use_direct:
            try:
                ok, _, _ = await self._call_with_retry(
                    "close_position",
                    contract_id,
                    lambda: self.position_manager.close_position(account_id, contract_id),
                    timeout_seconds=5.0,
                )
                if ok:
                    return CloseResult(success=True, closed_qty=0)
            except Exception as exc:  # noqa: BLE001
                self._logger.warning(
                    "position_manager.close_position failed for %s: %s", contract_id, exc
                )

        if self.order_manager is None:
            return CloseResult(
                success=False,
                error_message="OrderManager not configured",
            )

        # SDK close via order_manager (position lookup + market order).
        try:
            order_response, _, _ = await self._call_with_retry(
                "close_position",
                contract_id,
                lambda: self.order_manager.close_position(
                    contract_id,
                    method="market",
                    account_id=account_id,
                ),
                timeout_seconds=8.0,
            )
        except asyncio.TimeoutError:
            self._logger.warning(
                "order_manager.close_position timed out for %s; trying raw market order",
                contract_id,
            )
            return await self._close_position_by_raw_market(account_id, contract_id)
        except Exception as exc:  # noqa: BLE001
            return CloseResult(success=False, error_message=str(exc))

        if order_response is None:
            # No open position; treat as already flat.
            return CloseResult(success=True, closed_qty=0)

        result = self._sdk_order_result(order_response, "close_position")
        if result.success:
            return CloseResult(
                success=True,
                position_id=result.order_id,
                closed_qty=0,
            )
        if isinstance(order_response, dict) and order_response.get("errorCode") == 2:
            return CloseResult(success=True, closed_qty=0)
        return CloseResult(
            success=False,
            error_message=result.error_message or "close_position failed",
        )

    async def _close_position_by_raw_market(
        self,
        account_id: str,
        contract_id: str,
    ) -> CloseResult:
        """Place an opposing market order directly via the raw Order/place endpoint.

        This is the final flatten fallback when the SDK close helpers hang or fail.
        It mirrors the fast raw-HTTP path used by ``_place_order_impl``.
        """
        if self.position_manager is None or self.order_manager is None:
            return CloseResult(
                success=False,
                error_message="Cannot place raw market close without SDK managers",
            )

        position = None
        try:
            position, _, _ = await self._call_with_retry(
                "get_position",
                contract_id,
                lambda: self.position_manager.get_position(
                    contract_id,
                    account_id=account_id,
                ),
                timeout_seconds=5.0,
            )
        except Exception as exc:  # noqa: BLE001
            self._logger.warning(
                "Could not fetch position for raw market close %s: %s",
                contract_id,
                exc,
            )

        size = getattr(position, "size", 0)
        try:
            size = int(size)
        except (TypeError, ValueError):
            size = 0
        if position is None or size == 0:
            # No position to close; treat as already flat.
            return CloseResult(success=True, closed_qty=0)

        # LONG (type==1) -> SELL (side==1); SHORT (type==2) -> BUY (side==0)
        position_type = getattr(position, "type", 0)
        try:
            position_type = int(position_type)
        except (TypeError, ValueError):
            position_type = 0
        close_side = 1 if position_type == 1 else 0

        response: Any | None = None
        custom_tag = f"ek-flatten-{uuid.uuid4().hex[:8]}"
        try:
            response = await asyncio.wait_for(
                self._raw_place_order(
                    account_id=account_id,
                    contract_id=contract_id,
                    order_type=2,  # market
                    side=close_side,
                    size=size,
                    limit_price=None,
                    stop_price=None,
                    custom_tag=custom_tag,
                ),
                timeout=10.0,
            )
        except asyncio.TimeoutError:
            self._logger.warning("raw market close timed out for %s", contract_id)
        except Exception as exc:  # noqa: BLE001
            self._logger.warning("raw market close failed for %s: %s", contract_id, exc)

        if response is None:
            # Raw client unavailable or call failed; try SDK place_market_order.
            try:
                response = await asyncio.wait_for(
                    self.order_manager.place_market_order(
                        contract_id,
                        close_side,
                        size,
                        account_id=account_id,
                    ),
                    timeout=10.0,
                )
            except asyncio.TimeoutError:
                return CloseResult(
                    success=False,
                    error_message="place_market_order timed out",
                )
            except Exception as exc:  # noqa: BLE001
                return CloseResult(success=False, error_message=str(exc))

        if response is None:
            return CloseResult(
                success=False,
                error_message="raw market close returned no response",
            )

        result = self._sdk_order_result(response, "close_position_raw_market")
        if result.success:
            return CloseResult(
                success=True,
                position_id=result.order_id,
                closed_qty=0,
            )
        if isinstance(response, dict) and response.get("errorCode") == 2:
            return CloseResult(success=True, closed_qty=0)
        return CloseResult(
            success=False,
            error_message=result.error_message or "raw market close failed",
        )

    # ------------------------------------------------------------------
    # Single-order query helper
    # ------------------------------------------------------------------
    async def _get_order_impl(self, order_id: str) -> types.WorkingOrder | None:
        """Fetch a single order by id and return a normalised WorkingOrder."""
        if self.order_manager is None:
            return None
        if not order_id:
            return None
        coerced_id = self._coerce_order_id(order_id)
        if isinstance(coerced_id, str):
            return None

        if not hasattr(self.order_manager, "get_order_by_id"):
            return None

        try:
            raw, _, _ = await self._call_with_retry(
                "get_order_by_id",
                "*",
                lambda: self.order_manager.get_order_by_id(coerced_id),
            )
        except Exception as exc:  # noqa: BLE001
            self._logger.error("get_order_by_id(%s) failed: %s", order_id, exc)
            return None

        if raw is None:
            return None
        try:
            symbol_map = self._reverse_contract_map()
            return _working_order_from_sdk(raw, "", symbol_map)
        except Exception as exc:  # noqa: BLE001
            self._logger.warning(
                "Failed to parse order %s from SDK response: %s", order_id, exc
            )
            return None

    # ------------------------------------------------------------------
    # OCO pair tracking
    # ------------------------------------------------------------------
    async def place_oco_entry_stops(
        self,
        account_id: str,
        symbol: str,
        size: int,
        buy_stop_price: float,
        sell_stop_price: float,
        *,
        custom_tag: str | None = None,
        tf_name: str | None = None,
    ) -> dict[str, Any]:
        """Place a synthetic OCO pair of entry stop orders."""
        async with self._lock:
            return await self._place_oco_entry_stops_impl(
                account_id,
                symbol,
                size,
                buy_stop_price,
                sell_stop_price,
                custom_tag=custom_tag,
                tf_name=tf_name,
            )

    async def _place_oco_entry_stops_impl(
        self,
        account_id: str,
        symbol: str,
        size: int,
        buy_stop_price: float,
        sell_stop_price: float,
        *,
        custom_tag: str | None = None,
        tf_name: str | None = None,
    ) -> dict[str, Any]:
        """Lock-free implementation of place_oco_entry_stops."""
        errors: list[str] = []
        contract_id = self._resolve_contract_id(symbol)

        await self._ensure_event_handlers_registered()

        nonce = uuid.uuid4().hex[:8]
        base = custom_tag or "OCO"
        base_tag_buy = f"{base}:B:{nonce}"
        base_tag_sell = f"{base}:S:{nonce}"
        buy_intent = OrderIntent(
            intent_id=uuid.uuid4().hex,
            account_id=account_id,
            symbol=symbol,
            side="buy",
            order_type="stop",
            qty=size,
            stop_price=buy_stop_price,
            tags={
                "custom_tag": base_tag_buy,
                "tf_name": tf_name or "",
            },
        )
        buy = await self._place_order_impl(buy_intent)
        if not buy.success:
            errors.append(f"buy stop failed: {buy.error_message}")
            return {
                "success": False,
                "buy_order_id": buy.order_id,
                "sell_order_id": None,
                "error_message": "; ".join(errors),
                "errors": errors,
            }
        buy_id = buy.order_id
        if buy_id is None:
            errors.append("buy stop succeeded but returned no order id")
            return {
                "success": False,
                "buy_order_id": None,
                "sell_order_id": None,
                "error_message": "; ".join(errors),
                "errors": errors,
            }

        sell_intent = OrderIntent(
            intent_id=uuid.uuid4().hex,
            account_id=account_id,
            symbol=symbol,
            side="sell",
            order_type="stop",
            qty=size,
            stop_price=sell_stop_price,
            tags={
                "custom_tag": base_tag_sell,
                "tf_name": tf_name or "",
                "linked_order_id": buy_id,
            },
        )
        sell: OrderResult | None = None
        try:
            sell = await self._place_order_impl(sell_intent)
        except Exception as exc:  # noqa: BLE001
            sell = OrderResult(
                success=False,
                error_message=f"sell stop raised {type(exc).__name__}: {exc}",
            )

        if not sell.success:
            errors.append(f"sell stop failed: {sell.error_message}")
            cancelled = await self._cancel_order_impl(buy_id)
            if cancelled.success:
                return {
                    "success": False,
                    "buy_order_id": None,
                    "sell_order_id": None,
                    "error_message": "; ".join(errors),
                    "errors": errors,
                }
            self.oco_registry.register_pair(
                buy_id, buy_id, symbol=contract_id, account_id=account_id
            )
            return {
                "success": False,
                "buy_order_id": buy_id,
                "sell_order_id": None,
                "orphan_order_id": buy_id,
                "error_message": "; ".join(errors),
                "errors": errors,
            }

        sell_id = sell.order_id
        if sell_id is None:
            errors.append("sell stop succeeded but returned no order id")
            await self._cancel_order_impl(buy_id)
            return {
                "success": False,
                "buy_order_id": buy_id,
                "sell_order_id": None,
                "error_message": "; ".join(errors),
                "errors": errors,
            }

        # Race check: if the buy leg filled while the sell leg was being
        # submitted, the sell leg is an orphan and must be cancelled.
        try:
            buy_order = await self._get_order_impl(buy_id)
        except Exception as exc:  # noqa: BLE001
            self._logger.warning(
                "Could not verify buy leg %s status after sell acceptance: %s",
                buy_id,
                exc,
            )
            buy_order = None
        if buy_order is not None and buy_order.status.is_terminal:
            self._logger.warning(
                "Buy leg %s is already terminal after sell leg accepted; cancelling sell leg %s",
                buy_id,
                sell_id,
            )
            await self._cancel_order_impl(sell_id)
            self.oco_registry.register_pair(
                buy_id, buy_id, symbol=contract_id, account_id=account_id
            )
            return {
                "success": False,
                "buy_order_id": buy_id,
                "sell_order_id": sell_id,
                "error_message": (
                    f"buy leg {buy_id} filled before sell leg was accepted; "
                    f"cancelled sell leg {sell_id}"
                ),
                "errors": [(
                    f"buy leg {buy_id} filled before sell leg was accepted; "
                    f"cancelled sell leg {sell_id}"
                )],
            }

        # Both legs accepted and buy is still live: remember the pair locally.
        self.oco_registry.register_pair(
            buy_id, sell_id, symbol=contract_id, account_id=account_id
        )

        # Attempt broker-level OCO linkage, but do not fail if it does not work.
        if self.order_manager is None:
            return {
                "success": True,
                "buy_order_id": buy_id,
                "sell_order_id": sell_id,
                "error_message": None,
                "errors": errors,
            }
        try:
            link_result = self.order_manager._link_oco_orders(
                int(buy_id), int(sell_id)
            )
            if asyncio.iscoroutine(link_result):
                await link_result
        except Exception as exc:  # noqa: BLE001
            self._logger.warning(
                "_link_oco_orders failed for %s/%s: %s; continuing with local OCO tracking",
                buy_id,
                sell_id,
                exc,
            )

        return {
            "success": True,
            "buy_order_id": buy_id,
            "sell_order_id": sell_id,
            "error_message": None,
            "errors": errors,
        }

    async def cancel_oco_pair_for_fill(self, filled_order_id: int) -> dict[str, Any]:
        """Cancel the surviving leg of a local OCO pair after a fill."""
        async with self._lock:
            return await self._cancel_oco_pair_for_fill_impl(filled_order_id)

    async def _cancel_oco_pair_for_fill_impl(
        self,
        filled_order_id: int,
    ) -> dict[str, Any]:
        """Lock-free implementation of cancel_oco_pair_for_fill."""
        if not isinstance(filled_order_id, int) or filled_order_id <= 0:
            return {
                "total": 0,
                "cancelled": [],
                "failed": [],
                "errors": [f"invalid filled_order_id {filled_order_id!r}"],
            }
        str_id = str(filled_order_id)
        survivor_id = self.oco_registry.sibling(str_id)
        if survivor_id is None:
            self._logger.debug(
                "No local OCO pair for filled order %s; already resolved by event handler",
                filled_order_id,
            )
            return {
                "total": 0,
                "cancelled": [],
                "failed": [],
                "errors": [f"no local OCO pair for {filled_order_id}"],
            }

        ok = await self._cancel_order_impl(survivor_id)

        try:
            survivor = await self._get_order_impl(survivor_id)
        except Exception:  # noqa: BLE001
            survivor = None

        if survivor is not None and survivor.status.is_terminal:
            if survivor.status is types.OrderStatus.FILLED:
                symbol = self.oco_registry.symbol(str_id)
                account_id = self.oco_registry.account_id(str_id)
                self._logger.error(
                    "OCO double fill detected for %s/%s on %s; flattening position",
                    filled_order_id,
                    survivor_id,
                    symbol,
                )
                if symbol and account_id:
                    await self._close_position_impl(account_id, symbol)
            self.oco_registry.remove(str_id)
            return {
                "total": 1,
                "cancelled": [survivor_id],
                "failed": [],
                "errors": [],
            }

        if ok.success:
            self.oco_registry.remove(str_id)
            return {
                "total": 1,
                "cancelled": [survivor_id],
                "failed": [],
                "errors": [],
            }

        return {
            "total": 1,
            "cancelled": [],
            "failed": [survivor_id],
            "errors": [f"cancel {survivor_id} failed"],
        }

    # ------------------------------------------------------------------
    # Event stream
    # ------------------------------------------------------------------
    async def on_event(self) -> AsyncGenerator[events.BrokerEvent, None]:
        """Yield broker events converted from the SDK EventBus."""
        await self._ensure_event_handlers_registered()
        while True:
            event = await self._event_queue.get()
            yield event

    async def _ensure_event_handlers_registered(self) -> None:
        """Lazily register EventBus handlers for OCO and event streaming.

        The SDK's ``EventBus`` validates event types against its own enum, so we
        map kernel event names to the SDK enum values and skip any event names
        the SDK does not recognise.
        """
        if self._event_handlers_registered:
            return
        if self._event_bus is None:
            return
        if not hasattr(self._event_bus, "on"):
            self._logger.debug("event_bus does not support .on(); skipping handlers")
            return

        # Map kernel event names to SDK EventType values.  The SDK enum is the
        # source of truth for what can be registered.
        sdk_event_types: list[Any] = []
        if SdkEventType is not None:
            name_to_sdk = {et.value: et for et in SdkEventType}
            for local_type in (
                EventType.ORDER_FILLED,
                EventType.ORDER_CANCELLED,
                EventType.ORDER_PARTIAL_FILL,
                EventType.ORDER_MODIFIED,
                EventType.ORDER_REJECTED,
                EventType.ORDER_PLACED,
                EventType.POSITION_OPENED,
                EventType.POSITION_CLOSED,
                EventType.POSITION_UPDATED,
            ):
                sdk_type = name_to_sdk.get(local_type.value)
                if sdk_type is not None:
                    sdk_event_types.append(sdk_type)
                else:
                    self._logger.debug(
                        "SDK EventBus does not support '%s'; skipping registration",
                        local_type.value,
                    )
        else:
            # No SDK available (unit-test stubs); register with local types.
            sdk_event_types = [
                EventType.ORDER_FILLED,
                EventType.ORDER_CANCELLED,
                EventType.ORDER_PARTIAL_FILL,
                EventType.ORDER_MODIFIED,
                EventType.ORDER_REJECTED,
                EventType.ORDER_PLACED,
                EventType.POSITION_OPENED,
                EventType.POSITION_CLOSED,
                EventType.POSITION_UPDATED,
            ]

        try:
            for event_type in sdk_event_types:
                reg_result = self._event_bus.on(event_type, self._on_sdk_event)
                if asyncio.iscoroutine(reg_result):
                    await reg_result
            self._event_handlers_registered = True
            self._logger.debug("Registered ProjectX event handlers")
        except Exception as exc:  # pragma: no cover - defensive
            self._logger.warning("Failed to register ProjectX event handlers: %s", exc)

    async def _on_sdk_event(self, event: Any) -> None:
        """Handle an SDK event: cancel OCO survivors and queue kernel events."""
        event_type: Any = None
        event_data: dict[str, Any] = {}
        try:
            try:
                event_type = event.type if hasattr(event, "type") else None
                event_data = event.data if hasattr(event, "data") else event
                if not isinstance(event_data, dict):
                    event_data = (
                        vars(event_data) if hasattr(event_data, "__dict__") else {}
                    )
            except Exception as exc:  # noqa: BLE001
                self._logger.warning("ProjectX event unpack failed: %s", exc)
                return

            event_type_name = (
                event_type.name if isinstance(event_type, Enum) else str(event_type)
            )
            data_keys = (
                list(event_data.keys())
                if isinstance(event_data, dict)
                else type(event_data).__name__
            )
            self._logger.info(
                "ProjectX event received: %s data_keys=%s",
                event_type_name,
                data_keys,
            )

            # Convert to kernel BrokerEvent and enqueue FIRST so the kernel is
            # never starved while an adapter lock is held by a slow broker call.
            try:
                kernel_event = self._convert_sdk_event(event_type, event_data)
                if kernel_event is not None:
                    self._logger.info(
                        "ProjectX event converted: %s -> %s",
                        event_type_name,
                        type(kernel_event).__name__,
                    )
                    await self._event_queue.put(kernel_event)
                else:
                    self._logger.info(
                        "ProjectX event unmapped: %s", event_type_name
                    )
            except Exception as exc:  # noqa: BLE001
                self._logger.warning(
                    "ProjectX event conversion failed for %s: %s", event_type, exc
                )

            # OCO survivor cancellation.  Keep this after queuing so event latency
            # does not depend on the adapter lock.
            try:
                order_id = self._extract_event_order_id(event)
                if order_id is not None:
                    async with self._lock:
                        await self._handle_oco_event(
                            str(order_id), event_data, event_type
                        )
            except Exception as exc:  # noqa: BLE001
                self._logger.warning(
                    "ProjectX OCO handling failed for event %s: %s", event_type, exc
                )
        except Exception as exc:  # noqa: BLE001
            self._logger.warning("Unhandled error in ProjectX event handler: %s", exc)

    async def _handle_oco_event(
        self,
        order_id: str,
        event_data: dict[str, Any],
        event_type: Any,
    ) -> None:
        """Cancel the surviving OCO leg when one leg fills or cancels."""
        event_type_name = (
            event_type.name if isinstance(event_type, Enum) else str(event_type)
        ).upper()
        if event_type_name not in _OCO_RESOLVE_EVENT_NAMES:
            return

        sibling_id = self.oco_registry.sibling(order_id)
        if sibling_id is None:
            return
        if sibling_id == order_id:
            self._logger.warning(
                "OCO orphan leg %s triggered event; clearing self-sibling tracking",
                order_id,
            )
            self.oco_registry.remove(order_id)
            return

        self._logger.info(
            "OCO leg %s triggered event; cancelling surviving sibling %s",
            order_id,
            sibling_id,
        )
        ok = await self._cancel_order_impl(sibling_id)

        try:
            sibling = await self._get_order_impl(sibling_id)
        except Exception:  # noqa: BLE001
            sibling = None
        if sibling is not None and sibling.status.is_terminal:
            if sibling.status is types.OrderStatus.FILLED:
                symbol = self.oco_registry.symbol(order_id)
                account_id = self.oco_registry.account_id(order_id)
                self._logger.error(
                    "OCO double fill detected for %s/%s on %s; flattening position",
                    order_id,
                    sibling_id,
                    symbol,
                )
                if symbol and account_id:
                    await self._close_position_impl(account_id, symbol)
            self.oco_registry.remove(order_id)
            return

        if ok.success:
            self.oco_registry.remove(order_id)

    @staticmethod
    def _extract_event_order_id(event: Any) -> str | int | None:
        """Best-effort extraction of an order id from an EventBus event."""
        try:
            event_data = event.data if hasattr(event, "data") else event
            if not isinstance(event_data, dict):
                event_data = vars(event_data) if hasattr(event_data, "__dict__") else {}
            if not event_data:
                return None
            event_order_id = event_data.get("order_id")
            if event_order_id is not None:
                if isinstance(event_order_id, str) and not event_order_id.isdigit():
                    return event_order_id
                try:
                    return int(event_order_id)
                except (ValueError, TypeError):
                    return event_order_id if isinstance(event_order_id, str) else None
            if "order" in event_data:
                order_obj = event_data.get("order")
                if order_obj is not None:
                    if hasattr(order_obj, "id"):
                        oid = order_obj.id
                        if isinstance(oid, str) and not oid.isdigit():
                            return oid
                        try:
                            return int(oid)
                        except (ValueError, TypeError):
                            return oid if isinstance(oid, str) else None
                    elif isinstance(order_obj, dict) and "id" in order_obj:
                        oid = order_obj["id"]
                        if isinstance(oid, str) and not oid.isdigit():
                            return oid
                        try:
                            return int(oid)
                        except (ValueError, TypeError):
                            return oid if isinstance(oid, str) else None
            for field_name in ("id", "orderId", "orderID"):
                field_value = event_data.get(field_name)
                if field_value is not None:
                    if isinstance(field_value, str) and not field_value.isdigit():
                        return field_value
                    try:
                        return int(field_value)
                    except (ValueError, TypeError):
                        return field_value if isinstance(field_value, str) else None
            return None
        except Exception:  # noqa: BLE001
            return None

    def _event_account_id(self, event_data: dict[str, Any]) -> str:
        """Best-effort account id extraction from an SDK event."""
        for key in ("account_id", "accountId"):
            value = event_data.get(key)
            if value is not None:
                return str(value)
        effective = self._effective_account_id()
        if effective is not None:
            return effective
        # Default used by event-stream tests when no account is configured.
        return "acct-1"

    def _convert_sdk_event(
        self,
        event_type: Any,
        event_data: dict[str, Any],
    ) -> events.BrokerEvent | None:
        """Convert an SDK event to a kernel BrokerEvent subclass."""
        event_type_name = (
            event_type.name if isinstance(event_type, Enum) else str(event_type)
        ).upper()
        account_id = self._event_account_id(event_data)
        order_data_for_symbol = event_data.get("order")
        if order_data_for_symbol is not None and not isinstance(order_data_for_symbol, dict):
            order_data_for_symbol = (
                vars(order_data_for_symbol)
                if hasattr(order_data_for_symbol, "__dict__")
                else None
            )
        symbol = str(
            event_data.get("symbol")
            or event_data.get("contractId")
            or (order_data_for_symbol or {}).get("contractId")
            or (order_data_for_symbol or {}).get("symbol")
            or ""
        )

        if event_type_name in ("ORDER_ACKED", "ORDER_SUBMITTED", "ORDER_PLACED"):
            order_id = self._extract_event_order_id(event_data)
            return events.OrderAcked(
                broker_name="projectx",
                account_id=account_id,
                symbol=symbol,
                broker_order_id=str(order_id) if order_id is not None else "",
                client_order_id=str(event_data.get("client_order_id", "")),
                side=str(event_data.get("side", "")),
                order_type=str(event_data.get("order_type", "")),
                qty=int(event_data.get("qty", 0)),
            )

        if event_type_name in ("ORDER_FILLED", "ORDER_PARTIAL_FILL"):
            order_data = event_data.get("order") or event_data
            if not isinstance(order_data, dict):
                order_data = vars(order_data) if hasattr(order_data, "__dict__") else event_data
            order_id = self._extract_event_order_id(event_data)
            # The SDK fill event payload nests the actual fill fields inside the
            # Order object (``fillVolume`` / ``size`` / ``filledPrice``); the top-
            # level event dict only carries ``order``, ``order_id`` and status.
            fill_qty = int(
                order_data.get("fillVolume")
                or order_data.get("filledSize")
                or order_data.get("size")
                or event_data.get("fill_qty")
                or event_data.get("filledSize")
                or event_data.get("fillVolume")
                or event_data.get("size")
                or 0
            )
            fill_price = _to_float_or_none(
                order_data.get("filledPrice")
                or order_data.get("fill_price")
                or order_data.get("price")
                or event_data.get("fill_price")
                or event_data.get("filledPrice")
                or event_data.get("price")
            ) or 0.0
            remaining_qty = int(
                order_data.get("remainingSize")
                or order_data.get("remaining_size")
                or event_data.get("remaining_qty")
                or 0
            )
            side = _sdk_side_to_internal(order_data.get("side"))
            return events.OrderFilled(
                broker_name="projectx",
                account_id=account_id,
                symbol=symbol,
                broker_order_id=str(order_id) if order_id is not None else "",
                fill_id=str(event_data.get("fill_id", uuid.uuid4().hex)),
                side=side.value,
                fill_qty=fill_qty,
                fill_price=fill_price,
                remaining_qty=remaining_qty,
                commission=_to_float_or_none(event_data.get("commission")) or 0.0,
                fees=_to_float_or_none(event_data.get("fees")) or 0.0,
                liquidity=str(event_data.get("liquidity", "")),
                custom_tag=str(order_data.get("customTag") or ""),
            )

        if event_type_name == "ORDER_CANCELLED":
            order_id = self._extract_event_order_id(event_data)
            return events.OrderCancelled(
                broker_name="projectx",
                account_id=account_id,
                symbol=symbol,
                broker_order_id=str(order_id) if order_id is not None else "",
                client_order_id=str(event_data.get("client_order_id", "")),
                reason=str(event_data.get("reason") or event_data.get("errorMessage") or ""),
                cancelled_by=str(event_data.get("cancelled_by", "")),
            )

        if event_type_name in ("ORDER_MODIFIED", "ORDER_STATUS_UPDATED"):
            order_id = self._extract_event_order_id(event_data)
            order_data = event_data.get("order") or event_data
            if not isinstance(order_data, dict):
                order_data = vars(order_data) if hasattr(order_data, "__dict__") else event_data
            return events.OrderStatusUpdated(
                broker_name="projectx",
                account_id=account_id,
                symbol=symbol,
                broker_order_id=str(order_id) if order_id is not None else "",
                client_order_id=str(event_data.get("client_order_id", "")),
                status=str(order_data.get("status") or ""),
                filled_qty=int(order_data.get("fillVolume") or 0),
                remaining_qty=int(order_data.get("remainingSize") or 0),
                limit_price=_to_float_or_none(order_data.get("limitPrice")),
                stop_price=_to_float_or_none(order_data.get("stopPrice")),
            )

        if event_type_name == "ORDER_REJECTED":
            order_id = self._extract_event_order_id(event_data)
            return events.OrderRejected(
                broker_name="projectx",
                account_id=account_id,
                symbol=symbol,
                order_id=str(order_id) if order_id is not None else None,
                broker_order_id=str(order_id) if order_id is not None else None,
                client_intent_id=str(event_data.get("client_intent_id", "")),
                reason=str(event_data.get("reason") or event_data.get("errorMessage") or ""),
                reject_code=str(event_data.get("reject_code") or event_data.get("errorCode", "")),
                side=str(event_data.get("side", "")),
                order_type=str(event_data.get("order_type", "")),
                qty=int(event_data.get("qty", 0)),
            )

        if event_type_name in ("POSITION_UPDATED", "POSITION_OPENED", "POSITION_CLOSED"):
            position_data = event_data.get("position") or event_data
            if not isinstance(position_data, dict):
                position_data = (
                    vars(position_data)
                    if hasattr(position_data, "__dict__")
                    else event_data
                )
            return events.PositionSnapshotReceived(
                broker_name="projectx",
                account_id=account_id,
                symbol=symbol,
                position=position_data,
                snapshot=position_data,
            )

        if event_type_name == "ACCOUNT_UPDATED":
            account_data = event_data.get("account") or event_data
            if not isinstance(account_data, dict):
                account_data = (
                    vars(account_data) if hasattr(account_data, "__dict__") else event_data
                )
            return events.AccountSnapshotReceived(
                broker_name="projectx",
                account_id=account_id,
                symbol=symbol,
                account=account_data,
                snapshot=account_data,
            )

        if event_type_name == "CONNECTION_LOST":
            return events.ConnectionLost(
                broker_name="projectx",
                account_id=account_id,
                symbol=symbol,
                reason=str(event_data.get("reason", "")),
                recoverable=bool(event_data.get("recoverable", True)),
                will_reconnect=bool(event_data.get("will_reconnect", True)),
            )

        return None


__all__ = [
    "EventType",
    "ProjectXAdapter",
    "ProjectXAdapterError",
    "PositionDataUnavailable",
    "_is_transient",
]
