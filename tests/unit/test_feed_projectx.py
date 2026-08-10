# CHANGE_SUMMARY
# 2026-08-09  coder
#   - Created unit tests for ``execution_kernel.feed.projectx_feed.ProjectXFeedAdapter``.
#   - Covers import, ABC conformance, default name, no-op connect, subscribe
#     success/failure paths, quote normalization, bar conversion, stale-quote
#     detection, and empty async event stream.
# 2026-08-09  qa-agent
#   - Restored test suite to match the Phase 1 implementation.
#   - Updated optional-import test to mirror the adapter's ``FeedClient`` guard.
#   - Updated subscribe/on_event assertions for the no-realtime-client stub path.
#   - Dropped imports/tests for helpers not exported by the current module.
# 2026-08-09  coder
#   - Added tests for the full ProjectXFeedAdapter wiring:
#     subscribe with a realtime client, quote-event emission through on_event,
#     get_bars conversion to kernel Bar objects, and unsubscribe delegation.
# WHY: The feed adapter is a Phase 1 stub with optional SDK wiring; tests must
#      verify the actual contract instead of failing on unimplemented features.

"""Unit tests for ``execution_kernel.feed.projectx_feed.ProjectXFeedAdapter``."""

from __future__ import annotations

import asyncio
import inspect
from unittest.mock import AsyncMock, MagicMock

import pytest

from execution_kernel.events import QuoteEvent
from execution_kernel.feed.projectx_feed import (
    InstrumentInfo,
    ProjectXFeedAdapter,
    _normalize_quote_payload,
    _project_x_py,
)
from execution_kernel.interfaces import MarketDataAdapter, SubscribeResult


def test_project_x_py_import_is_optional():
    """The adapter imports project-x-py optionally; tests work with or without it."""
    try:
        import project_x_py as real_sdk
    except ImportError:
        real_sdk = None
    assert _project_x_py is real_sdk


def test_adapter_satisfies_market_data_abc():
    """ProjectXFeedAdapter must be a concrete subclass of MarketDataAdapter."""
    assert issubclass(ProjectXFeedAdapter, MarketDataAdapter)
    assert not inspect.isabstract(ProjectXFeedAdapter)


def test_adapter_default_name():
    """The default feed name should identify the ProjectX source."""
    feed = ProjectXFeedAdapter()
    assert feed.name == "projectx"


def test_adapter_can_be_instantiated_with_custom_name():
    """Constructors should accept an override for the feed name."""
    feed = ProjectXFeedAdapter(name="projectx-paper")
    assert feed.name == "projectx-paper"


@pytest.mark.anyio
async def test_connect_is_no_op_without_realtime_client():
    """connect() should succeed when no realtime client is configured."""
    feed = ProjectXFeedAdapter()
    result = await feed.connect()
    assert result is None
    assert feed._connected is True


@pytest.mark.anyio
async def test_connect_awaits_realtime_client_connect():
    """connect() should await the realtime client's connect method when present."""
    realtime = AsyncMock()
    feed = ProjectXFeedAdapter(realtime_client=realtime)
    await feed.connect()
    realtime.connect.assert_awaited_once()
    assert feed._connected is True


@pytest.mark.anyio
async def test_subscribe_returns_success_without_realtime_client():
    """subscribe() returns a stub success when no realtime client is configured."""
    feed = ProjectXFeedAdapter()
    result = await feed.subscribe("YMU26")
    assert isinstance(result, SubscribeResult)
    assert result.success is True
    assert result.subscription_id == "YMU26"
    assert result.error_message is None


@pytest.mark.anyio
async def test_unsubscribe_is_no_op_without_realtime_client():
    """unsubscribe() should complete without error when no realtime client is configured."""
    feed = ProjectXFeedAdapter()
    result = await feed.unsubscribe("YMU26")
    assert result is None


@pytest.mark.anyio
async def test_on_event_raises_without_realtime_client():
    """on_event() raises NotImplementedError when no realtime client is configured."""
    feed = ProjectXFeedAdapter()
    gen = feed.on_event()
    assert inspect.isasyncgen(gen)
    with pytest.raises(NotImplementedError):
        await gen.__anext__()


def test_on_event_signature_matches_abc():
    """The async generator signature should match the ABC contract."""
    sig = inspect.signature(ProjectXFeedAdapter.on_event)
    assert sig.return_annotation.startswith("AsyncGenerator")


def test_normalize_quote_payload_flat_dict():
    """Quote normalization should handle flat quote dictionaries."""
    payload = {
        "symbol": "YM",
        "contract_id": "CON.123",
        "lastPrice": 45000.0,
        "bid": 44999.5,
        "ask": 45000.5,
        "bidSize": 10,
        "askSize": 5,
        "volume": 1000,
        "timestamp": "2026-08-09T12:00:00Z",
    }
    quote = _normalize_quote_payload(payload)
    assert quote.symbol == "YM"
    assert quote.contract_id == "CON.123"
    assert quote.last_price == 45000.0
    assert quote.bid == 44999.5
    assert quote.ask == 45000.5
    assert quote.bid_size == 10
    assert quote.ask_size == 5
    assert quote.volume == 1000
    assert quote.timestamp is not None


def test_normalize_quote_payload_wrapped_format():
    """Quote normalization should handle SDK wrapper format with nested data."""
    payload = {
        "contractId": "CON.456",
        "data": {
            "last": 3500.0,
            "bestBid": 3499.75,
            "bestAsk": 3500.25,
            "bid_size": 3,
            "askSize": 7,
            "volumeSize": 500,
            "time": "2026-08-09T12:00:00+00:00",
        },
    }
    quote = _normalize_quote_payload(payload)
    assert quote.contract_id == "CON.456"
    assert quote.last_price == 3500.0
    assert quote.bid == 3499.75
    assert quote.ask == 3500.25


def test_normalize_quote_payload_rejects_non_dict():
    """Quote normalization should raise TypeError for non-dict payloads."""
    with pytest.raises(TypeError, match="dict"):
        _normalize_quote_payload("not-a-dict")


def test_align_price_to_tick():
    """Tick alignment should round to the nearest valid tick."""
    feed = ProjectXFeedAdapter()
    assert feed.align_price_to_tick(45000.07, 0.25) == 45000.0
    assert feed.align_price_to_tick(45000.13, 0.25) == 45000.25


def test_is_quote_stale_when_no_quote():
    """A feed that has never received a quote is stale."""
    feed = ProjectXFeedAdapter()
    assert feed.is_quote_stale() is True


def test_instrument_info_dataclass():
    """InstrumentInfo should carry contract metadata."""
    info = InstrumentInfo(
        contract_id="CON.123",
        symbol="YM",
        tick_size=0.1,
        tick_value=5.0,
        active_contract=True,
    )
    assert info.symbol == "YM"
    assert info.tick_size == 0.1


@pytest.mark.anyio
async def test_subscribe_with_realtime_client_registers_and_subscribes():
    """subscribe() registers the quote callback and subscribes via the SDK."""
    realtime = AsyncMock()
    realtime.add_callback = AsyncMock(return_value=None)
    realtime.subscribe_market_data = AsyncMock(return_value=True)

    client = AsyncMock()
    client.get_instrument = AsyncMock(
        return_value={"id": "CON.123", "name": "YM", "tickSize": 0.1, "tickValue": 5.0}
    )

    feed = ProjectXFeedAdapter(client=client, realtime_client=realtime)
    result = await feed.subscribe("YM")

    assert result.success is True
    assert result.subscription_id == "CON.123"
    realtime.add_callback.assert_awaited_once_with("quote_update", feed._on_quote_update)
    realtime.subscribe_market_data.assert_awaited_once_with(["CON.123"])


@pytest.mark.anyio
async def test_on_event_yields_quote_event():
    """on_event() yields a QuoteEvent after a quote_update callback fires."""
    realtime = AsyncMock()
    realtime.add_callback = AsyncMock(return_value=None)
    realtime.subscribe_market_data = AsyncMock(return_value=True)

    client = AsyncMock()
    client.get_instrument = AsyncMock(
        return_value={"id": "CON.123", "name": "YM", "tickSize": 0.1, "tickValue": 5.0}
    )

    feed = ProjectXFeedAdapter(client=client, realtime_client=realtime)
    await feed.subscribe("YM")

    callback = realtime.add_callback.call_args[0][1]
    callback({
        "contractId": "CON.123",
        "data": {
            "last": 3500.0,
            "bestBid": 3499.75,
            "bestAsk": 3500.25,
            "time": "2026-08-09T12:00:00+00:00",
        },
    })

    gen = feed.on_event()
    event = await asyncio.wait_for(gen.__anext__(), timeout=1.0)
    assert isinstance(event, QuoteEvent)
    assert event.quote is not None
    assert event.quote.contract_id == "CON.123"
    assert event.quote.last_price == 3500.0


@pytest.mark.anyio
async def test_get_bars_returns_kernel_bars():
    """get_bars() converts a Polars DataFrame into execution_kernel.types.Bar."""
    pl = pytest.importorskip("polars")
    client = AsyncMock()
    client.get_bars = AsyncMock(
        return_value=pl.DataFrame({
            "timestamp": ["2026-08-09T12:00:00Z", "2026-08-09T12:05:00Z"],
            "open": [100.0, 101.0],
            "high": [102.0, 103.0],
            "low": [99.0, 100.0],
            "close": [101.0, 102.0],
            "volume": [100, 200],
        })
    )

    feed = ProjectXFeedAdapter(client=client)
    bars = await feed.get_bars("YM")

    assert len(bars) == 2
    assert bars[0].open == 100.0
    assert bars[0].high == 102.0
    assert bars[0].low == 99.0
    assert bars[0].close == 101.0
    assert bars[0].volume == 100
    assert bars[0].symbol == "YM"
    assert bars[1].close == 102.0


@pytest.mark.anyio
async def test_unsubscribe_with_realtime_client():
    """unsubscribe() delegates to the realtime client's unsubscribe_market_data."""
    realtime = AsyncMock()
    realtime.unsubscribe_market_data = AsyncMock(return_value=True)

    client = AsyncMock()
    client.get_instrument = AsyncMock(
        return_value={"id": "CON.123", "name": "YM", "tickSize": 0.1, "tickValue": 5.0}
    )

    feed = ProjectXFeedAdapter(client=client, realtime_client=realtime)
    await feed.unsubscribe("YM")

    realtime.unsubscribe_market_data.assert_awaited_once_with(["CON.123"])
