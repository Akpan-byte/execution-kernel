# CHANGE_SUMMARY
# 2026-08-09  coder (Phase 1 extraction-kernel swarm)
#   - Created v5_extraction_guide.md from a full read of
#     /config/projects/trading/live-bots/v5/order_executor.py (2790 lines) and
#     /config/projects/trading/live-bots/v5/market_feed.py (545 lines).
#   - Mapped legacy v5 executor behaviour to the new execution_kernel modules
#     with line-number references.
# WHY: Phase 1 needs a single canonical guide so the build swarm can port the
#      hardened ProjectX/TopstepX logic into broker/projectx.py,
#      feed/projectx_feed.py, and the lifecycle modules without re-reading the
#      entire legacy file each time.

# v5 → Execution Kernel Extraction Guide

This guide maps the hardened logic in the legacy v5 executor into the new
broker-agnostic `execution_kernel`.  Use it as the canonical reference while
implementing `broker/projectx.py`, `feed/projectx_feed.py`, and the lifecycle
modules.

## Source files

- Legacy v5 executor: `/config/projects/trading/live-bots/v5/order_executor.py`
- Legacy v5 feed: `/config/projects/trading/live-bots/v5/market_feed.py`
- Target adapter: `/config/projects/trading/live-bots/execution_kernel/src/execution_kernel/broker/projectx.py`
- Target feed: `/config/projects/trading/live-bots/execution_kernel/src/execution_kernel/feed/projectx_feed.py`
- Target interfaces: `/config/projects/trading/live-bots/execution_kernel/src/execution_kernel/interfaces.py`
- Target types: `/config/projects/trading/live-bots/execution_kernel/src/execution_kernel/types.py`
- Target events: `/config/projects/trading/live-bots/execution_kernel/src/execution_kernel/events.py`

---

## 1. Retry logic

### What v5 does

The legacy executor wraps every broker RPC in `_call_with_retry`:

- `_call_with_retry` — `v5/order_executor.py:613-683`
- Transient exception tuple (`asyncio.TimeoutError`, `ConnectionError`, `OSError`,
  plus optional `httpx` network/protocol errors) — `v5/order_executor.py:294-309`
- Per-attempt `timeout_seconds` (default 30 s) — `v5/order_executor.py:619`
- Exponential backoff: `backoff_base * 2^(attempt-1)` — `v5/order_executor.py:670-671`
- Constructor knobs `max_retries` / `backoff_base` — `v5/order_executor.py:361-362`
- Special fast path for connection resets in `_get_order_by_id`: 3 immediate
  retries before normal backoff, 8 s timeout, 4 retries —
  `v5/order_executor.py:2582-2627`

`log_response=False` lets internal calls (e.g. `search_open_orders` inside
`cancel_all_for_strategy`) avoid orphan audit records —
`v5/order_executor.py:2081-2089` and `v5/order_executor.py:629-630`.

### Where it goes in the kernel

- Implement a private retry helper inside `broker/projectx.py` (or a shared
  `broker/_retry.py` utility) and use it for every SDK call.
- Keep the same transient list and timeout defaults so paper/parity tests behave
  the same.
- Preserve the connection-reset fast path for `get_order_by_id`; fill detection
  is latency-sensitive.
- `BrokerAdapter` methods (`place_order`, `modify_order`, `cancel_order`,
  `get_positions`, `get_orders`, `close_position`) return result dataclasses;
  they should never raise on transient failures after retries are exhausted,
  only return `success=False`.

---

## 2. Idempotency

### What v5 does

- Every placement helper auto-generates a UUID idempotency key reused across
  retries: `place_market` (`v5/order_executor.py:869`), `place_limit`
  (`v5/order_executor.py:960`), `place_stop` (`v5/order_executor.py:1043`).
- `_call_place_order` deletes the key because the installed ProjectX SDK rejects
  it (`v5/order_executor.py:819-849`), so duplicate protection has to live at
  the caller/strategy layer.
- OCO entry-stop legs each get their own key (`v5/order_executor.py:1371` and
  `:1400`).

### Where it goes in the kernel

- `execution_kernel.interfaces.OrderIntent` already has `idempotency_key`
  (`interfaces.py:43`).
- `execution_kernel.types.OrderIntent` has `intent_id` (`types.py:288`).
- `broker/projectx.py` should map `intent.idempotency_key` to the SDK call and
  reuse it across retries.
- The kernel must keep an `intent_id → broker_order_id` map (journal or order
  manager) so duplicate intents are rejected before the adapter is called.
- OCO legs carry `linked_order_id` (`types.py:298`).  When the SDK supports
  broker-native OCO linkage, pass it; otherwise the OCO registry handles the
  survivor locally.

---

## 3. Audit logging

### What v5 does

- `_audit` writes JSONL atomically: read existing file, append, write temp,
  `os.replace` — `v5/order_executor.py:534-571`.
- `_log_request` and `_log_response` build payloads and mirror them to the audit
  log — `v5/order_executor.py:573-611`.
- Every public operation emits a paired request/response record, including
  duration and errors.
- `log_response=False` suppresses internal sub-call response records
  (`v5/order_executor.py:152`, `v5/order_executor.py:2088`).

### Where it goes in the kernel

- Use `execution_kernel.logging.audit` (already stubbed) as the sink.
- The adapter should emit structured records (`{"kind": "request", ...}` and
  `{"kind": "response", ...}`) rather than write files directly.
- Preserve: `operation`, `contract_id`, `duration_ms`, `response`, `error`.
- Keep the `log_response` toggle so bulk internal operations (e.g. scanning open
  orders during a mass cancel) do not spam the log.

---

## 4. Position-suspect window

### What v5 does

After the 2026-07-16 cascade, the executor treats empty position reads as
suspect for a configurable window after an entry fill:

- `POSITION_SUSPECT_WINDOW_SECONDS = 60.0` — `v5/order_executor.py:315`
- `_recent_entry_fill_at` attribute — `v5/order_executor.py:397`
- `record_entry_fill` — `v5/order_executor.py:509-521`
- `_has_recent_entry_fill` — `v5/order_executor.py:479-484`
- `is_position_suspect_window_active` — `v5/order_executor.py:486-493`
- `clear_entry_fill_suspect` — `v5/order_executor.py:495-507`
- Fast-path speed check (`<10 ms` empty response is suspicious) —
  `v5/order_executor.py:524-532`
- `get_open_position_impl` falls back to retry-wrapped `get_position` when the
  fast path is empty and the window is active — `v5/order_executor.py:2396-2416`
- `get_all_positions` raises `PositionDataUnavailable` when it sees `[]` while
  the window is active — `v5/order_executor.py:2496-2502`
- A non-empty broker position poll clears the window early —
  `v5/order_executor.py:2506-2507` and `v5/order_executor.py:2387-2388`

### Where it goes in the kernel

- Move the suspect-window state into `lifecycle/reconciler.py` (or
  `lifecycle/position_manager.py`), not the adapter.
- On every `FillEvent`/`OrderFilled` event from the adapter, the kernel records
  the entry-fill timestamp.
- The reconciler queries broker positions and, if the window is active and the
  snapshot is empty, emits `PositionDataUnavailable`/a kernel event instead of
  trusting "flat".
- Clear the window only when a non-empty broker position snapshot arrives.
- Keep the fast-path suspicious-speed heuristic; it catches SDK parse failures
  that return empty lists instantly.

---

## 5. OCO tracking

### What v5 does

v5 builds synthetic OCO pairs because the SDK does not guarantee true
exchange-level OCO:

- Local state: `_oco_pairs`, `_oco_siblings`, `_oco_contracts` —
  `v5/order_executor.py:384-390`
- Placement (`place_oco_entry_stops`): submit buy leg, wait for acceptance,
  submit sell leg with `linked_order_id=buy.order_id`, cancel buy if sell fails,
  check for buy fill race, attempt `_link_oco_orders` defensively —
  `v5/order_executor.py:1353-1546`
- Survivor cancel on fill/cancel (`cancel_oco_pair_for_fill`) —
  `v5/order_executor.py:1588-1699`
- EventBus handler `_on_oco_event` cancels the sibling on
  `ORDER_FILLED`/`ORDER_CANCELLED`/`ORDER_PARTIAL_FILL` —
  `v5/order_executor.py:1729-1803`
- Double-fill detection: if the survivor is already filled, flatten the
  position — `v5/order_executor.py:1636-1647` and `v5/order_executor.py:1768-1778`
- Orphan/self-sibling handling and cleanup — `v5/order_executor.py:1744-1752`
- Restore tracking after restart (`load_oco_pairs_from_order_to_tf`) —
  `v5/order_executor.py:1859-1891`
- Clear all local OCO state (`clear_oco_pairs`) — `v5/order_executor.py:1849-1857`
- Event order-id extraction helper — `v5/order_executor.py:1805-1840`

### Where it goes in the kernel

- `lifecycle/oco_registry.py` stores `order_id → sibling_id` and
  `order_id → contract_id` maps.
- `lifecycle/order_manager.py` owns placement and survivor-cancel logic.
- `broker/projectx.py` emits normalized `BrokerEvent`s (`OrderFilled`,
  `OrderCancelled`, `OrderStatusUpdated`); the kernel routes them to the OCO
  registry, which then commands the adapter to cancel the survivor.
- Keep the double-fill flatten fallback inside the adapter close path because it
  is latency-critical, but emit a kernel event so state can be reconciled.
- Preserve restart restoration: the kernel journal should be able to rebuild OCO
  pairs from persisted state.

---

## 6. Event-bus handlers

### What v5 does

- `event_bus` is optional constructor arg — `v5/order_executor.py:364-365`,
  `v5/order_executor.py:377`
- `_maybe_register_oco_handlers` lazily registers `ORDER_FILLED`,
  `ORDER_CANCELLED`, and `ORDER_PARTIAL_FILL` callbacks —
  `v5/order_executor.py:1701-1727`
- `_on_oco_event` holds the executor lock, looks up the sibling, cancels it,
  and handles double-fill flattening — `v5/order_executor.py:1729-1803`
- `_extract_event_order_id` parses several payload shapes —
  `v5/order_executor.py:1805-1840`

### Where it goes in the kernel

- Do **not** let the adapter mutate OCO state directly.  The adapter only
  normalizes SDK events into `BrokerEvent` subclasses (`events.py:111-301`).
- `ExecutionKernel` subscribes to `ProjectXAdapter.on_event()` and dispatches to
  `lifecycle/order_manager.py` and `lifecycle/oco_registry.py`.
- Keep the same event-type coverage (`ORDER_FILLED`, `ORDER_CANCELLED`,
  `ORDER_PARTIAL_FILL`).
- Reuse the order-id extraction logic when building `BrokerEvent` from raw SDK
  payloads.

---

## 7. Order-status normalization

### What v5 does

- `_is_order_status_filled` checks `filledPrice`, `filledSize`, `avgFillPrice`,
  and status enum/string/int values — `v5/order_executor.py:685-714`
- `_is_order_status_working` maps many working-status strings/enums/ints —
  `v5/order_executor.py:716-747`
- `_sdk_order_result` maps SDK place responses to `OrderResult` —
  `v5/order_executor.py:756-795`
- `_bracket_result` maps SDK bracket responses — `v5/order_executor.py:1310-1351`
- Generic `_get_response_attr` handles both `dict` and object responses —
  `v5/order_executor.py:750-754`

### Where it goes in the kernel

- `execution_kernel.types.OrderStatus` is already canonical
  (`types.py:108-140`) and has `is_terminal` / `is_working`.
- `broker/projectx.py` converts SDK responses into `execution_kernel.types.WorkingOrder`
  and `OrderResult` / `ModifyResult` / `CancelResult`.
- Reuse `_is_order_status_filled` and `_is_order_status_working` heuristics for
  SDKs that return non-standard status fields.
- Bracket placement is not in the current `BrokerAdapter` ABC; expose it as a
  convenience method on `ProjectXAdapter` returning `OrderResult`s for each leg,
  or model it as separate intents managed by `stop_sync.py`.

---

## 8. SDK error handling

### What v5 does

- Optional SDK imports with graceful fallbacks — `v5/order_executor.py:228-259`
- Optional `httpx` import so network errors are retried only when available —
  `v5/order_executor.py:256-259`
- `ProjectXOrderError` (non-transient broker rejection) caught in
  `place_market` and returned as `OrderResult(success=False)` —
  `v5/order_executor.py:902-908`
- `PositionDataUnavailable` raised when SDK parse errors or empty position
  snapshots cannot be trusted — `v5/order_executor.py:322-327`
- `get_all_positions` catches `TypeError` from SDK parse failures and converts
  to `PositionDataUnavailable` — `v5/order_executor.py:2511-2519`
- `close_position`: `errorCode == 2` (no open position) is treated as success —
  `v5/order_executor.py:2254-2267` and `v5/order_executor.py:2294-2303`
- `modify_order` does **not** pass `account_id`; SDK signature is only
  `order_id`, `limit_price`, `stop_price`, `size` —
  `v5/order_executor.py:2183-2194`
- `cancel_order` is idempotent: if the broker call fails but the order is
  terminal or absent from the open-order book, return success —
  `v5/order_executor.py:1896-1973`

### Where it goes in the kernel

- `broker/projectx.py` must use optional imports (`try/except ImportError`) so
  unit tests can run without `project_x_py` installed.
- Map SDK-specific rejections to result objects, not exceptions, on the hot
  path.
- Preserve the "no open position → success" semantics in `close_position`.
- Preserve the no-`account_id` rule for `modify_order`.
- Preserve idempotent cancellation in `cancel_order`; return
  `CancelResult(was_already_terminal=True)` when applicable.
- Surface `PositionDataUnavailable` to the kernel as a `KernelEvent` or
  `PositionEvent` so the reconciler can fail closed.

---

## 9. Market-data feed

### What v5 does

`MarketFeed` is the single SDK market-data wrapper:

- Class definition — `v5/market_feed.py:198-538`
- Quote payload normalization (`_normalize_quote_payload`) handles wrapper vs
  flat dicts, snake_case/camelCase fields, `bestBid`/`bestAsk`, timestamps —
  `v5/market_feed.py:107-148`
- Bar column normalization (`_normalize_bar_columns`) renames `t/o/h/l/c/v` to
  canonical names and ensures UTC datetime — `v5/market_feed.py:151-195`
- `resolve_instrument` caches `InstrumentInfo` — `v5/market_feed.py:237-272`
- `get_bars` fetches historical bars with 30 s timeout —
  `v5/market_feed.py:284-328`
- `get_current_price` returns latest close — `v5/market_feed.py:330-350`
- `_on_quote_update` normalizes and fans out to callbacks —
  `v5/market_feed.py:352-380`
- `subscribe_quote` registers callback, subscribes, reconnects if needed —
  `v5/market_feed.py:382-479`
- `unsubscribe_quote` — `v5/market_feed.py:481-506`
- `is_quote_stale` — `v5/market_feed.py:512-522`
- `align_price_to_tick` — `v5/market_feed.py:524-537`

### Where it goes in the kernel

- Implement `ProjectXFeedAdapter` in `feed/projectx_feed.py` conforming to
  `MarketDataAdapter` (`interfaces.py:148-171`).
- Normalize raw SDK payloads into `execution_kernel.types.Quote` and
  `execution_kernel.types.Bar`.
- Preserve `Quote.raw` so downstream components can inspect original fields.
- Keep instrument caching and contract-id resolution.
- Keep stale-data detection and auto-reconnect logic.
- Keep tick-alignment helper; the kernel uses it for stop/target prices.

---

## 10. Additional notes

### Concurrency

- v5 serializes all public order/position operations with `asyncio.Lock` —
  `v5/order_executor.py:381`.  The new kernel should serialize at the
  `OrderManager`/`PositionManager` level, not inside the adapter, so the adapter
  stays simple and event-driven.

### Symbol/contract mapping

- v5 `_resolve_contract_id` maps engine symbols (e.g. `YM`) to full contract ids
  (`v5/order_executor.py:428-434`).  The kernel should keep this in the broker
  adapter and feed.

### Price alignment

- v5 `_align_price` rounds to tick size (`v5/order_executor.py:401-406`).  The
  feed exposes the same logic as `align_price_to_tick`
  (`v5/market_feed.py:524-537`).  The kernel's `StopSyncEngine` should use the
  instrument `tick_size` from the feed.

### Custom tags

- v5 generates unique broker tags per placement
  (`YM_ORB_V5:<tf_name>:<hash>`, `YM_ORB_V5:protect:<hash>`) to avoid TopstepX
  duplicate-tag rejections — `v5/order_executor.py:797-817`.  Preserve this in
  `broker/projectx.py` by encoding `OrderIntent.tags` plus a unique suffix into
  the SDK `custom_tag`.

---

## Mapping checklist for Phase 1

| v5 concept | v5 location | kernel target |
|---|---|---|
| Retry / transient handling | `order_executor.py:294-309`, `:613-683`, `:2582-2627` | `broker/projectx.py` helper |
| Idempotency keys | `order_executor.py:819-869`, `:960`, `:1043`, `:1371`, `:1400` | `OrderIntent.idempotency_key` + kernel dedup map |
| Audit logging | `order_executor.py:534-611` | `logging/audit.py` |
| Position-suspect window | `order_executor.py:315`, `:479-521`, `:2496-2507` | `lifecycle/reconciler.py` |
| OCO tracking | `order_executor.py:384-390`, `:1353-1891` | `lifecycle/oco_registry.py` + `order_manager.py` |
| Event-bus handlers | `order_executor.py:1701-1840` | `ExecutionKernel` event router |
| Order-status normalization | `order_executor.py:685-795`, `:1310-1351` | `types.py` + `broker/projectx.py` |
| SDK error handling | `order_executor.py:228-259`, `:902-908`, `:1896-1973`, `:2254-2303`, `:2511-2519` | `broker/projectx.py` |
| Market-data feed | `market_feed.py:107-538` | `feed/projectx_feed.py` |
| Contract/symbol resolution | `order_executor.py:428-434`, `market_feed.py:237-282` | Adapter + feed |
| Tick alignment | `order_executor.py:401-406`, `market_feed.py:524-537` | `StopSyncEngine` / feed helper |
