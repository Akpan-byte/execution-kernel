# Strategy Migration Runbook — execution_kernel

<!-- CHANGE_SUMMARY
2026-08-09  opencode
  - Added strategy migration runbook: how a legacy v5/Nitro strategy is ported
    to a StrategyAdapter, what the parity harness expects, and how to bring a
    new adapter onto the kernel with tests.
WHY: Phase 13 deliverable — the second migration (beyond ORB/Nitro) should not
     rediscover the adapter contract by reading kernel internals.
-->

This runbook describes how a strategy from the legacy bots (`v5/`,
`nitro_crt/`) or a brand-new idea becomes a `StrategyAdapter` on the
`execution_kernel`, plus how to prove parity before anything goes live.

## 1. The adapter contract

A strategy is a `StrategyAdapter` (see `src/execution_kernel/interfaces.py`).
It receives market input and returns **strategy commands**, never touching a
broker directly:

```python
class StrategyAdapter(ABC):
    tag: str                 # used in slot ids, e.g. ORB_V5:NQ
    symbol: str
    account: str | None

    async def on_bar(self, bar, ctx) -> list[StrategyCommand]
    async def on_quote(self, quote, ctx) -> list[StrategyCommand]
    async def on_fill(self, fill, ctx) -> list[StrategyCommand]
    async def on_position_update(self, position, ctx) -> list[StrategyCommand]
```

`ctx` is a `KernelContext` (see `strategy/context.py`) that lets the adapter
query its own slot position (side/qty/avg) before deciding.

The commands you may emit (`strategy/commands.py`):

- `EnterPosition(account, symbol, side, qty, entry_order, stop_plan,
  target_plan, tags)`
- `ScaleIn(slot_id, qty, entry_order)`
- `ModifyStops(slot_id, stop_plan, target_plan)`
- `FlattenSlot(slot_id)`

The kernel runs risk/capacity/slot-state guards on everything.

## 2. What a ported adapter must reproduce

The kernel does **not** re-implement strategy math. It re-hosts it. So a port
is correct when, over identical bars, the adapter emits the same entries
(direction, bar index) as the legacy engine.

The reference pattern is `strategy/orb_v5.py`:

1. `OrbTFTuning` mirrors the legacy timeframe parameters (`or_min`, `trig`,
   `sint`, `lock`).
2. `_OrbSlotState` holds the per-session state machine (flat / break_long /
   reentry_long / in_trade_long / ...).
3. `_evaluate()` runs the same rules as the legacy engine and converts a hit
   into an `EnterPosition` **with a `StopPlan`**, so the kernel manages the
   stop instead of the strategy.
4. Legacy quirks are preserved deliberately — e.g. on the breakout bar the ORB
   rolls on `close > st.high` (raw OR level), while the buffered trigger is
   used **only** for re-entry. Document these in the adapter docstring.

See also `strategy/nitro_crt.py` for a signal-callback style port
(`open, high, low, close -> (direction, entry, stop, target) | None`).

## 3. The parity harness

`tests/unit/test_paper_parity_orb.py` and
`tests/unit/test_paper_parity_crt.py` run both engines over the **same
synthetic bars**:

- `_legacy_*_entries()` drives the real legacy engine over the bars and
  records every entry (bar index + direction).
- `_kernel_*_entries()` drives the adapter and records every `EnterPosition`.
- `test_paper_parity_*_direction_matches` asserts the first entry direction
  matches and the bar index is within a small skew (±2 bars), because exact
  engine wiring can differ by a tick.

When porting a new strategy, reproduce this file pair:

```python
def test_paper_parity_new_strategy_direction_matches():
    bars = _synthetic_bars(...)
    legacy = _legacy_entries(bars)   # real legacy engine over same bars
    kernel = _kernel_entries(bars)   # your adapter
    assert kernel[0][1] == legacy[0][1]
    assert abs(kernel[0][0] - legacy[0][0]) <= 2
```

Feed construction is the hard part. The synthetic bars must actually create
the regime you want (range → breakout → pullback-to-midpoint → resume). If
the legacy engine does not enter, the test is testing the wrong data, not the
adapter.

## 4. Wiring a new adapter onto the kernel

```python
runner = KernelRunner.from_components(
    kernel=kernel, broker=paper_broker,
    strategies=[MyStrategy("NQ", account="paper")],
    account_id="paper",
)
# KernelRunner feed: BarFeeder for bars, MarketDataAdapter for live.
```

The runner per-bar flow (`runner._on_bar`):

1. builds a `KernelContext(slot_id=f"{tag}:{symbol}")` backed by `kernel._slots`
2. calls `await strategy.on_bar(bar, ctx)`
3. forwards every returned command via `StrategyPort.submit_command()` →
   `kernel.execute_command()`

`OrbV5Adapter`/`NitroCrtAdapter` set `max_entries`, `buffer_pts`, `sl_pts`
etc. from constructor args so you can mirror different legacy configs without
forking the adapter.

## 5. Hardening a new adapter (Phase 11 pattern)

For any slot a strategy drives, `tests/unit/test_hardening.py` covers:

- **Property tests** (`hypothesis`): slot avg-entry is a weighted mean bounded
  by the price range; qty never goes negative; flatten always returns to clean
  FLAT; entry-guard is sticky.
- **Chaos tests**: duplicate fill_ids never double-count; out-of-order fills
  converge; a stale fill after flatten cannot resurrect a position; orphan
  fills (no slot tag) are safe.
- **Restart mid-trade**: rebuild the kernel + slot from a journal snapshot and
  prove a replayed committed fill does not inflate qty.

Run `pytest tests/unit/test_hardening.py` after adding a strategy to keep
these guarantees green.

## 6. End-to-end check before merging

```bash
pip install -e ".[dev,orjson]"
pytest tests/ -q              # expects green (>= 409 tests as of Phase 12)
ruff check src tests          # new/changed files must be clean
```

Then, in paper mode, drive `tests/unit/test_e2e_dry_run.py` and confirm:

- a managed slot exists (`<kernel_id>:<tag>:<symbol>`),
- the slot reaches `WORKING` after a broker fill,
- `plane.monitor()` includes the slot,
- `kernel.reconcile()` reports no discrepancies against the paper broker.

## 7. Common pitfalls

- **Fill reachability.** Fills only ack a slot if the `FillEvent` carries
  `tags={"slot_id": slot_id}`. The kernel synthesizes a fill for
  `OrderFilled`-only events and the paper broker round-trips the tag, but a
  custom broker adapter must do the same.
- **Stale fills.** The kernel drops fills for closed/idle slots (no position,
  no in-flight order). Don't rely on a late fill re-opening a flattened slot.
- **Slot ids are prefixed.** `kernel._alloc()` prefixes with the kernel id, so
  look ups need `f"{kernel_id}:{tag}:{symbol}"`, not the bare adapter tag.
- **Don't re-derive legacy math.** Port the rules; keep bug-for-bug fidelity
  where the parity harness proves it. Fixing a legacy quirk is a strategy
  change, not a migration change.