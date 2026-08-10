# Operator Runbook — Execution Kernel

<!-- CHANGE_SUMMARY
2026-08-09  opencode
  - Added operator runbook for the execution_kernel: what components exist,
    how to run the paper dry-run, how to drive the control plane (accounts,
    kill switch, wiring, credentials), how to reconcile, and how to recover
    from a restart mid-trade.
  - Documented the two Phase 12 E2E wiring fixes so operators know what the
    corrected loop looks like.
  - §7 Going live now points at scripts/run_live.py + live_burnin_runbook.md;
    deployment target is this VM (not Dublin VPS), dedicated VM later.
WHY: Phase 13 deliverable — an operator needs one document that explains the
     live loop end-to-end without reading kernel internals.
-->

This runbook covers operating the `execution_kernel` in paper mode today and
what a live launch will require. It assumes you are in the
`live-bots/execution_kernel/` directory and Python 3.12 is available.

## 1. Components in the loop

```
BarFeeder / MarketDataAdapter
        │  bars
        ▼
KernelRunner  ── on_bar() → OrbV5Adapter / NitroCrtAdapter
        │        (StrategyAdapter emits StrategyCommands)
        ▼
StrategyPort ──── submit_command() ──► ExecutionKernel
                                          │ EnterPosition / ScaleIn / ModifyStops / FlattenSlot
                                          │ risk_guard + risk_capacity + StrategySlot checks
                                          ▼
                                   OrderManager — place/cancel/modify
                                          │
                                          ▼
                                   BrokerAdapter (PaperBrokerAdapter or ProjectX)
                                          │  OrderAck / OrderFilled / FillEvent
                                          ▼
                              kernel.on_broker_event() → on_fill() → slot ack
                                          │
                                          ▼
                              PositionSnapshot, StopSyncEngine, Reconciler
```

Slot ids are prefixed with the kernel id, e.g. `e2e:ORB_V5:NQ`.

## 2. Running the paper dry-run

The Phase 12 E2E tests exercise the full loop
(`BarFeeder → KernelRunner → PaperBrokerAdapter → ExecutionKernel →
ControlPlane`) and are the closest thing to a runnable demo:

```bash
pytest tests/unit/test_e2e_dry_run.py -v
```

What happens:

1. `_build()` creates a kernel (`kernel_id="e2e"`), a `PaperBrokerAdapter`
   bound to account `paper`, an `OrbV5Adapter` on NQ, and a `ControlPlane`
   with an on-disk encrypted credential store.
2. Synthetic NQ bars recreate the opening-range => upside breakout => pullback
   sequence used by the parity tests, so the ORB enters long mid-run.
3. The runner feeds each bar; after each bar the operator nudges
   `broker.set_price(close-1, close+1)` so the ORB's STOP_MARKET entry
   crosses and fills.
4. `kernel.on_broker_event()` routes the fill back into the slot; the slot
   transitions `ENTERING → WORKING` with qty 1 at ~20004.
5. `plane.monitor()` returns the dashboard snapshot.

The final assertion checks the slot is `WORKING` and the paper broker holds a
1-contract position.

## 3. Control plane operations

The `ControlPlane` facade is what the dashboard (FastAPI app in
`src/execution_kernel/control_plane/api.py`) and operator scripts call.

### Accounts

```python
plane.create_account("ts-1", name="Topstep Acct 1", broker="projectx")
plane.bind_broker("ts-1", projectx_adapter)
plane.list_accounts()          # sorted, with adapter state
plane.delete_account("ts-1")   # also drops stored credentials
```

### Kill switch

```python
plane.activate_kill_switch()   # blocks all new entries kernel-wide
plane.reset_kill_switch()      # re-arms after the daily floor resets
```

The kill switch is checked in `risk_guard.check_pre_order()` before every
`EnterPosition`. In-flight fills still land (see the chaos test).

### Strategy wiring

```python
plane.hook_strategy("ORB_V5", "ts-1", "NQ", adapter=orb_adapter)
plane.set_slot_enabled("ORB_V5", "ts-1", "NQ", enabled=True)
plane.unhook_strategy("ORB_V5", "ts-1", "NQ")
```

### Credentials

Secrets are Fernet-encrypted at rest under
`<data_dir>/credentials/{control.key,store.json}`. Only masked metadata is
ever returned by the listing.

```python
plane.set_credential("ts-1", "api_key", "sk-...")
plane.list_credentials("ts-1")     # masked
plane.rotate_credential("ts-1", "api_key", "new-secret")
```

### Monitor snapshot

```python
plane.monitor()
# {kernel_id, time, accounts[], slots[], kill_switch, daily_realized_loss,
#  equity, wiring[], health}
```

## 4. Reconciliation

`kernel.reconcile()` pulls `get_positions()`/`get_orders()` from every bound
adapter and diffs against kernel slots:

- `GHOST_POSITION` — broker holds a position the kernel does not know about.
- `POSITION_QTY` / `POSITION_DIRECTION` — qty or side drift.
- `MISSING_ORDER` — broker has a working order the kernel never placed.

Run it periodically and on startup after a restart; discrepancies should be
resolved (flatten + re-register) before resuming entries.

## 5. Restart mid-trade

The event journal (`EventJournal`) is append-only with snapshots; the
restart-mid-trade tests rebuild a slot from the latest snapshot and prove a
replayed fill does **not** inflate quantity (the fill detector dedupes):

```python
# Pseudo-code; _slot_from_snapshot is test scaffolding. In production,
# instantiate a fresh slot with the same strategy parameters and replay
# committed fill IDs into the kernel's fill detector to avoid double-count.
snap, events = await journal.replay()          # latest snapshot + deltas
restored = StrategySlot(slot_id=snap.state["slot"]["slot_id"], ...)
kernel2._slots[restored.slot_id] = restored
for fid in snap.state["committed_fills"]:
    kernel2.fill_detector.record_fill(fid, ...)
```

After restore, reconcile against the broker so the two sides agree before any
new order is placed.

## 6. What the Phase 12 fixes changed

Two real wiring bugs were found and fixed while proving the E2E path:

1. **PaperBrokerAdapter lost the slot tag.** `place_order` now stores
   `intent.tags["slot_id"]` on the `WorkingOrder` and `_fill_order` re-emits it
   on every `FillEvent`. Before this, fills reached the kernel without any way
   to find their slot.
2. **Kernel dropped broker fills.** `on_broker_event()` only routed `OrderFilled`
   events; the paper broker emits the real fill inside `BrokerFillEvent`
   (`events.FillEvent.fill`). The kernel now extracts `.fill` from any event
   that carries one and synthesizes a lightweight fill for bare `OrderFilled`
   events.

Regression coverage: `test_e2e_fill_reaches_slot_and_monitor_snapshot` and
`test_stale_fill_after_flatten_does_not_resurrect_position`.

## 7. Adding a new tradable symbol

The kernel uses a `contract_map` to translate kernel symbols (e.g. `MNQ`) into
broker contract ids (e.g. `CON.F.US.MNQ.U26`).  `ProjectXAdapter` resolves
entries via `_resolve_contract_id` and normalizes broker snapshots back to
kernel symbols via `_reverse_contract_map`.

To add a new symbol safely:

1. Run the read-only validator to confirm the broker recognizes the symbol and
to discover its contract id:

   ```bash
   python scripts/validate_symbols.py --symbols MNQ NQ ES YM MES MYM M2K RTY
   ```

2. Copy the resolved contract id into the `contract_map` passed to
   `ProjectXAdapter` (or into `suite_events_to_feed` if you are using
   `run_live.py`).  For example:

   ```python
   contract_map={"MNQ": "CON.F.US.MNQ.U26", "ES": "CON.F.US.EP.U26"}
   ```

3. Verify the reverse mapping works by checking that position and order
   snapshots from the broker are keyed by the kernel symbol, not the full
   contract id.  If a symbol resolves but snapshots still show the raw contract
   id, the `contract_map` entry is missing or mismatched.

Only symbols that pass `validate_symbols.py` should be added to a live runner;
`run_live.py` currently defaults to `{symbol: symbol}`, which is only correct if
the kernel symbol happens to match the broker's contract id exactly.

## 8. Going live (checklist)

The fastest live path is the burn-in entrypoint — see
[`live_burnin_runbook.md`](live_burnin_runbook.md). For the manual checklist:

- [ ] Run the burn-in on this VM (deployment host for now; dedicated VM later —
      see PLAN §12 for prop-firm/location compliance).
- [ ] Bind a real `ProjectXAdapter` instead of the paper broker via
      `TradingSuite.create`; keep `PaperBrokerAdapter` for nightly sim burns.
- [ ] Wire `MarketDataAdapter` (`EK_FEED`) instead of `BarFeeder` for live bars.
- [ ] Run reconcile on startup and every N minutes (done automatically by
      `run_live.py`).
- [ ] Turn on the dashboard (`run_live.py` serves `api.build_control_plane_app`
      in-process; `--no-dashboard` to skip).
- [ ] Activate the kill switch manually before any anomaly, and rely on
      `risk_guard` daily-loss/drawdown floors for automated halts.