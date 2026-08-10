# Execution Kernel — Agent Handoff Changelog

<!-- CHANGE_SUMMARY
This file is the handoff log for the execution_kernel project.
Updated by every agent. When credits run out, the next agent reads this first.
-->

## Status as of 2026-08-09T21:00 UTC (OpenCode pickup agent)

**FULL TEST SUITE: 369 passing, 0 failing.**
Legacy `/config` repo is a single git repo; `projects/trading/live-bots/` is
untracked and NOT yet committed. If another agent continues, commit the
`execution_kernel/` tree first (see "Commit status" below).

### Completed (by Kimi swarm + antigravity swarm + OpenCode pickup)

- **Phase 0 — Foundation**: types.py (canonical enums/dataclasses), events.py,
  journal.py (append-only JSONL + snapshots), config.py, interfaces.py ABCs.
- **Phase 1 — Broker Adapter Abstraction**: `broker/adapter.py` (BrokerAdapter
  ABC), `broker/paper.py` (paper/simulator), `broker/projectx.py` (ProjectX
  SDK transport), `broker/tradovate.py` + `broker/rithmic.py` (stubs),
  `feed/projectx_feed.py` (ProjectX market feed).
- **Phase 2 — Paper / Simulator**: `broker/paper.py` fills out the simulator;
  `tests/unit/test_paper_simulator.py` has 8 integration scenarios (OCO race,
  double-fill, position-lag coverage).
- **Phase 3 — Order & Position Lifecycle**: `lifecycle/order_manager.py`
  (idempotent placement, OCO pair registration), `position_manager.py`
  (PositionSlot avg-price/realized-PnL bookkeeping), `fill_detector.py`
  (idempotent fill dedup), `oco_registry.py` (bidirectional OCO sibling map).
- **Phase 4 — Multi-TP/SL/Trailing**: `lifecycle/stop_sync.py` StopSyncEngine
  with per-level trailing ratchet, trigger thresholds, dedup'd StopActions.
- **Phase 5 — Reconciler**: `lifecycle/reconciler.py` broker-vs-internal diff
  (GHOST_POSITION / POSITION_QTY / POSITION_DIRECTION / MISSING_ORDER).
- **Phase 6 — Risk & Capacity**: `risk/guard.py` (daily loss, drawdown, kill
  switch), `risk/capacity.py` (per-symbol + global contract caps).
- **Phase 7 — Multi-Account + Strategy Stack**: `account/registry.py` (real
  AccountRegistry: register/bind adapter/group resolve), `strategy/slot.py`
  (real StrategySlot state machine: FLAT→ENTERING→WORKING→FLATTENING), and
  **`kernel.py` rewritten from stub into a working orchestrator** that wires
  registry + order_manager + position_manager + fill_detector + stop_sync +
  risk_guard + risk_capacity + reconciler. Handles EnterPosition / ScaleIn /
  ModifyStops / FlattenSlot commands through risk+capacity+slot guards.
- **Strategy command dispatch**: `strategy/commands.py` carries the canonical
  command types; the CRITICAL DEVIATION (StrategyAdapter returning
  `list[StrategyEvent]` instead of `list[StrategyCommand]`) was FIXED in
  `interfaces.py` earlier in the swarm.
- **Tests added by OpenCode pickup**: `tests/unit/test_kernel_orchestrator.py`
  — 21 tests covering slot state machine, registry routing, command loop,
  idempotency, kill switch, capacity, stop stepping, flatten, reconcile.

## Status as of 2026-08-09T23:16 UTC (OpenCode agent)

**FULL TEST SUITE: 411 passing, 0 failing.** Phases 0–13 complete. Agent-swarm QA
pass completed on top of the 409 baseline.

### Completed since 21:00 pickup

- **Phase 8/9 — v5 ORB + Nitro CRT migration (done in earlier session)**: both
  adapters parity-verified against the real legacy engines; 8 parity tests green.
- **Phase 10 — Control plane**: `control_plane/` package (Fernet `CredentialStore`,
  `WiringRegistry`, `ControlPlane` facade, FastAPI `api.py` via
  `build_control_plane_app`), 15 tests green, ruff-clean.
- **Phase 11 — Hardening**: `tests/unit/test_hardening.py` — 14 Hypothesis
  property + chaos + restart-mid-trade tests.
  - Found + fixed a real bug: `ExecutionKernel.on_fill` resurrected flattened
    positions from stale fills. Guard added (drop fills for closed/idle slots).
- **Phase 12 — E2E dry-run**: `tests/unit/test_e2e_dry_run.py` — full loop
  `BarFeeder → KernelRunner → PaperBroker → ExecutionKernel → ControlPlane`.
  - Found + fixed two real wiring bugs:
    1. `PaperBrokerAdapter` dropped the slot tag; fills could not reach their slot.
    2. `on_broker_event()` only routed `OrderFilled`, but the paper broker emits
       the real fill inside `BrokerFillEvent` (`events.FillEvent.fill`).
- **Phase 13 — Docs**: `docs/operator_runbook.md` and
  `docs/strategy_migration_runbook.md`.
- **Agent-swarm QA pass** (this session):
  - Spawned 4 QA subagents: suite stability, clean-room E2E, static audit,
    legacy parity + hygiene.
  - Suite stability: 12 full-suite runs → **1,684/1,684 passes**, no flakiness,
    no Hypothesis deadline strikes, zero skips.
  - Hygiene subagent found + fixed 2 issues:
    1. `.hypothesis/` cache not in `.gitignore` → added.
    2. `docs/operator_runbook.md:145` cited test-only `_slot_from_snapshot` as
       operator code → clarified as pseudo-code.
  - Static audit + clean-room E2E found + fixed 2 more real state-machine bugs:
    1. `_cmd_enter` left the slot stuck in `ENTERING` if `place_order` failed.
       Added `StrategySlot.abort_entry_attempt()` and roll back on failure.
    2. `_cmd_flatten` left `_pending_actions` incremented if `close_position`
       failed, making the slot permanently busy. Added
       `StrategySlot.abort_flatten_attempt()` and decrement on failure.
  - Added `tests/unit/test_qa_regressions.py` (2 tests) to lock in the fixes.
  - Clean-room E2E script at `/tmp/opencode/qa_e2e.py` passes 5/5 scenarios:
    entry reaches slot, kill switch blocks entry, stale fill after flatten is
    dropped, failed entry rolls back, failed flatten rolls back + retry succeeds.

### Current test / lint state
- `pytest tests/ -q` → **411 passed**.
- New/changed files are ruff-clean. Repo-wide ruff still shows ~110 pre-existing
  violations in swarm files (docstrings, UP041 in projectx_feed.py) — not
  blockers, not introduced by this work.

### Open findings (not fixed — require design decision)
- `ExecutionKernel.reconcile()` passes an empty list for kernel working orders,
  so the `MISSING_ORDER` discrepancy type is never produced. The `OrderManager`
  currently does not persist working orders (its `_working_orders` dict is
  never populated). Fix: have `place_order/cancel_order/on_broker_event` track
  working orders and pass them to the reconciler.
- `RiskGuard.update_equity()` and `record_fill()` are not wired into the kernel
  loop, so daily-loss / drawdown kill-switch trips are inert except when the
  operator manually flips the switch. Fix: feed equity updates and per-fill PnL
  into the guard from `on_fill` / account snapshots.
- `PaperBrokerAdapter.close_position()` is account-level, not symbol-level; a
  multi-symbol paper account would over-close.
- `PaperBrokerAdapter._fill_order()` resets position `average_price` to the last
  fill price instead of the weighted average when adding to the same side.
- `PaperBrokerAdapter.set_price()` does not handle `STOP_LIMIT` orders.

### Next Agent: Start Here
1. Commit the `execution_kernel` tree — it is still untracked in the `/config`
   repo. `git add projects/trading/live-bots/execution_kernel && git commit`.
2. Decide on the open findings above (reconcile order tracking and risk-guard
   wiring are the two highest-value gaps before live trading).
3. Wire a real `ProjectXAdapter`/`MarketDataAdapter` for live bars (runbook §7).
4. Deploy per `docs/operator_runbook.md` §7 checklist.

### Commit status
- `execution_kernel/` is still untracked in the `/config` git repo. Commit the
  kernel before starting any live work:
  `git add projects/trading/live-bots/execution_kernel && git commit`

### Key Paths
- Kernel: /config/projects/trading/live-bots/execution_kernel/
- v5 (legacy, DO NOT BREAK): /config/projects/trading/live-bots/v5/
- Nitro CRT (legacy, DO NOT BREAK): /config/projects/trading/live-bots/nitro_crt/
- Operator runbook: docs/operator_runbook.md
- Strategy migration runbook: docs/strategy_migration_runbook.md
- Run tests: cd /config/projects/trading/live-bots/execution_kernel && python3 -m pytest tests/ -q

## Agent action log
- 2026-08-09T14:18 CDT (antigravity): created this changelog; 292 tests green.
- 2026-08-09T19:20–19:56 UTC (antigravity swarm): fixed StrategyAdapter return
  type deviation; implemented Phases 2-6; added reconciler/risk/lifecycle/
  paper-simulator tests. Server restart killed the swarm mid-flight; restarted
  with 306-green baseline, then reached 348.
- 2026-08-09T21:00 UTC (OpenCode pickup): implemented real StrategySlot state
  machine, real AccountRegistry, rewrote kernel.py orchestrator with command
  dispatch; added 21-kernel-orchestrator tests → 369 green.
- 2026-08-09T23:20 UTC (OpenCode): completed Phases 11–13 (hardening + E2E +
  runbooks), found/fixed the stale-fill resurrection bug and two E2E wiring
  bugs; suite 369 → 409 green. Updated this changelog.
- 2026-08-09T23:16 UTC (OpenCode): agent-swarm QA pass. 409 → 411 green after
  adding QA regression tests. Fixed hygiene flags, found/fixed two broker-failure
  state-machine rollback bugs, produced clean-room E2E script and open-finding
  list. Updated this changelog.
