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

## Status as of 2026-08-09T23:40 UTC (OpenCode agent)

**FULL TEST SUITE: 419 passed, 0 failing.** Burn-in scaffolding is complete
and validated: `scripts/run_live.py` trades a synthetic ORB sequence against
the paper broker, serves the dashboard in-process (`/health`, `/monitor`,
`/killswitch` round-trip verified), and swaps to a live `ProjectXAdapter` via
`TradingSuite.create` when not in `--dry-run`.

### Completed since 23:16 pickup

- **Burn-in entrypoint** — `scripts/run_live.py`:
  - `--dry-run` (paper, deterministic `_synthetic_or_bars` parity sequence) vs
    live (ProjectX via `TradingSuite.create`, env `EK_FEED` market feed); both
    share the same kernel/risk/reconcile/dashboard wiring.
  - `EK_*` env config: symbol, strategy (`orb_v5`/`nitro_crt`), account,
    max_size, max_entries, max_daily_loss, max_drawdown, reconcile interval,
    API host/port, data dir. ProjectX creds come from `PROJECT_X_*` env.
  - Risk caps wired at startup (`RiskCapacity` per-symbol + global =
    `EK_MAX_SIZE`), startup + periodic reconcile, in-process uvicorn dashboard
    (bind `EK_API_HOST:EK_API_PORT`, `--no-dashboard` to disable), SIGINT/
    SIGTERM → graceful drain via `stop_event`.
- **Two real bugs fixed during dry-run validation**:
  1. `PaperBrokerAdapter.set_price()` needs `(bid, ask)` — the dry-run price
     feeder now calls it with both.
  2. `orb_v5.py::_flatten` logged the datetime with `%.2f` — fixed to
     `ts.isoformat()`.
- **Runbook + docs**: `docs/live_burnin_runbook.md` (burn-in procedure,
  comparison protocol vs legacy engines, this-VM deployment, dedicated-VM
  migration path). `docs/knowledge_graph.md` updated: burn-in hosts on **this
  VM** (not Dublin VPS), runbook + entrypoint added to the component table.
- **Verified**: health + monitor serve; kill switch activate/reset round-trips
  through the API; slot reaches `WORKING` qty 1 on the dried sequence; ruff
  clean on `scripts/run_live.py`.

### Still knowingly open
- Live `TradingSuite.create` path NOT run end-to-end (needs real ProjectX
  creds). `EK_FEED` live market-data feed wiring is present but untested live.
- `ProjectXAdapter`/`RithmicAdapter` stubs remain stubs; `ProjectXAdapter` is
  the only real transport (0 NotImplementedError, uses `project_x_py`).

## Status as of 2026-08-09T23:16 UTC (OpenCode agent)

**FULL TEST SUITE: 419 passing, 0 failing.** All remaining open findings from
the QA swarm have been fixed, a static dashboard has been deployed to GitHub
Pages, and the project has been pushed to
https://github.com/Akpan-byte/execution-kernel.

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
- **Agent-swarm QA pass**:
  - Spawned 4 QA subagents: suite stability, clean-room E2E, static audit,
    legacy parity + hygiene.
  - Suite stability: 12 full-suite runs → **1,684/1,684 passes**, no flakiness,
    no Hypothesis deadline strikes, zero skips.
  - Hygiene fixes: `.hypothesis/` added to `.gitignore`; runbook pseudo-code
    clarified.
  - State-machine fixes: `_cmd_enter` rollback on failed placement,
    `_cmd_flatten` rollback on failed close; covered by
    `tests/unit/test_qa_regressions.py`.
- **Open findings fixed**:
  1. `OrderManager` now tracks working orders; `ExecutionKernel.reconcile()`
     passes them to the reconciler so `MISSING_ORDER` discrepancies are detected.
  2. `RiskGuard` is wired into the event loop: fills feed realized-PnL deltas to
     `record_fill()` and account snapshots feed equity to `update_equity()` for
     automatic daily-loss / drawdown kill-switch trips.
  3. `PaperBrokerAdapter.close_position()` is now symbol-scoped.
  4. `PaperBrokerAdapter` computes weighted-average price when adding to a
     same-side position.
  5. `PaperBrokerAdapter.set_price()` handles `STOP_LIMIT` orders.
- **Dashboard + GitHub Pages**:
  - Static dashboard at `docs/index.html` polls `/health`, `/monitor`,
    `/accounts`, `/wiring`, and kill-switch endpoints.
  - CORS middleware added to `api.py` with `CORS_ORIGINS` env var.
  - GitHub Pages enabled; deployment workflow at `.github/workflows/pages.yml`.
  - Dashboard URL: `https://akpan-byte.github.io/execution-kernel/`
- **Knowledge graph + sync**:
  - Added `docs/knowledge_graph.md` with Mermaid diagram, component/edge tables,
    and system-context map.
  - Added `docs/knowledge_graph_update_guide.md` and CI/hook checks.
  - Added `scripts/sync-to-github.sh` for periodic local auto-sync.
- **Repository**: initialized standalone git repo and pushed to
  `Akpan-byte/execution-kernel` (public, for Pages).

### Current test / lint state
- `pytest tests/ -q` → **419 passed**.
- Clean-room E2E script `/tmp/opencode/qa_e2e.py` → **5/5 passed**.
- New/changed files are ruff-clean. Repo-wide ruff still shows ~700 pre-existing
  violations (docstrings, UP041, etc.) in swarm files — not blockers, not
  introduced by this work.

### Next Agent / Operator: Start Here
1. The repo is on GitHub and Pages is live. Pull `main` before any new work.
2. To keep GitHub in sync, run `bash scripts/sync-to-github.sh` after changes
   (or install the `.githooks/pre-commit` hook with `git config core.hooksPath .githooks`).
3. Before live trading: use `scripts/run_live.py` with ProjectX env creds on
   this VM (see `docs/live_burnin_runbook.md`), then migrate to a dedicated VM.
4. Update `docs/knowledge_graph.md` for every material `src/` change.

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
- 2026-08-09T23:30 UTC (OpenCode): fixed all remaining open findings (order
  manager tracking + reconcile MISSING_ORDER, risk-guard wiring, paper broker
  symbol-level close / weighted avg / STOP_LIMIT). Added static dashboard +
  GitHub Pages deployment, knowledge graph + update protocol, sync script.
  Pushed everything to https://github.com/Akpan-byte/execution-kernel. Final
  suite 419 green. Updated this changelog.
- 2026-08-09T23:40 UTC (OpenCode): burn-in scaffolding — `scripts/run_live.py`
  (dry-run vs live ProjectX via TradingSuite.create, EK_* env, risk caps,
  startup+periodic reconcile, in-process dashboard, graceful drain), fixed
  `PaperBrokerAdapter.set_price(bid, ask)` and `orb_v5._flatten` `%.2f` bug,
  wrote `docs/live_burnin_runbook.md`, updated knowledge graph (this-VM
  burn-in host, not Dublin VPS). Suite stays 419 green. Updated this changelog.

## Status as of 2026-08-10T14:10 CDT (Kilo swarm + live burn-in)

**FULL TEST SUITE: 516 passed, 0 failing.** `mypy` and `ruff` clean.

### Completed today
- **Live burn-in passed 11/11 phases on MNQ** (`scripts/live_burnin.py`) against
  TopstepX practice account `26090061`: market buy/sell entry+flatten, limit
  cancel, stop-market cancel, OCO entry stops, bracket stop+target, scale-in,
  trailing stop, reentry plan, order history query, final reconcile.
- **Flatten latency fix**: `position_manager.close_position_direct` now times
  out in 5 s instead of 30 s; `order_manager.close_position` fallback uses 8 s;
  added final raw `POST /Order/place` opposing-market fallback
  (`_close_position_by_raw_market`). Two new unit tests cover timeout fallback
  and already-flat handling.
- **Multi-symbol validation**: `scripts/validate_symbols.py` resolves all 8
  tested symbols via ProjectX `TradingSuite.create`: MNQ, NQ, ES, YM, MES, MYM,
  M2K, RTY. Added `scripts/live_symbol_smoke.py` (market entry + flatten for any
  symbol) and proved NQ end-to-end live. Added symbol-addition note to
  `docs/operator_runbook.md`.
- **Dashboard QA**: verified all dashboard features are wired to REST endpoints
  (account CRUD, credential set/rotate, strategy hook/unhook, global + per-account
  kill switches). Added 4 endpoint tests; control-plane suite now 31 passed.
- **Helper scripts**: `scripts/live_diagnostic.py` (read-only connectivity/position
  check) and `scripts/flatten_account.py` (manual per-symbol flatten).

### Remaining known limitations
- `close_position_direct` still emits transient errors / "Position operation
  failed" from the SDK, but the new fallback chain flattens reliably within
  seconds. The "Fill with no owning slot" log line appears for SDK-placed
  flatten orders; internal slot state is corrected by the next position snapshot
  or reconcile.
- Only the ProjectX/TopstepX broker adapter is implemented; Tradovate and
  Rithmic adapters remain stubs.
- Nitro CRT strategy adapter is hard-disabled (`ENABLED = False`).

### Action log
- 2026-08-10T13:45 CDT (Kilo): ran live diagnostic, found `close_position_direct`
  30 s timeout in burn-in audit log, launched implementer swarm.
- 2026-08-10T13:55 CDT (Kilo subagent): hardened `close_position` flatten path,
  added 2 unit tests, full suite 516 green.
- 2026-08-10T13:55 CDT (Kilo subagent): created `scripts/validate_symbols.py`,
  verified 8/8 symbols resolve, updated operator runbook.
- 2026-08-10T13:55 CDT (Kilo subagent): dashboard QA pass, added 4 control-plane
  endpoint tests, 31 passed.
- 2026-08-10T14:00 CDT (Kilo): re-ran live burn-in on MNQ → 11/11 PASS; ran
  live NQ smoke test → entry + flatten PASS; account flat, reconcile 0.
