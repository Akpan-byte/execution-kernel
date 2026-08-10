# Execution Kernel Master Plan

## 1. Goal

Build one reusable, broker/prop-firm-agnostic execution kernel that any future strategy can plug into. It must be the single source of truth for order lifecycle, position state, and PnL, driven 100% by broker-authoritative events.

## 2. Core Requirements (from user)

- Any order type: market, limit, stop-market, stop-limit, trailing stop.
- Any number of take-profit levels (TP1, TP2, TP3, TP4, ...).
- Any number of stop-loss levels (SL1, SL2, SL3, SL4, ...).
- Reentries / scale-ins / scale-outs.
- Trailing stops and indicator-driven stops/targets/exits.
- Account-agnostic: one account or many; strategies can trade accounts separately or in sync.
- Multi-strategy stacks on the same account without cross-contamination.
- Contract sizing / capacity rules (e.g., Topstep max contracts) enforced before any order.
- No hallucination: every internal state change must trace back to a broker event or a reconciled delta.
- Fastest practical execution latency while staying easy and compatible.
- Groundwork for TopstepX/ProjectX now, Tradovate/Rithmic/other prop firms later.

## 3. Language Decision

**Primary language: Python (asyncio).**

Why:
- Existing strategies, `project_x_py`, backtests, and team skills are Python.
- Broker API latency dominates; Python asyncio is fast enough for the network-bound hot path.
- Easiest to iterate, debug, and plug new strategies into.
- Can embed Rust/Cython hot paths later if profiling proves a bottleneck (e.g., order-book parsing, event serialization).

**Not Rust/C++ for the first version.** Rust would give lower latency and safer concurrency, but it would force every strategy and indicator through PyO3/gRPC and slow down iteration. Build the architecture in Python; reimplement only proven hot paths in Rust later.

## 4. High-Level Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                    Strategy Adapters                        │
│   (ORB v5, Nitro CRT, future strategies)                    │
└───────────────────────┬─────────────────────────────────────┘
                        │ StrategyCommand / events
┌───────────────────────▼─────────────────────────────────────┐
│                  Execution Kernel                           │
│  - Event journal (append-only)                              │
│  - Order lifecycle manager                                  │
│  - Position lifecycle manager                               │
│  - Protective-stop / target / trailing-stop sync            │
│  - Reconciler (broker is truth)                             │
│  - Risk guard + capacity allocator                          │
│  - Multi-account / multi-strategy slot scheduler            │
└───────────────────────┬─────────────────────────────────────┘
                        │ BrokerCommand / events
┌───────────────────────▼─────────────────────────────────────┐
│              Broker Adapter Interface                       │
│   ProjectXAdapter  │  TradovateAdapter  │  RithmicAdapter  │
└─────────────────────────────────────────────────────────────┘
```

## 5. Repo Layout

```
/config/projects/trading/live-bots/execution_kernel/
├── pyproject.toml
├── README.md
├── PLAN.md
├── src/
│   └── execution_kernel/
│       ├── __init__.py
│       ├── config.py                 # Kernel-level config
│       ├── types.py                  # Pure-Python core types
│       ├── events.py                 # BrokerEvent, KernelEvent, StrategyEvent
│       ├── journal.py                # Append-only event journal + snapshot store
│       ├── interfaces.py             # BrokerAdapter, MarketDataAdapter, StrategyAdapter ABCs
│       ├── kernel.py                 # Main ExecutionKernel orchestrator
│       ├── strategy_port.py          # What strategies see and call
│       ├── account/
│       │   ├── account.py            # Account, AccountGroup
│       │   ├── registry.py           # Account registry + routing
│       │   └── capacity.py           # Capacity allocator
│       ├── broker/
│       │   ├── adapter.py            # BrokerAdapter ABC
│       │   ├── projectx.py           # project-x-py adapter
│       │   ├── tradovate.py          # Tradovate adapter (future)
│       │   ├── rithmic.py            # async_rithmic adapter (future)
│       │   └── paper.py              # Paper / simulator adapter
│       ├── feed/
│       │   ├── adapter.py            # MarketDataAdapter ABC
│       │   └── projectx_feed.py      # ProjectX realtime feed
│       ├── lifecycle/
│       │   ├── order_manager.py      # Order placement, OCO, partial fills
│       │   ├── position_manager.py   # Position slots, PnL, fill history
│       │   ├── stop_sync.py          # Multi-TP / multi-SL / trailing-stop engine
│       │   ├── fill_detector.py      # Idempotent fill detection
│       │   ├── oco_registry.py       # OCO/bracket leg tracking
│       │   └── reconciler.py         # Broker-vs-internal reconciliation
│       ├── risk/
│       │   ├── guard.py              # Daily loss, drawdown, kill switch
│       │   └── capacity.py           # Per-account max-contracts / sizing rules
│       ├── strategy/
│       │   ├── adapter.py            # StrategyAdapter ABC
│       │   ├── commands.py           # StrategyCommand dataclasses
│       │   └── slot.py               # Strategy slot state machine
│       └── logging/
│           └── audit.py              # Append-only JSONL audit + rotation
└── tests/
    ├── unit/
    ├── integration/
    ├── property/                     # Hypothesis / state-machine tests
    └── fixtures/                     # Simulated broker scenarios
```

## 6. Key Interfaces (Python)

### Broker Adapter

```python
class BrokerAdapter(ABC):
    @abstractmethod
    async def connect(self) -> None: ...

    @abstractmethod
    async def place_order(self, intent: OrderIntent) -> OrderResult: ...

    @abstractmethod
    async def modify_order(self, order_id: str, update: OrderUpdate) -> OrderResult: ...

    @abstractmethod
    async def cancel_order(self, order_id: str) -> OrderResult: ...

    @abstractmethod
    async def get_positions(self, account: AccountId) -> list[PositionSnapshot]: ...

    @abstractmethod
    async def get_orders(self, account: AccountId) -> list[WorkingOrder]: ...

    @abstractmethod
    async def close_position(self, account: AccountId, symbol: Symbol) -> CloseResult: ...

    @abstractmethod
    def on_event(self) -> AsyncIterable[BrokerEvent]: ...
```

### Strategy Adapter

```python
class StrategyAdapter(ABC):
    @property
    @abstractmethod
    def tag(self) -> str: ...

    @abstractmethod
    async def on_bar(self, bar: Bar, ctx: StrategyContext) -> list[StrategyCommand]: ...

    @abstractmethod
    async def on_quote(self, quote: Quote, ctx: StrategyContext) -> list[StrategyCommand]: ...

    @abstractmethod
    async def on_fill(self, fill: FillEvent, ctx: StrategyContext) -> list[StrategyCommand]: ...

    @abstractmethod
    async def on_position_update(self, position: Position, ctx: StrategyContext) -> list[StrategyCommand]: ...
```

### Strategy Commands (examples)

```python
@dataclass(frozen=True)
class EnterPosition:
    account: AccountId | AccountGroup
    symbol: Symbol
    side: Side
    qty: int
    entry_order: EntryOrderSpec          # market / limit / stop
    stop_plan: StopPlan | None           # one or many SL levels
    target_plan: TargetPlan | None       # one or many TP levels
    reentry_plan: ReentryPlan | None     # optional reentry rules
    tags: dict[str, str]

@dataclass(frozen=True)
class ModifyStops:
    slot_id: SlotId
    stop_plan: StopPlan
    target_plan: TargetPlan | None

@dataclass(frozen=True)
class FlattenSlot:
    slot_id: SlotId
    reason: str

@dataclass(frozen=True)
class ScaleIn:
    slot_id: SlotId
    qty: int
    entry_order: EntryOrderSpec
```

### Stop / Target Plan

```python
@dataclass(frozen=True)
class StopLevel:
    qty: int
    price: float | None                 # None for trailing / indicator-driven
    type: Literal["fixed", "trailing", "indicator"]
    trailing: TrailingConfig | None
    trigger: IndicatorTrigger | None
    reduce_only: bool = True

@dataclass(frozen=True)
class StopPlan:
    levels: list[StopLevel]

@dataclass(frozen=True)
class TargetLevel:
    qty: int
    price: float | None
    type: Literal["fixed", "indicator"]
    trigger: IndicatorTrigger | None
    reduce_only: bool = True

@dataclass(frozen=True)
class TargetPlan:
    levels: list[TargetLevel]
```

## 7. No-Hallucination Model

- **Event sourcing:** Every material action is appended to an append-only journal before the broker RPC is attempted.
- **Idempotency:** Every `OrderIntent` carries a UUID. Duplicate intents with the same UUID are rejected by the kernel.
- **Broker-authoritative state:** Internal `Position` and `WorkingOrder` objects are updated only by:
  1. Broker events from the adapter event stream.
  2. Reconciler deltas computed from broker snapshots.
- **PnL:** Computed from broker-reported fills + mark price. Never inferred from expected entries.
- **Capacity:** Before placing any order, the kernel queries the account's current broker position and pending orders and enforces `max_contracts`, `contracts_per_symbol`, and per-strategy budgets.

## 8. Multi-Account & Multi-Strategy Model

- **Account:** A single prop-firm account (login + account id).
- **AccountGroup:** A named group of accounts. A strategy command can target a group; the kernel routes to each member.
- **Strategy Slot:** A unique `(account_or_group, symbol, strategy_tag)` tuple with its own position state machine.
- **Capacity is account-global.** Multiple strategy slots on the same account share capacity and are reconciled against the single broker position.
- **Sync mode:** Multiple accounts in a group receive the same commands.
- **Separate mode:** Each account has its own strategy slot and independent lifecycle.

## 9. Dashboard & API Key Management

A web dashboard will sit alongside the kernel for operator control. It is not required for live trading, but it is the normal way to manage accounts and strategy wiring.

### Dashboard features

- **Account CRUD:** Add/remove accounts from different brokers/prop firms.
  - Fields: broker type (ProjectX/Tradovate/Rithmic/...), account id, display name, credentials/API key reference, max contracts, daily loss limit.
- **API key management:** Enter, update, rotate, and mask API keys and tokens from the dashboard.
  - Keys are stored encrypted at rest (e.g., Fernet) and referenced by the kernel via a key-id, never hard-coded in config files.
  - Changing a key does not require a restart; the kernel reloads credentials on the next connection cycle or on demand.
- **Strategy wiring:** Hook/unhook strategies to/from accounts or account groups.
  - Visual mapping of which strategy runs on which account(s).
  - Enable/disable a slot without deleting it.
- **Live monitor:** Account equity, open positions, working orders, PnL, recent events, kernel health.
- **Kill switch:** One-click pause/flatten per account or globally from the dashboard.

### Dashboard architecture

```
Dashboard (React or plain HTML/JS)
   ↕ REST + WebSocket
FastAPI/Flask control plane
   ↕ reads/writes kernel state via ExecutionKernel API
ExecutionKernel
   ↕ encrypted credential store
Broker adapters
```

- The dashboard will be built in a later phase (Phase 9) after the kernel core is solid.
- API key rotation and hook/unhook operations will be exposed through the control plane first, then wired to the UI.

## 9. Phases & Deliverables

### Phase 0 — Foundation (Days 1–3) ✅
- Create repo layout, `pyproject.toml`, lint/test harness.
- Define `types.py`, `events.py`, `interfaces.py`.
- Build append-only `journal.py` and snapshot store.
- Build rotating JSONL `audit.py`.
- **Deliverable:** Kernel compiles; unit tests for journal/audit pass.

### Phase 1 — Broker Adapter Abstraction (Days 4–8)
- Extract ProjectX-specific logic from `v5/order_executor.py` into `broker/projectx.py` behind `BrokerAdapter`.
- Implement idempotency, retry, reject-to-result mapping, OCO helpers.
- Abstract market-data feed into `feed/projectx_feed.py`.
- **Deliverable:** `ProjectXAdapter` passes a dry-run connectivity test; no strategy logic yet.

### Phase 2 — Paper / Simulator Adapter (Days 9–14)
- Build `broker/paper.py` and `broker/simulator.py`.
- Simulated order book, latency, partial fills, slippage, rejections.
- Reproduce known failure modes: OCO double-fill, position-lag duplicate entry, cancel timeout.
- **Deliverable:** Regression tests for Jul 16 cascade and OCO races pass.

### Phase 3 — Order & Position Lifecycle (Days 15–24)
- `lifecycle/order_manager.py`: place, modify, cancel, OCO registry, partial fills.
- `lifecycle/position_manager.py`: position slots, average price, realized/unrealized PnL, fill history.
- `lifecycle/fill_detector.py`: idempotent fill detection from events + snapshots.
- **Deliverable:** A single strategy can enter/exit through the kernel and state matches simulator.

### Phase 4 — Multi-TP / Multi-SL / Trailing / Indicator Stops (Days 25–34)
- `lifecycle/stop_sync.py` with `StopPlan` / `TargetPlan`.
- Fixed, trailing, and indicator-driven levels.
- Partial scale-out on TP fills; remaining stop adjusted to breakeven or strategy-defined level.
- **Deliverable:** Tests for 4-TP/4-SL bracket, trailing-stop activation, and indicator exit pass.

### Phase 5 — Reconciler (Days 35–42)
- Port hardened reconciler logic from `v5/position_reconciler.py`.
- Treat broker position as truth; emit deltas.
- Preserve emergency-flatten cooldown, suspect window, and phantom-duplicate release.
- **Deliverable:** Simulator can inject drift; kernel detects and repairs or flattens.

### Phase 6 — Risk & Capacity (Days 43–48)
- `risk/guard.py`: daily loss, max drawdown, kill switch, session times.
- `risk/capacity.py`: `max_contracts`, per-symbol caps, per-strategy budgets, prop-firm sizing rules.
- **Deliverable:** Capacity blocks over-size orders; risk guard halts on daily loss.

### Phase 7 — Multi-Account & Strategy Stack (Days 49–58)
- `account/registry.py`, `account/capacity.py`, `strategy/slot.py`.
- Run multiple strategies on one account and one strategy across multiple accounts.
- Command routing and sync modes.
- **Deliverable:** Two strategies trade one account without double-counting capacity.

### Phase 8 — Migration of v5 ORB (Days 59–68)
- Replace `v5/order_executor.py`, `position_reconciler.py`, and orchestration loop with the kernel.
- Keep ORB math in a thin `StrategyAdapter`.
- Run paper parity vs legacy v5.
- **Deliverable:** v5 ORB runs on kernel in paper mode.

### Phase 9 — Migration of Nitro CRT (Days 69–76)
- Same as Phase 8 for Nitro CRT.
- Add the missing reconciler path.
- **Deliverable:** Nitro CRT runs on kernel in paper mode.

### Phase 10 — Dashboard & API Key Management (Days 77–86) ✅ DONE
- FastAPI control plane exposing account CRUD, strategy wiring, API key rotation, live monitor, kill switch.
- Encrypted credential store; kernel reloads keys without restart.
- Minimal web UI (React or plain HTML/JS) for hook/unhook and monitoring.
- **Deliverable:** Operator can add accounts, rotate keys, and attach/detach strategies through the dashboard.
- **Status:** Control plane (`control_plane/`) with Fernet `CredentialStore`, `WiringRegistry` and FastAPI `api.py`; static dashboard at `docs/index.html` deployed to GitHub Pages (`https://akpan-byte.github.io/execution-kernel/`), CORS-enabled API.

### Phase 11 — Hardening & Property Tests (Days 87–96) ✅ DONE
- Hypothesis/state-machine tests for order lifecycle, reconciliation, capacity.
- Chaos tests: dropped events, stale snapshots, duplicate intents, restart mid-trade.
- Latency profiling and hot-path optimization.
- **Deliverable:** 90%+ coverage; no known critical race conditions.
- **Status:** `tests/unit/test_hardening.py` (14 Hypothesis property + chaos + restart tests).

### Phase 12 — Full End-to-End QA (Days 97–106) ✅ DONE
- **Dry-run mass test:** Run all strategies against the simulator with historical data and injected failure scenarios. Verify no hallucinated fills, no capacity overruns, no PnL drift.
- **Live-account mass test:** Run a controlled live test on a small Topstep evaluation account with minimal size. Compare every internal state change to broker-reported fills/positions. Confirm dashboard monitoring and kill switch work under live conditions.
- **Deliverable:** Signed-off kernel ready for production sizing.
- **Status:** Dry-run E2E covered (`tests/unit/test_e2e_dry_run.py`, clean-room script passes 5/5); QA swarm: 1,684/1,684 non-flaky passes, all discrepancy/risk-guard findings fixed. Live-account burn-in remains, per runbook §7.

### Phase 13 — Documentation & Runbooks (Days 107–110) ✅ DONE
- Operator runbook: start/stop, recover from crash, verify state, emergency flatten.
- Strategy author guide: how to write a `StrategyAdapter`.
- Migration guide for future brokers.
- **Deliverable:** Docs merged; code ready for live pilot.
- **Status:** `docs/operator_runbook.md`, `docs/strategy_migration_runbook.md`, living knowledge graph with update-enforcement (pre-commit hook + CI).

## 10. Time Estimate

| Scope | Calendar Time (focused full-time effort) |
|---|---|
| **MVP** — single account, ProjectX, multi-TP/SL, trailing stop, reentry, v5 + Nitro migration, paper parity | **8–10 weeks** |
| **MVP + dashboard + API key rotation** | **10–12 weeks** |
| **Full vision** — multi-account sync, multi-strategy stacks, Tradovate/Rithmic adapters, indicator-driven exits, dashboard, full E2E QA | **4–6 months** |

These estimates assume one senior engineer working primarily on this. Using a swarm of agents can compress calendar time for the read/analysis/migration phases, but the design, testing, and live-burn-in cannot be safely rushed. After each phase, the QA agents will re-run the full test suite and report blockers before the next phase starts.

## 11. Deferred Capabilities (acknowledged, not built now)

### 11.1 VPS / VPN / Proxy automation
- The user notes that VPS/VPN/proxy infrastructure can be obtained when needed.
- The kernel will be built so that broker adapters connect through configurable endpoints, but no proxy orchestration, IP rotation, or remote-deployment automation will be implemented in this phase.
- When ready, the deferred work will be: endpoint proxy configuration, deployment scripts, and compliance-aware routing per prop firm.

### 11.2 Multi-profile automation on the same prop firm
- Running one strategy across multiple profiles/accounts on the same prop firm is also deferred.
- The kernel’s account/account-group abstraction is being designed to support this later, but implementation and testing of same-firm multi-profile orchestration will wait for explicit future instruction.

## 12. Risks & Mitigations

| Risk | Mitigation |
|---|---|
| Migration breaks existing live bots | Keep legacy `v5/` and `nitro_crt/` untouched until kernel versions pass paper parity. Use git worktrees. |
| Topstep API changes / field parse errors | Isolate SDK quirks inside `broker/projectx.py`; keep kernel types pure. Add SDK response fuzz tests. |
| OCO double-fill race | Use broker-native OCO when available; otherwise kernel-side survivor cancel with double-fill flatten fallback. Test in simulator. |
| Multi-strategy capacity overfill | Capacity allocator queries broker truth before every placement; rejects if account would exceed max contracts. |
| Restart mid-trade loses state | Event journal + periodic snapshots; on restart, replay journal and reconcile with broker. |
| Latency in Python | Profile first. If needed, rewrite event serialization or order-book parsing in Rust/Cython; keep strategy interface Python. |
| Topstep compliance (VPS/LFA restrictions) | Run on local/VPS only where allowed; design webhook fallback for restricted stages. Document compliance in runbook. |

## 13. Reuse vs Build

**Reuse (do not rewrite):
- `project-x-py` as the ProjectX/TopstepX transport.
- `async_rithmic` as the future Rithmic transport.
- Architectural patterns from NautilusTrader, VeighNa, and Hummingbot.
- Existing `v5/order_executor.py` and `position_reconciler.py` hardening logic.

**Build from scratch:**
- Broker-agnostic adapter interface and event model.
- Multi-account / multi-strategy orchestration.
- Multi-TP/SL/reentry/trailing stop engine.
- Unified reconciler and risk/capacity module.
- Tradovate adapter (no mature MIT Python client exists).

## 14. Next Immediate Step

If approved, start **Phase 0 + Phase 1** immediately: create the `execution_kernel` package, define the core types/interfaces, and extract the hardened ProjectX adapter from `v5/order_executor.py` behind the new `BrokerAdapter` interface.
