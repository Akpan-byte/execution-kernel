# Execution Kernel — Knowledge Graph

This file is the living map of the `execution_kernel` project and its place in
the broader AkpanBrain agent-mesh / trading system. **Update it whenever you
add, remove, or materially change a component, data flow, or external
integration.** See [`knowledge_graph_update_guide.md`](knowledge_graph_update_guide.md)
for the update protocol.

## High-level system context

```mermaid
flowchart TB
    subgraph Mesh["AkpanBrain agent mesh"]
        Hermes["Hermes (main orchestrator)"]
        Nullclaw["Nullclaw (parallel grunt worker)"]
        OpenCode["OpenCode (this session)"]
        Others["Claude Code / Codex / JCode / Kilo ..."]
    end

    subgraph Memory["Durable memory"]
        BrainAPI["Brain API :8199"]
        SQLite[(SQLite episodic store)]
        Semantic[(semantic memory)]
    end

    subgraph Kernel["execution_kernel"]
        CP["Control Plane API :5010"]
        EK["ExecutionKernel"]
        Runner["KernelRunner / BarFeeder"]
        Strategies["StrategyAdapters"]
        BrokerAdapters["BrokerAdapters"]
        Journal["EventJournal"]
    end

    subgraph External["External markets & infra"]
        PM["Polymarket CLOB"]
        PX["ProjectX / Rithmic / Tradovate"]
        HL["Hyperliquid"]
        Drive["Google Drive (backup)"]
        VM["This VM (burn-in host now; dedicated VM later)"]
    end

    Mesh -->|delegates / monitors| Kernel
    Kernel -->|reads/writes| BrainAPI
    BrainAPI --> SQLite
    BrainAPI --> Semantic
    EK --> Journal
    Runner --> EK
    Strategies --> Runner
    BrokerAdapters --> EK
    EK --> BrokerAdapters
    BrokerAdapters -->|paper / live| PX
    BrokerAdapters -->|live crypto| HL
    BrokerAdapters -->|live prediction| PM
    Kernel -->|data backup| Drive
    Kernel -.->|burn-in on| this VM["This VM (burn-in host)"]
    CP -->|serves| Dashboard["GitHub Pages dashboard"]
```

## Node inventory

### External systems

| Node | Role | Interfaces |
|------|------|------------|
| AkpanBrain mesh | Multi-agent coordination layer; agents delegate tasks and log to shared memory. | Brain API, `brain log/remember/recall` |
| Brain API (`localhost:8199`) | Episodic + semantic memory gateway. | `agent_log.py`, `brain` CLI |
| Dublin VPS (`192.3.67.109:22822`) | Production host for data collectors. Live kernel burn-in runs on **this VM** instead; a dedicated trading VM comes later. | SSH, systemd, Docker |
| Polymarket CLOB | Prediction-market order book for UP/DOWN contracts. | HTTP CLOB API |
| ProjectX / Rithmic / Tradovate | Futures / CEX broker backends. | SDK adapters |
| Hyperliquid | Crypto perpetuals exchange. | REST/WS |
| Google Drive | Off-site backup for data, configs, execution layer. | `rclone` |
| GitHub (`Akpan-byte/execution-kernel`) | Source control, issue tracking, Pages dashboard. | `git`, `gh` |

### Core kernel components

| Component | File | Responsibility |
|-----------|------|----------------|
| `ExecutionKernel` | `src/execution_kernel/kernel.py` | Top-level orchestrator: command dispatch, fill ingestion, reconciliation, risk wiring. |
| `AccountRegistry` | `src/execution_kernel/account/registry.py` | Register accounts, bind adapters, resolve account targets. |
| `OrderManager` | `src/execution_kernel/lifecycle/order_manager.py` | Idempotent order placement, working-order book, OCO pair registration. |
| `PositionManager` | `src/execution_kernel/lifecycle/position_manager.py` | Per-slot qty/avg-entry/realized-PnL tracking from fills. |
| `FillDetector` | `src/execution_kernel/lifecycle/fill_detector.py` | Deduplicate fills by `fill_id`. |
| `OCORegistry` | `src/execution_kernel/lifecycle/oco_registry.py` | Map orders to their OCO siblings. |
| `StopSyncEngine` | `src/execution_kernel/lifecycle/stop_sync.py` | Track stop/target plans, emit `StopAction`s on price breaches. |
| `Reconciler` | `src/execution_kernel/lifecycle/reconciler.py` | Diff internal slots/orders against broker truth. |
| `EventJournal` | `src/execution_kernel/journal.py` | Append-only JSONL event log + periodic snapshots for restart recovery. |
| `RiskGuard` | `src/execution_kernel/risk/guard.py` | Daily-loss / drawdown / kill-switch logic. |
| `RiskCapacity` | `src/execution_kernel/risk/capacity.py` | Per-symbol and global contract caps. |
| `StrategySlot` | `src/execution_kernel/strategy/slot.py` | Per-(account, symbol, tag) state machine: FLAT→ENTERING→WORKING→FLATTENING. |
| `ControlPlane` | `src/execution_kernel/control_plane/plane.py` | Operator facade: accounts, wiring, credentials, kill switch, monitor. |
| `CredentialStore` | `src/execution_kernel/control_plane/credentials.py` | Fernet-encrypted broker credential storage. |
| `WiringRegistry` | `src/execution_kernel/control_plane/wiring.py` | Strategy↔account↔symbol enablement map. |
| `FastAPI app` | `src/execution_kernel/control_plane/api.py` | REST endpoints consumed by dashboard and operators. |

### Adapters and runners

| Component | File | Responsibility |
|-----------|------|----------------|
| `BrokerAdapter` (ABC) | `src/execution_kernel/broker/adapter.py` | Canonical broker interface: place/cancel/modify/close, positions, orders, events. |
| `PaperBrokerAdapter` | `src/execution_kernel/broker/paper.py` | Simulated broker for paper tests and dry runs. |
| `ProjectXAdapter` | `src/execution_kernel/broker/projectx.py` | ProjectX SDK transport. |
| `RithmicAdapter` / `TradovateAdapter` | `src/execution_kernel/broker/rithmic.py`, `tradovate.py` | Stub adapters for future brokers. |
| `StrategyAdapter` (ABC) | `src/execution_kernel/interfaces.py` | Strategy contract: `on_bar`, `on_quote`, `on_fill`, `on_position_update`. |
| `OrbV5Adapter` | `src/execution_kernel/strategy/orb_v5.py` | Opening-range breakout with trailing stop and re-entry. |
| `NitroCrtAdapter` | `src/execution_kernel/strategy/nitro_crt.py` | Nitro CRT strategy adapter. |
| `KernelRunner` | `src/execution_kernel/runner.py` | Operational loop wiring feed → strategies → kernel → broker events. |
| `BarFeeder` | `src/execution_kernel/runner.py` | Replay historical bars for backtests / paper parity. |
| `ProjectXFeedAdapter` | `src/execution_kernel/feed/projectx_feed.py` | Live market-data feed. |

### Dashboard & operations

| Component | Location | Responsibility |
|-----------|----------|----------------|
| Static dashboard | `docs/index.html` | GitHub Pages UI polling the Control Plane API. |
| Burn-in entrypoint | `scripts/run_live.py` | `--dry-run`/`--no-dashboard` flags + `EK_*` env config; live ProjectX via `TradingSuite.create` vs paper dry-run; startup + periodic reconcile; risk caps; kill switch; in-process uvicorn dashboard. |
| Burn-in runbook | `docs/live_burnin_runbook.md` | Operators handle live burn-in: env setup, startup/shutdown, reconcile verification, kill switch, comparison protocol vs legacy engines, dedicated-VM migration. |
| Pages workflow | `.github/workflows/pages.yml` | Deploys `docs/` to GitHub Pages on every push. |
| Sync script | `scripts/sync-to-github.sh` | Local cron helper to commit + push changes. |
| Knowledge graph | `docs/knowledge_graph.md` | This file. |

## Edge inventory (data / control flows)

| Source | Relation | Target | Notes |
|--------|----------|--------|-------|
| `KernelRunner` | drives bars/quotes into | `StrategyAdapter` | Produces `StrategyCommand` lists. |
| `StrategyAdapter` | submits | `EnterPosition` / `ScaleIn` / `ModifyStops` / `FlattenSlot` | Immutable commands. |
| `ExecutionKernel.execute_command` | dispatches to | `_cmd_enter`, `_cmd_scale_in`, `_cmd_modify_stops`, `_cmd_flatten` | Risk + capacity pre-checks first. |
| `ExecutionKernel` | places orders via | `OrderManager` | `OrderManager` delegates to broker adapter. |
| `ExecutionKernel` | tracks positions via | `PositionManager` | Not currently authoritative; `StrategySlot` is. |
| `BrokerAdapter` | emits | `BrokerEvent` | `OrderAck`, `OrderFilled`, `BrokerFillEvent`, etc. |
| `ExecutionKernel.on_broker_event` | routes fills to | `ExecutionKernel.on_fill` | Also feeds equity snapshots to `RiskGuard`. |
| `ExecutionKernel.on_fill` | updates | `StrategySlot` | Stale-fill guard prevents resurrection. |
| `ExecutionKernel.on_fill` | records PnL with | `RiskGuard` | Daily-loss kill-switch trips automatically. |
| `ExecutionKernel` | snapshots state to | `EventJournal` | On restart, replay from snapshot + deltas. |
| `ExecutionKernel.reconcile` | diffs against | broker adapter positions/orders | Detects `POSITION_QTY`, `MISSING_ORDER`, `GHOST_POSITION`. |
| `ControlPlane` | reads/writes | `ExecutionKernel` | Narrow operator facade. |
| `FastAPI app` | exposes | `ControlPlane` | REST + CORS for dashboard. |
| Static dashboard | polls | FastAPI `/health`, `/monitor`, `/accounts`, `/wiring` | Updates every 5s. |
| Mesh agents | log actions to | Brain API | Every non-trivial change is durable. |

## Files-to-components matrix

| File | Components defined | Tests |
|------|-------------------|-------|
| `src/execution_kernel/kernel.py` | `ExecutionKernel` | `tests/unit/test_kernel_orchestrator.py`, `tests/unit/test_qa_regressions.py` |
| `src/execution_kernel/account/*.py` | `Account`, `AccountGroup`, `AccountRegistry` | `tests/unit/test_account*.py` |
| `src/execution_kernel/lifecycle/*.py` | `OrderManager`, `PositionManager`, `FillDetector`, `OCORegistry`, `StopSyncEngine`, `Reconciler` | `tests/unit/test_lifecycle*.py`, `tests/unit/test_reconciler*.py` |
| `src/execution_kernel/risk/*.py` | `RiskGuard`, `RiskCapacity` | `tests/unit/test_risk*.py` |
| `src/execution_kernel/strategy/slot.py` | `StrategySlot` | `tests/unit/test_strategy_slot*.py` |
| `src/execution_kernel/strategy/orb_v5.py` | `OrbV5Adapter` | `tests/unit/test_paper_parity_orb.py` |
| `src/execution_kernel/strategy/nitro_crt.py` | `NitroCrtAdapter` | `tests/unit/test_paper_parity_crt.py` |
| `src/execution_kernel/broker/paper.py` | `PaperBrokerAdapter` | `tests/unit/test_broker_paper.py` |
| `src/execution_kernel/control_plane/*.py` | `ControlPlane`, `CredentialStore`, `WiringRegistry`, FastAPI app | `tests/unit/test_control_plane.py` |
| `src/execution_kernel/journal.py` | `EventJournal` | `tests/unit/test_journal*.py` |

## Change log of this graph

- **2026-08-09** — OpenCode created initial knowledge graph covering the
  execution kernel, AkpanBrain mesh, external markets, and dashboard.
