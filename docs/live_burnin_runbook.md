# Live Burn-In Runbook — Execution Kernel

<!-- CHANGE_SUMMARY
2026-08-09  opencode
  - Added live burn-in runbook: scripts/run_live.py entrypoint, EK_* env
    config, deployment target (this VM, not Dublin VPS), startup/shutdown,
    reconcile verification, kill switch, comparison protocol vs legacy
    engines, and the later dedicated-VM migration path.
WHY: Phase 13 deliverable — prove the kernel at least ties the best legacy
     single-strategy engine. Operators need exactly one document for the
     live burn-in.
-->

This runbook covers the **live burn-in**: running the kernel against a real
ProjectX broker on a small eval account and comparing it to the best legacy
strategy. It complements `operator_runbook.md`, which covers the paper loop and
control plane.

## 1. Why a burn-in

The kernel has **never touched a live broker**. Before any real capital is at
risk:

1. Prove the `ProjectXAdapter` → kernel loop works end-to-end (place, fill,
   reconcile, flatten) on a **small eval account**.
2. Verify risk caps, kill switch, and the dashboard behave live.
3. Establish a comparison protocol so we can honestly say whether the kernel
   ties or beats the best legacy single-strategy engine (v5/Nitro).

Burn-in runs on **this VM** today. A dedicated trading VM comes later; the
kernel code does not change for that move — only the host.

## 2. Entrypoint

```bash
python3 scripts/run_live.py --dry-run            # paper, synthetic bars + dashboard
python3 scripts/run_live.py --no-dashboard      # run without the HTTP API
python3 scripts/run_live.py                      # live — requires EK_* + ProjectX creds
```

`--dry-run` is the default guard: it uses `PaperBrokerAdapter` with synthetic
ORB bars (a proven parity sequence) so a new operator watches the whole loop
trade without touching a broker. The live path swaps in
`ProjectXAdapter` via `TradingSuite.create` and uses a real market-data feed
(`EK_FEED`).

## 3. Configuration (env vars)

| Variable | Default | Meaning |
|---|---|---|
| `EK_SYMBOL` | `MNQ` | Contract symbol |
| `EK_STRATEGY` | `orb_v5` | Adapter: `orb_v5` or `nitro_crt` |
| `EK_ACCOUNT` | `burnin` | Account id for slots / credentials |
| `EK_MAX_SIZE` | `1` | Max contracts per symbol / global |
| `EK_MAX_ENTRIES` | `12` | ORB re-entries |
| `EK_MAX_DAILY_LOSS` | `250` | RiskGuard daily loss floor (USD) |
| `EK_MAX_DRAWDOWN_PCT` | `15.0` | RiskGuard drawdown % floor |
| `EK_RECONCILE_INTERVAL` | `60` | Periodic reconcile seconds |
| `EK_API_HOST` | `0.0.0.0` | Dashboard bind host |
| `EK_API_PORT` | `8000` | Dashboard port |
| `EK_DATA_DIR` | `./burnin_data` | Kernel + credential store dir |
| `EK_FEED` | (see below) | Live market-data feed name |

ProjectX auth comes from the standard env vars the SDK already reads
(`PROJECT_X_API_KEY`, `PROJECT_X_USERNAME`, optional
`PROJECT_X_ACCOUNT_NAME`, plus `PROJECTX_*` URL/timeout). **Credentials live
in env, never in code.** The kernel also stores them in the Fernet-encrypted
credential store under `<data_dir>/credentials/`.

## 4. Startup

```bash
cd live-bots/execution_kernel
export PROJECT_X_API_KEY=... PROJECT_X_USERNAME=...
python3 scripts/run_live.py
```

The script:

1. Builds `KernelConfig`, `RiskGuard(max_daily_loss=..., max_drawdown_pct=...)`,
   and `RiskCapacity(max_contracts_per_symbol={sym:max_size},
   max_contracts_global=max_size)`.
2. Creates a `ControlPlane` with the on-disk credential store and binds the
   account to the ProjectX adapter (or paper broker in `--dry-run`).
3. Hooks the selected strategy and starts a `KernelRunner`.
4. Runs a **startup reconcile** immediately, then every `EK_RECONCILE_INTERVAL`
   seconds.
5. Serves `uvicorn` `build_control_plane_app` in-process on
   `EK_API_HOST:EK_API_PORT` unless `--no-dashboard`.

Expected log flow on a healthy start: adapter connect → startup reconcile
(expect zero discrepancies) → first bars → entries as the ORB triggers.

## 5. Dashboard

- `GET /health` → `{"ok": true, "kernel": ...}`
- `GET /monitor` → kernel id, accounts, slots (`slot_id`, `state`, `qty`),
  kill switch, daily realized loss, equity, wiring, health
- `POST /killswitch/activate` → `{"ok": true, "kill_switch": true, "at": ...}`
- `POST /killswitch/reset` → back to live
- `GET /wiring` → which strategy is hooked to which account/symbol

Smoke: `curl http://127.0.0.1:8000/health` before relying on the dashboard.

## 6. Reconciliation

On startup and every `EK_RECONCILE_INTERVAL` seconds the kernel diffs broker
positions/orders against kernel slots:

- `GHOST_POSITION` — broker holds a position the kernel doesn't know.
- `POSITION_QTY` / `POSITION_DIRECTION` — drift.
- `MISSING_ORDER` — a working order the kernel never placed.

Expected steady-state output: `reconcile clean` (no discrepancies). Any
finding must be resolved (flatten + re-register) before entries resume.

## 7. Kill switch and risk caps

- Caps are set at startup: `max_contracts_per_symbol={symbol:max_size}` and
  `max_contracts_global=max_size`. Raising `EK_MAX_SIZE` requires restart.
- `risk_guard.check_pre_order()` runs before every `EnterPosition`; daily-loss
  and drawdown floors halt entries automatically.
- Manual halt: `POST /killswitch/activate` (kernel-wide) or SIGINT/SIGTERM —
  those stop the runner and start shutdown (dashboard stops after in-flight
  fills).

## 8. Comparison protocol vs legacy engines

The objective is: **does the kernel trade at least as well as the best legacy
single-strategy engine?**

1. Run the legacy engine (v5/Nitro) on the same symbol/account window and
   record its PnL, win rate, contracts, and drawdown.
2. Run the kernel on the **same** symbol/account window with the **same**
   strategy parameters.
3. Compare on equal footing: same fee model, same max_size, same entries,
   same daily loss floor. The kernel's reconcile/dedup overhead should be a
   few ms — not a switching cost.
4. A tie is a pass for burn-in; a loss must be explained (execution latency,
   adapter semantics, bar-source differences) before prescribing live
   capital.

## 9. Shutdown

SIGINT/SIGTERM:

1. Runner stops accepting bars.
2. In-flight fills are allowed to land (see `operator_runbook.md` §5).
3. Dashboard stops after a final `dashboard stopped` log line.
4. Reconcile task cancels after its current pass.

On next startup, the startup reconcile picks up any position the broker still
holds.

## 10. Later: dedicated VM migration

The current plan is burn-in on this VM; a dedicated trading VM comes later.

- The kernel git repo (`execution-kernel`) and `scripts/run_live.py` move as
 -is; only host DNS/firewall change.
- Re-run reconciliation + a `--dry-run` smoke on the new host before any live
  order.
- Keep the dashboard bind at `0.0.0.0` only if the network is trusted; use
  `127.0.0.1` + SSH tunnel for anything else.