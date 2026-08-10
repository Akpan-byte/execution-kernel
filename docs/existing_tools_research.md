<!-- CHANGE_SUMMARY
2026-08-09  kilo
  - Created docs/existing_tools_research.md.
  - Researched open-source execution kernels and their TopstepX/ProjectX support.
WHY: Phase 1 decision support — determine whether an existing kernel can be reused/adapted
     for the broker/prop-firm-agnostic execution kernel or whether a custom build is required.
-->

# Existing Open-Source Execution Kernel Research

## Scope

This document evaluates mature open-source execution kernels and trading frameworks for
the Phase 1 broker-adapter work in `/config/projects/trading/live-bots/execution_kernel`.
The primary question is:

> Does a free/open-source kernel already support **TopstepX / ProjectX**, or can one be
> adapted without rebuilding the whole stack?

The evaluation focuses on:

- Project name and license
- Native/adaptable TopstepX support
- Multi-account / multi-strategy support
- Latency characteristics
- Fit with the kernel requirements in `PLAN.md`

## Quick Comparison

| Project | License | TopstepX / ProjectX | Multi-account | Latency profile | Recommendation |
|---|---|---|---|---|---|
| **NautilusTrader** | LGPL-3.0-or-later | ❌ No native adapter; must build one | ✅ Multi-venue/multi-account via adapters | Very low (Rust core, μs–ns event loop) | **Best architecture to copy**, but still needs a custom ProjectX adapter |
| **Hummingbot** | Apache-2.0 | ❌ No; crypto CEX/DEX only | ⚠️ One account per bot instance; multiple instances possible | Medium (Python + REST/WebSocket, exchange-limited) | Not suitable for futures prop firms |
| **QuantConnect LEAN** | Apache-2.0 | ❌ No ProjectX; Tradovate support is an open issue | ⚠️ One brokerage account per algorithm | Medium–low (C# engine; cloud 5–40 ms, broker RT 100 ms–5 s) | Good engine, but no ProjectX path; adaptation cost is high |
| **VeighNa (vn.py)** | MIT | ❌ No ProjectX; China-centric gateways + IB | ✅ Multiple gateways / portfolio sub-accounts | Medium (Python event-driven, gateway-limited) | Could adapt, but no existing ProjectX gateway |
| **Backtrader** | GPL-3.0 | ❌ No; live brokers limited to IB/Visual Chart/Oanda | ❌ One broker per `Cerebro` instance | High (Python, not latency-optimized) | Stagnant and not suitable |
| **Lumibot** | MIT (project) | ✅ Yes — ProjectX/TopstepX path (futures only) | ⚠️ One broker per strategy instance | Medium (Python; broker API dominates) | **Only turnkey free option for TopstepX**, but limited order/modify support |

_Note on licenses:_ Licenses are taken from the upstream repositories:
[NautilusTrader](https://github.com/nautechsystems/nautilus_trader),
[Hummingbot](https://github.com/hummingbot/hummingbot),
[QuantConnect/Lean](https://github.com/QuantConnect/Lean),
[VeighNa](https://github.com/vnpy/vnpy),
[Backtrader](https://raw.githubusercontent.com/mementum/backtrader/master/LICENSE).

## 1. NautilusTrader

- **License:** LGPL-3.0-or-later (copyleft, but safe for private strategies).
- **Architecture:** Rust-native event-driven core with Python as the control plane. The same
  strategy code runs in backtest, paper, and live modes.
- **Adapters:** Modular HTTP/WebSocket adapters normalize venue APIs into a unified domain model.
  Current integrations include Binance, Bybit, Coinbase, Interactive Brokers, Kraken, OKX, Databento,
  Polymarket, and others — but **no ProjectX/TopstepX adapter** is listed
  ([source](https://nautilustrader.io/docs/latest/concepts/adapters/)).
- **Multi-account:** Supported through multi-venue configuration and multiple trading-node clients.
  The engine can route orders to different venues/accounts.
- **Latency:** Lowest of the open-source options reviewed. The Rust core uses nanosecond-resolution
  timestamps and an async event loop; internal latency is microseconds. Broker network latency still
  dominates.
- **Adaptation effort:** A ProjectX adapter would have to be written (Python/Rust) using the existing
  adapter contract (`HttpClient`, `WebSocketClient`, `ExecutionClient`, `InstrumentProvider`). This is
  feasible but non-trivial and would need its own test harness against TopstepX.

## 2. Hummingbot

- **License:** Apache-2.0.
- **Architecture:** Python event-driven bot framework with exchange "connectors" and strategy scripts.
- **Connectors:** Supports 100+ crypto CEX/DEX venues (Binance, Bybit, Hyperliquid, Uniswap, etc.).
  No futures prop-firm or ProjectX connector exists.
- **Multi-account:** One account per connector per bot instance. Multiple accounts require multiple
  `hbot` instances or containers.
- **Latency:** Python + REST/WebSocket; practical latency is exchange-bound (tens to hundreds of
  milliseconds). Not optimized for sub-millisecond futures execution.
- **Adaptation effort:** Hummingbot’s connector model is crypto-centric. Writing a ProjectX futures
  connector would be a large departure from the existing codebase and community focus.

## 3. QuantConnect LEAN

- **License:** Apache-2.0.
- **Architecture:** Event-driven C# engine with Python and C# algorithm APIs. Supports equities,
  futures, options, forex, and crypto.
- **Brokerages:** Native live brokerages include Interactive Brokers, Tradier, OANDA, Coinbase,
  Binance, Kraken, etc. **No ProjectX adapter is available.** A community issue requests Tradovate
  futures brokerage support (relevant to many prop firms), but it is not merged into core LEAN
  ([GitHub issue #9136](https://github.com/QuantConnect/lean/issues/9136)).
- **Multi-account:** LEAN runs one algorithm against one brokerage account. Multiple accounts require
  multiple algorithm deployments.
- **Latency:** QuantConnect reports 5–40 ms data latency for US equities in cloud; broker round-trips
  are typically 100 ms–5 s depending on routing. Self-hosted colocated deployments can get under 1 ms
  ([source](https://www.quantconnect.com/docs/v2/writing-algorithms/live-trading/data-providers)).
- **Adaptation effort:** A full ProjectX brokerage plugin would require C# REST/WebSocket clients,
  order/position models, and symbol mapping. LEAN’s monolithic .NET ecosystem makes this a heavier
  adaptation than a Python adapter.

## 4. VeighNa (vn.py)

- **License:** MIT.
- **Architecture:** Python event-driven quant trading framework with gateway plugins. Popular in
  Chinese futures markets and increasingly used overseas via Interactive Brokers.
- **Gateways:** CTP, XTP, IB, Tap, DA, RQData, etc. **No ProjectX/TopstepX gateway** exists.
- **Multi-account:** Supports multiple gateways and portfolio sub-accounts via the
  `portfolio_manager` and `rpc_service` modules.
- **Latency:** Python event loop + gateway API latency; not ultra-low-latency but acceptable for
  intraday strategies.
- **Adaptation effort:** A new gateway could wrap `project-x-py`, but there is no community momentum
  around US prop-firm gateways and the project’s primary ecosystem is China domestic futures.

## 5. Backtrader

- **License:** GPL-3.0.
- **Architecture:** Lightweight Python backtesting and live-trading framework.
- **Live brokers:** Only Interactive Brokers, Visual Chart, and Oanda are supported
  ([source](https://www.backtrader.com/docu/live/live/)). No ProjectX support.
- **Multi-account:** One broker instance per `Cerebro`; multiple strategies can share the broker but
  not independent accounts.
- **Latency:** High by design; Python-only and not optimized for low-latency execution.
- **Adaptation effort:** The project is effectively stagnant (last release 1.9.78.123 in April 2023)
  and not a viable foundation for a production prop-firm kernel.

## 6. Lumibot — The One Turnkey TopstepX Option

- **License:** MIT (the Lumibot project).
- **Architecture:** Python algorithmic trading framework with broker adapters and backtesting.
- **TopstepX support:** Lumibot has a documented **ProjectX / TopstepX path** for futures trading.
  It auto-detects credentials from environment variables (`PROJECTX_TOPSTEPX_API_KEY`,
  `PROJECTX_TOPSTEPX_USERNAME`, `PROJECTX_TOPSTEPX_PREFERRED_ACCOUNT_NAME`) and supports market,
  limit, and stop orders on CME micro/standard contracts
  ([source](https://lumibot.lumiwealth.com/brokers.projectx.html)).
- **Multi-account:** One broker per strategy instance; multiple accounts require multiple strategy
  processes.
- **Latency:** Python + ProjectX REST/WebSocket; latency is dominated by the broker API, not the
  framework. No ultra-low-latency claims.
- **Limitations:**
  - Order modification is **not supported** — strategies must cancel and replace.
  - No native multi-TP/multi-SL bracket engine; must be built in strategy code.
  - No advanced reconciler or prop-firm capacity guard beyond what the broker enforces.

## 7. `project-x-py` — Transport SDK, Not a Kernel

- [project-x-py](https://github.com/TexasCoding/project-x-py) is an async Python SDK for the ProjectX
  gateway API. It provides the raw REST/WebSocket primitives but does **not** provide order lifecycle
  management, position reconciliation, risk/capacity rules, or multi-account orchestration.
- It is the right transport layer to use inside a custom adapter, exactly as planned in
  `PLAN.md` §13.

## Recommendation

**Do not switch to an existing open-source kernel.**

- The only free tool with turnkey TopstepX support is **Lumibot**, and it is too limited for the
  kernel requirements: no order modification, no native multi-TP/multi-SL engine, no multi-account
  orchestration, and no broker-authoritative reconciler.
- **NautilusTrader** is the strongest architectural reference — its adapter model, event sourcing,
  Rust/Python split, and multi-venue design closely match the kernel goals. However, it still lacks
  a ProjectX adapter, so adopting it would require writing and maintaining that adapter inside a
  large foreign codebase.
- **QuantConnect LEAN** and **VeighNa** are competent engines but have no ProjectX path and would
  need a full brokerage/gateway plugin.
- **Hummingbot** and **Backtrader** are not appropriate for this use case.

**Recommended path:** Continue building the custom `execution_kernel` as specified in `PLAN.md`,
using `project-x-py` as the transport layer and borrowing adapter/lifecycle patterns from
NautilusTrader. This keeps full control over the TopstepX-specific quirks (OCO brackets, position
bracket migration, capacity rules) while preserving the option to upstream a NautilusTrader adapter
later once the ProjectX integration is hardened.
