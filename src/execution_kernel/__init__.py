# CHANGE_SUMMARY
# 2026-08-09  kilo
#   - Created execution_kernel public API surface for Phase 0.
#   - Re-exports core types, events, interfaces, config, journal, and audit.
# 2026-08-09  coder
#   - Re-exported QuoteEvent and BarEvent for market-data streaming.
# WHY: Consumers should be able to import everything they need from the top-level
#      package while the internal module layout remains flexible.

"""Execution Kernel — broker/prop-firm-agnostic futures trading execution core.

This package is the single source of truth for order lifecycle, position state,
and PnL, driven 100% by broker-authoritative events. It is intentionally
broker-agnostic: SDK-specific logic lives in the ``broker/`` and ``feed/``
subpackages, while the types, events, interfaces, and journal remain pure
Python with no external SDK imports.
"""

from __future__ import annotations

# Core types (pure-Python, no SDK imports).
from execution_kernel.types import (
    AccountId,
    AccountSnapshot,
    Bar,
    ContractId,
    Direction,
    Fill,
    FillId,
    OrderId,
    OrderStatus,
    OrderType,
    Position,
    PositionSnapshot,
    Price,
    Quantity,
    Quote,
    RiskCheck,
    Side,
    Symbol,
    TimeInForce,
    WorkingOrder,
)

# Event model (pure-Python).
from execution_kernel.events import (
    AccountSnapshotReceived,
    BarEvent,
    BrokerEvent,
    ConnectionLost,
    Event,
    KernelEvent,
    OrderAcked,
    OrderCancelled,
    OrderFilled,
    OrderRejected,
    OrderStatusUpdated,
    OrderSubmitted,
    PositionSnapshotReceived,
    QuoteEvent,
    StrategyEvent,
)

# Abstract interfaces (pure-Python).
from execution_kernel.interfaces import (
    BrokerAdapter,
    CancelResult,
    CloseResult,
    MarketDataAdapter,
    ModifyResult,
    OrderIntent,
    OrderResult,
    OrderUpdate,
    StrategyAdapter,
    StrategyContext,
    SubscribeResult,
)

# Configuration and journal (pure-Python).
from execution_kernel.config import ConfigValidationError, KernelConfig
from execution_kernel.journal import EventJournal, JournalError, JournalRecord, Snapshot

# Audit logging.
from execution_kernel.audit import AuditLogger
from execution_kernel.logging.audit import AuditLogger as LoggingAuditLogger

# Main orchestrator and strategy-facing port.
from execution_kernel.kernel import ExecutionKernel
from execution_kernel.strategy_port import StrategyPort

# Account model.
from execution_kernel.account.account import Account, AccountGroup
from execution_kernel.account.capacity import CapacityAllocator
from execution_kernel.account.registry import AccountRegistry

# Broker adapters.
from execution_kernel.broker.adapter import BrokerAdapter as BrokerAdapterBase
from execution_kernel.broker.paper import PaperBrokerAdapter
from execution_kernel.broker.projectx import ProjectXAdapter
from execution_kernel.broker.rithmic import RithmicAdapter
from execution_kernel.broker.tradovate import TradovateAdapter

# Market data feeds.
from execution_kernel.feed.adapter import MarketDataAdapter as MarketDataAdapterBase
from execution_kernel.feed.projectx_feed import ProjectXFeedAdapter

# Lifecycle managers.
from execution_kernel.lifecycle.fill_detector import FillDetector
from execution_kernel.lifecycle.oco_registry import OCORegistry
from execution_kernel.lifecycle.order_manager import OrderManager
from execution_kernel.lifecycle.position_manager import PositionManager
from execution_kernel.lifecycle.reconciler import Reconciler
from execution_kernel.lifecycle.stop_sync import StopSyncEngine

# Risk and capacity.
from execution_kernel.risk.capacity import RiskCapacity
from execution_kernel.risk.guard import RiskGuard

# Strategy adapters and commands.
from execution_kernel.strategy.adapter import StrategyAdapter as StrategyAdapterBase
from execution_kernel.strategy.commands import (
    EnterPosition,
    FlattenSlot,
    ModifyStops,
    ScaleIn,
    StrategyCommand,
)
from execution_kernel.strategy.context import KernelContext
from execution_kernel.strategy.nitro_crt import NitroCrtAdapter
from execution_kernel.strategy.orb_v5 import OrbTFTuning, OrbV5Adapter
from execution_kernel.strategy.slot import StrategySlot

# Operational runner / replay feeder.
from execution_kernel.runner import BarFeeder, KernelRunner

__version__ = "0.1.0"

__all__ = [
    # Meta
    "__version__",
    # Types
    "AccountId",
    "AccountSnapshot",
    "Bar",
    "ContractId",
    "Direction",
    "Fill",
    "FillId",
    "OrderId",
    "OrderStatus",
    "OrderType",
    "Position",
    "PositionSnapshot",
    "Price",
    "Quantity",
    "Quote",
    "RiskCheck",
    "Side",
    "Symbol",
    "TimeInForce",
    "WorkingOrder",
    # Events
    "AccountSnapshotReceived",
    "BarEvent",
    "BrokerEvent",
    "ConnectionLost",
    "Event",
    "KernelEvent",
    "OrderAcked",
    "OrderCancelled",
    "OrderFilled",
    "OrderRejected",
    "OrderStatusUpdated",
    "OrderSubmitted",
    "PositionSnapshotReceived",
    "QuoteEvent",
    "StrategyEvent",
    # Interfaces
    "BrokerAdapter",
    "BrokerAdapterBase",
    "CancelResult",
    "CloseResult",
    "MarketDataAdapter",
    "MarketDataAdapterBase",
    "ModifyResult",
    "OrderIntent",
    "OrderResult",
    "OrderUpdate",
    "StrategyAdapter",
    "StrategyAdapterBase",
    "StrategyContext",
    "SubscribeResult",
    # Config / journal / audit
    "ConfigValidationError",
    "KernelConfig",
    "EventJournal",
    "JournalError",
    "JournalRecord",
    "Snapshot",
    "AuditLogger",
    "LoggingAuditLogger",
    # Kernel / port
    "ExecutionKernel",
    "StrategyPort",
    # Account
    "Account",
    "AccountGroup",
    "AccountRegistry",
    "CapacityAllocator",
    # Broker adapters
    "PaperBrokerAdapter",
    "ProjectXAdapter",
    "RithmicAdapter",
    "TradovateAdapter",
    # Feeds
    "ProjectXFeedAdapter",
    # Lifecycle
    "FillDetector",
    "OCORegistry",
    "OrderManager",
    "PositionManager",
    "Reconciler",
    "StopSyncEngine",
    # Risk
    "RiskCapacity",
    "RiskGuard",
    # Strategy
    "EnterPosition",
    "FlattenSlot",
    "ModifyStops",
    "ScaleIn",
    "StrategyCommand",
    "StrategySlot",
    "KernelContext",
    "NitroCrtAdapter",
    "OrbTFTuning",
    "OrbV5Adapter",
    # Runner
    "BarFeeder",
    "KernelRunner",
]
