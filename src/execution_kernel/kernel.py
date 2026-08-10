# CHANGE_SUMMARY
# 2026-08-09  kilo
#   - Created execution_kernel.kernel stub for the main orchestrator.
# WHY: The ExecutionKernel is the top-level object strategies interact with;
#      defining the class now lets other modules import it.
#
# 2026-08-09  opencode
#   - Replaced the frozen dataclass stub with a working orchestrator.
#   - Wires AccountRegistry, OrderManager, PositionManager, FillDetector,
#     StopSyncEngine, RiskGuard, RiskCapacity, and Reconciler into one
#     command/event loop.
#   - Adds execute_command(), on_fill(), apply_slot_stops(), and reconcile()
#     entry points that compose the Phase 2-6 components.
# WHY: The kernel must dispatch strategy commands through idempotency, risk,
#      capacity, slot state machines, and stop-sync so a live Topstep launch
#      does not reproduce the OCO race / double-fill / position-lag bugs seen
#      in the legacy v5 bots.
#
# 2026-08-09  opencode
#   - Hardened on_fill(): fills for closed/idle slots (no position, no
#     in-flight order) are dropped so a late exit-fill report after flatten
#     cannot resurrect a position. Discovered by the Phase 11 chaos test
#     test_stale_fill_after_flatten_does_not_resurrect_position.
# WHY: Stale fills must never re-open a flattened slot on a live prop account.
#
# 2026-08-09  opencode
#   - Fixed on_broker_event() fill routing: PaperBroker emits the real fill
#     inside BrokerFillEvent (events.FillEvent.fill), while the expanded
#     OrderFilled variant carries no embedded fill object. The kernel now
#     extracts .fill from events that carry one and synthesizes a lightweight
#     fill for OrderFilled-only events.
# 2026-08-09  opencode
#   - Roll back slot state on failed entry (abort_entry_attempt) and decrement
#     pending actions on failed flatten (abort_flatten_attempt). Prevents slots
#     from being stuck ENTERING or permanently busy after a broker error.
# 2026-08-09  opencode
#   - Wired RiskGuard into the event loop: fills feed realized-PnL deltas to
#     record_fill(); account snapshots feed equity to update_equity() so daily
#     loss / drawdown kill-switch trips are automatic.
#   - Passed working orders from OrderManager into reconcile() so MISSING_ORDER
#     discrepancies are actually detected.
# WHY: The QA swarm static audit identified these gaps before live deployment.

"""Main ExecutionKernel orchestrator."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from execution_kernel.account.account import Account, AccountGroup
from execution_kernel.account.registry import AccountRegistry
from execution_kernel.config import KernelConfig
from execution_kernel.events import AccountSnapshotReceived, BrokerEvent, OrderFilled
from execution_kernel.lifecycle.fill_detector import FillDetector
from execution_kernel.lifecycle.oco_registry import OCORegistry
from execution_kernel.lifecycle.order_manager import OrderManager
from execution_kernel.lifecycle.position_manager import PositionManager
from execution_kernel.lifecycle.reconciler import Reconciler
from execution_kernel.lifecycle.stop_sync import StopAction, StopSyncEngine
from execution_kernel.risk.capacity import RiskCapacity
from execution_kernel.risk.guard import RiskGuard
from execution_kernel.strategy.commands import (
    EnterPosition,
    FlattenSlot,
    ModifyStops,
    ScaleIn,
    StrategyCommand,
)
from execution_kernel.strategy.slot import SlotState, StrategySlot
from execution_kernel.types import (
    Direction,
    EntryOrderSpec,
    FillEvent,
    OrderIntent,
    OrderType,
    Side,
)

if TYPE_CHECKING:
    from execution_kernel.broker.adapter import BrokerAdapter


@dataclass(slots=True)
class ExecutionKernel:
    """Top-level orchestrator for order lifecycle, positions, and risk."""

    config: KernelConfig
    kernel_id: str = "kernel"
    registry: AccountRegistry = field(default_factory=AccountRegistry)
    order_manager: OrderManager = field(default_factory=OrderManager)
    position_manager: PositionManager = field(default_factory=PositionManager)
    fill_detector: FillDetector = field(default_factory=FillDetector)
    stop_sync: StopSyncEngine = field(default_factory=StopSyncEngine)
    risk_guard: RiskGuard = field(default_factory=RiskGuard)
    risk_capacity: RiskCapacity = field(default_factory=RiskCapacity)
    reconciler: Reconciler = field(default_factory=Reconciler)
    oco_registry: OCORegistry = field(default_factory=OCORegistry)
    _slots: dict[str, StrategySlot] = field(default_factory=dict, repr=False)

    # -- construction helpers -------------------------------------------------

    def _alloc(self, name: str) -> str:
        if not name:
            return f"{self.kernel_id}"
        return f"{self.kernel_id}:{name}"

    def register_account(self, account: Account, adapter: BrokerAdapter | None = None) -> None:
        self.registry.register_account(account, adapter)

    def register_group(self, group: AccountGroup) -> None:
        self.registry.register_group(group)

    @property
    def slots(self) -> list[StrategySlot]:
        return list(self._slots.values())

    def get_slot(self, slot_id: str) -> StrategySlot | None:
        return self._slots.get(slot_id)

    # -- slot lifecycle -------------------------------------------------------

    def ensure_slot(
        self,
        account_id: str,
        symbol: str,
        strategy_tag: str,
    ) -> StrategySlot:
        slot_id = self._alloc(f"{strategy_tag}:{symbol}")
        slot = self._slots.get(slot_id)
        if slot is None:
            slot = StrategySlot(
                slot_id=slot_id,
                account_id=account_id,
                symbol=symbol,
                strategy_tag=strategy_tag,
            )
            self._slots[slot_id] = slot
        return slot

    # -- command dispatch -----------------------------------------------------

    async def execute_command(
        self,
        command: StrategyCommand,
        *,
        slot_id: str | None = None,
        account_hint: str | None = None,
    ) -> list[dict[str, Any]]:
        """Execute a strategy command, returning a list of result dicts."""
        if isinstance(command, EnterPosition):
            return await self._cmd_enter(command, account_hint=account_hint)
        if isinstance(command, ScaleIn):
            return await self._cmd_scale_in(command, slot_id=slot_id)
        if isinstance(command, ModifyStops):
            return await self._cmd_modify_stops(command, slot_id=slot_id)
        if isinstance(command, FlattenSlot):
            return await self._cmd_flatten(command, slot_id=slot_id)
        return [{"ok": False, "error": f"Unknown command: {type(command).__name__}"}]

    async def _cmd_enter(
        self, cmd: EnterPosition, *, account_hint: str | None
    ) -> list[dict[str, Any]]:
        targets = self.registry.resolve(cmd.account)
        if account_hint and account_hint in self.registry.account_ids():
            targets = [account_hint]
        if not targets:
            return [{"ok": False, "error": f"Unknown account target: {cmd.account}"}]

        # Pre-flight risk checks.
        allow, reason = self.risk_guard.check_pre_order()
        if not allow:
            return [{"ok": False, "account": t, "error": reason} for t in targets]

        results: list[dict[str, Any]] = []
        for account_id in targets:
            adapter = self.registry.get_adapter(account_id)
            if adapter is None:
                results.append(
                    {"ok": False, "account": account_id, "error": "No broker adapter bound"}
                )
                continue

            symbol = str(cmd.symbol)
            tag = cmd.tags.get("strategy") or "strat"
            slot = self.ensure_slot(account_id, symbol, tag)

            capacity_ok, cap_reason = self.risk_capacity.check_capacity(symbol, cmd.qty)
            if not capacity_ok:
                results.append(
                    {
                        "ok": False,
                        "account": account_id,
                        "slot": slot.slot_id,
                        "error": cap_reason,
                    }
                )
                continue

            if not slot.mark_entry_sent():
                results.append(
                    {"ok": False, "account": account_id, "slot": slot.slot_id,
                     "error": f"Cannot enter in state {slot.state}"}
                )
                continue

            side = cmd.side if isinstance(cmd.side, Side) else Side(cmd.side)
            intent = self._build_entry_intent(
                account_id, symbol, side, cmd.qty, cmd.entry_order
            )
            intent.tags["slot_id"] = slot.slot_id
            intent.tags["strategy"] = tag

            result = await self.order_manager.place_order(intent, adapter)
            if not result.success:
                slot.abort_entry_attempt()
            if result.success and result.order_id:
                self.risk_capacity.record_fill(symbol, cmd.qty, is_closing=False)
                self.oco_registry.register_pair(
                    result.order_id,
                    intent.linked_order_id or result.order_id,
                    symbol=symbol,
                    account_id=account_id,
                )
                if cmd.stop_plan or cmd.target_plan:
                    price = (
                        cmd.entry_order.price
                        if cmd.entry_order and cmd.entry_order.price
                        else 0.0
                    )
                    self.stop_sync.register_slot(
                        slot.slot_id,
                        cmd.stop_plan,
                        cmd.target_plan,
                        entry_price=price,
                        direction=Direction.from_side(side),
                    )
            entry_result: dict[str, Any] = {
                "ok": result.success,
                "account": account_id,
                "slot": slot.slot_id,
            }
            if result.order_id:
                entry_result["order_id"] = result.order_id
            if not result.success and result.error_message:
                entry_result["error"] = result.error_message
            results.append(entry_result)
        return results

    def _build_entry_intent(
        self,
        account_id: str,
        symbol: str,
        side: Side,
        qty: int,
        entry_order: EntryOrderSpec | None,
    ) -> OrderIntent:
        order_type = entry_order.order_type if entry_order else OrderType.MARKET
        limit_price = None
        stop_price = None
        if entry_order:
            if order_type == OrderType.LIMIT:
                limit_price = entry_order.price
            elif order_type == OrderType.MARKET:
                limit_price = None
            elif order_type in (OrderType.STOP_MARKET, OrderType.STOP_LIMIT):
                stop_price = entry_order.price or entry_order.stop_price
                if order_type == OrderType.STOP_LIMIT:
                    limit_price = entry_order.stop_price
        intent_id = self._alloc(f"int:{symbol}:{side.value}:{qty}")
        return OrderIntent(
            intent_id=intent_id,
            account_id=account_id,
            symbol=symbol,
            order_type=order_type.name,
            side=side.value if hasattr(side, "value") else str(side),
            qty=qty,
            size=qty,
            limit_price=limit_price,
            stop_price=stop_price,
            idempotency_key=intent_id,
        )

    async def _cmd_scale_in(
        self, cmd: ScaleIn, *, slot_id: str | None = None
    ) -> list[dict[str, Any]]:
        slot = self._slots.get(slot_id or cmd.slot_id)
        if slot is None:
            return [{"ok": False, "error": "Unknown slot"}]
        if not slot.has_position:
            return [
                {
                    "ok": False,
                    "slot": slot.slot_id,
                    "error": "Slot has no position to scale into",
                }
            ]
        adapter = self.registry.get_adapter(slot.account_id)
        if adapter is None:
            return [{"ok": False, "slot": slot.slot_id, "error": "No broker adapter bound"}]

        capacity_ok, cap_reason = self.risk_capacity.check_capacity(slot.symbol, cmd.qty)
        if not capacity_ok:
            return [{"ok": False, "slot": slot.slot_id, "error": cap_reason}]

        side = slot.side
        side_enum = Side.BUY if side == Direction.LONG else Side.SELL
        intent = self._build_entry_intent(
            slot.account_id, slot.symbol, side_enum, cmd.qty, cmd.entry_order
        )
        intent.tags["slot_id"] = slot.slot_id
        result = await self.order_manager.place_order(intent, adapter)
        if result.success and result.order_id:
            self.risk_capacity.record_fill(slot.symbol, cmd.qty, is_closing=False)
        scale_result: dict[str, Any] = {"ok": result.success, "slot": slot.slot_id}
        if result.order_id:
            scale_result["order_id"] = result.order_id
        if not result.success and result.error_message:
            scale_result["error"] = result.error_message
        return [scale_result]

    async def _cmd_modify_stops(
        self, cmd: ModifyStops, *, slot_id: str | None = None
    ) -> list[dict[str, Any]]:
        slot = self._slots.get(slot_id or cmd.slot_id)
        if slot is None:
            return [{"ok": False, "error": "Unknown slot"}]
        self.stop_sync.update_stop_plan(slot.slot_id, cmd.stop_plan, cmd.target_plan)
        return [{"ok": True, "slot": slot.slot_id, "action": "modified_stops"}]

    async def _cmd_flatten(
        self, cmd: FlattenSlot, *, slot_id: str | None = None
    ) -> list[dict[str, Any]]:
        slot = self._slots.get(slot_id or cmd.slot_id)
        if slot is None:
            return [{"ok": False, "error": "Unknown slot"}]
        if not slot.can_flatten():
            return [
                {
                    "ok": False,
                    "slot": slot.slot_id,
                    "error": f"Cannot flatten in state {slot.state}",
                }
            ]

        adapter = self.registry.get_adapter(slot.account_id)
        if adapter is None:
            return [{"ok": False, "slot": slot.slot_id, "error": "No broker adapter bound"}]

        slot.mark_flatten_sent()
        close = await adapter.close_position(slot.account_id, slot.symbol)
        if close.success:
            slot.mark_flatten_complete()
            self.risk_capacity.record_fill(slot.symbol, slot.qty, is_closing=True)
            self.stop_sync.deregister_slot(slot.slot_id)
        else:
            slot._state = SlotState.WORKING  # roll back transition
            slot.abort_flatten_attempt()
        flatten_result: dict[str, Any] = {
            "ok": close.success,
            "slot": slot.slot_id,
            "closed_qty": close.closed_qty,
        }
        if not close.success and close.error_message:
            flatten_result["error"] = close.error_message
        return [flatten_result]

    # -- event ingestion ------------------------------------------------------

    def on_fill(self, fill: Any) -> None:
        """Process a broker fill: dedupe, update positions, sync slots."""
        fill_id = str(getattr(fill, "fill_id", ""))
        if fill_id and self.fill_detector.is_duplicate(fill_id):
            return
        if fill_id:
            self.fill_detector.record_fill(fill_id, fill)
        slot_id = (fill.tags or {}).get("slot_id")
        slot = self._slots.get(slot_id) if slot_id else None
        if slot is not None:
            # Hardening: a fill for a closed/idle slot (no position and no
            # in-flight order) is stale -- e.g. a late exit-fill report after
            # flatten -- and must not resurrect the position.
            if not slot.has_position and not slot.is_busy:
                return
            prev_realized = slot.realized_pnl
            slot.mark_entry_acked(self._side_of_fill(fill), fill.qty, fill.price)
            self.risk_guard.record_fill(fill, slot.realized_pnl - prev_realized)
            if not slot.has_position:
                self.stop_sync.deregister_slot(slot.slot_id)

    def _side_of_fill(self, fill: Any) -> Side:
        side = getattr(fill, "side", None)
        if side is None:
            return Side.BUY
        if isinstance(side, Side):
            return side
        value = side.value if hasattr(side, "value") else str(side)
        return Side.BUY if value in ("BUY", "buy", "B", "1") else Side.SELL

    def on_broker_event(self, event: BrokerEvent) -> None:
        """Route broker events to the order manager, risk guard, and slot machinery."""
        self.order_manager.on_broker_event(event)

        # Feed account snapshots into the risk guard for equity/drawdown checks.
        if isinstance(event, AccountSnapshotReceived):
            account = getattr(event, "account", None)
            if account is not None and hasattr(account, "effective_equity"):
                self.risk_guard.update_equity(account.effective_equity())

        fill = getattr(event, "fill", None)
        if isinstance(event, OrderFilled) and fill is None:
            # Expanded lifecycle variant without an embedded fill object: build
            # a lightweight fill so slot/position acking still happens.
            fill = FillEvent(
                fill_id=event.fill_id,
                order_id=str(event.broker_order_id),
                account_id="",
                side=Side.BUY if event.side.upper() in ("BUY", "B", "1") else Side.SELL,
                qty=event.fill_qty,
                price=event.fill_price,
                timestamp=datetime.now(UTC),
                symbol=event.symbol,
                tags={},
            )
        if fill is not None:
            self.on_fill(fill)

    def update_equity(self, equity: float) -> None:
        """Update the risk guard with current account equity."""
        self.risk_guard.update_equity(equity)

    # -- protective stops -----------------------------------------------------

    def step_stops(self, price_data: dict[str, float]) -> list[StopAction]:
        """Advance price for every tracked slot; return triggered stop actions."""
        actions: list[StopAction] = []
        for slot in list(self._slots.values()):
            price = price_data.get(slot.symbol)
            if price is None or not slot.has_position:
                continue
            actions.extend(self.stop_sync.on_price(slot.slot_id, price))
        return actions

    # -- reconciliation -------------------------------------------------------

    async def reconcile(self) -> list[Any]:
        """Pull broker truth for all registered accounts and compare."""
        discrepancies: list[Any] = []
        for account_id in self.registry.account_ids():
            adapter = self.registry.get_adapter(account_id)
            if adapter is None:
                continue
            broker_positions = await adapter.get_positions(account_id)
            broker_orders = await adapter.get_orders(account_id)
            slots = [s for s in self._slots.values() if s.account_id == account_id]
            position_slots = []
            for s in slots:
                pos = type("_PS", (), {
                    "slot_id": s.slot_id, "symbol": s.symbol, "qty": s.qty,
                    "side": s.side, "account_id": s.account_id,
                })
                position_slots.append(pos)
            discrepancies.extend(
                self.reconciler.reconcile_positions(position_slots, broker_positions)
            )
            discrepancies.extend(
                self.reconciler.reconcile_orders(
                    self.order_manager.working_orders_for(account_id), broker_orders
                )
            )
        return discrepancies


__all__ = ["ExecutionKernel"]
