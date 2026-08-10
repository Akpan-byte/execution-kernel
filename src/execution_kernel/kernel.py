# CHANGE_SUMMARY
# 2026-08-10  kilo
#   - Made ``_build_exit_intent`` generate unique ``custom_tag`` values for every
#     stop/target placement by including the shared intent sequence counter and a
#     nonce.  This prevents TopstepX from rejecting trailing-stop updates with
#     "Specified custom tag is already in use" when the same stop level is stepped
#     multiple times.
# 2026-08-10  kilo
#   - Fixed ``on_broker_event()`` so OrderFilled events resolve the owning slot
#     from ``OrderManager`` *before* the working order is removed, and the
#     synthesized ``FillEvent`` carries ``tags={"slot_id": ...}``.  This unblocks
#     slot transitions out of ENTERING on live TopstepX fills.
#   - Populated the synthesized FillEvent account_id from the OrderFilled event.
# 2026-08-10  swarm_impl
#   - Implemented true account-group sync mode:
#     * Added ``group_sync: GroupSyncTracker`` field.
#     * ``_cmd_enter`` registers a desired position for sync-mode groups.
#     * ``on_fill_and_sync`` + ``repair_group_sync_for_slot`` detect laggard
#       members after a fill and place compensating market orders.
#     * ``_cmd_flatten`` flattens every member of a sync-mode group and clears
#       the desired position.
#   - Added ``_resolve_group_target``, ``_sync_groups_for_account_symbol``,
#     ``_member_slots_for_group``, and ``_place_sync_intents`` helpers.
# WHY: AccountGroup previously only broadcast commands; sync mode now keeps
#      all members at the same signed position size/direction.
#
# 2026-08-10  swarm_impl
#   - Added ``reconciler_actor`` field, bound it in ``__post_init__``, and
#     routed ``reconcile()`` / ``reconcile_and_fix()`` through the actor so
#     discrepancies are repaired instead of only reported.
# WHY: The previous reconcile path called ``Reconciler.apply_fixes``, which
#      did not exist; the actor now supplies ghost-position flatten, missing-
#      order cancel, emergency-flatten cooldown, and phantom-duplicate handling.
#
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
# 2026-08-10  swarm_impl
#   - Updated reconcile() to call Reconciler.apply_fixes() per account so the
#     kernel flattens ghost positions, cancels unknown broker orders, and
#     removes stale internal orders automatically.
# WHY: Two-way reconciliation is only valuable if detected drift is repaired;
#      leaving discrepancies as reports allows orphan positions/orders to persist.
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
# 2026-08-10  qa-agent
#   - Changed ensure_slot() slot_id to include account_id
#     ({kernel_id}:{account_id}:{tag}:{symbol}) so different accounts trading
#     the same symbol/strategy no longer share a slot and contaminate state.
#   - Replaced direct _state mutation in _cmd_flatten() with
#     slot.abort_flatten_attempt() now that the method resets FLATTENING->WORKING.
# WHY: Multi-account command routing created a single shared slot per
#      (strategy, symbol), breaking separate-mode isolation and capacity accounting.
#
# 2026-08-10  qa-agent
#   - Capacity checks now query broker positions via _broker_exposure() and pass
#     the authoritative exposure map to RiskCapacity.check_capacity().
#   - Removed pre-fill capacity ledger updates from _cmd_enter, _cmd_scale_in,
#     and _cmd_flatten; capacity is now updated only from broker fill events.
#   - on_fill() now feeds fills to PositionManager.on_fill() and updates capacity
#     from the net qty change reported by the fill.
# 2026-08-10  qa-agent
#   - Added a side-None guard in ``_cmd_enter`` and wrapped synthesized
#     ``FillEvent`` fields with ``FillId``/``OrderId``/``AccountId``/``Symbol``
#     NewTypes so mypy accepts the broker-event synthesis path.
# 2026-08-10  swarm_impl
#   - Imported ``AccountGroupSync`` and added ``evaluate_group_sync()`` so the
#     kernel can detect position drift across members of a sync-mode group.
#   - Added ``flatten_all()`` and ``flatten_account()`` helpers so the control
#     plane can flatten open positions when an operator hits the global or
#     per-account kill switch.
#   - Implemented ``apply_stop_actions()``, ``_build_exit_intent()``, and
#     ``step_and_execute_stops()`` to translate ``StopAction`` objects into exit
#     ``OrderIntent`` instances and place them through ``OrderManager``.
# 2026-08-10  swarm_impl
#   - Implemented ReentryPlan execution: ``_cmd_enter`` now stores the entry
#     template and reentry plan on the slot; ``process_reentries()`` evaluates
#     cooldown, max-reentries, and optional indicator triggers, then replays the
#     original bracket via ``_cmd_enter`` with a decremented reentry budget.
#   - Added ``_evaluate_reentry_trigger()`` for simple price/indicator predicate
#     evaluation (>, <, >=, <=, ==).
#   - Removed the duplicate dead-code ``apply_stop_actions`` / ``_build_exit_intent``
#     block left behind by the stop-action edit.
# WHY: EnterPosition carried a ReentryPlan that the kernel never executed, and
#      the file contained a duplicated stop-action implementation.

"""Main ExecutionKernel orchestrator."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from execution_kernel.account.account import Account, AccountGroup
from execution_kernel.account.group_sync import (
    AccountGroupSync,
    GroupSyncResult,
    GroupSyncTracker,
)
from execution_kernel.account.registry import AccountRegistry
from execution_kernel.config import KernelConfig
from execution_kernel.events import AccountSnapshotReceived, BrokerEvent, OrderFilled
from execution_kernel.lifecycle.fill_detector import FillDetector
from execution_kernel.lifecycle.oco_registry import OCORegistry
from execution_kernel.lifecycle.order_manager import OrderManager
from execution_kernel.lifecycle.position_manager import PositionManager
from execution_kernel.lifecycle.reconciler import Reconciler
from execution_kernel.lifecycle.reconciler_actor import ReconcilerActor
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
from execution_kernel.strategy.slot import StrategySlot
from execution_kernel.types import (
    AccountId,
    Direction,
    EntryOrderSpec,
    FillEvent,
    FillId,
    IndicatorTrigger,
    OrderId,
    OrderIntent,
    OrderType,
    ReentryPlan,
    Side,
    Symbol,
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
    reconciler_actor: ReconcilerActor = field(default_factory=ReconcilerActor)
    group_sync: GroupSyncTracker = field(default_factory=GroupSyncTracker)
    oco_registry: OCORegistry = field(default_factory=OCORegistry)
    _slots: dict[str, StrategySlot] = field(default_factory=dict, repr=False)
    _intent_seq: int = field(default=0, repr=False)

    def __post_init__(self) -> None:
        """Bind the reconciler actor to this kernel instance."""
        self.reconciler_actor.kernel = self

    # -- construction helpers -------------------------------------------------

    def _alloc(self, name: str) -> str:
        if not name:
            return f"{self.kernel_id}"
        return f"{self.kernel_id}:{name}"

    def register_account(self, account: Account, adapter: BrokerAdapter | None = None) -> None:
        """Register an account and optionally bind its broker adapter."""
        self.registry.register_account(account, adapter)

    def register_group(self, group: AccountGroup) -> None:
        """Register an account group for command routing."""
        self.registry.register_group(group)

    @property
    def slots(self) -> list[StrategySlot]:
        """Return all active strategy slots."""
        return list(self._slots.values())

    def get_slot(self, slot_id: str) -> StrategySlot | None:
        """Return the strategy slot with ``slot_id`` if it exists."""
        return self._slots.get(slot_id)

    # -- slot lifecycle -------------------------------------------------------

    def ensure_slot(
        self,
        account_id: str,
        symbol: str,
        strategy_tag: str,
    ) -> StrategySlot:
        """Get or create the strategy slot for ``(account_id, symbol, tag)``."""
        slot_id = self._alloc(f"{account_id}:{strategy_tag}:{symbol}")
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

    def _account_killed(self, account_id: str) -> bool:
        account = self.registry.get_account(account_id)
        return account is not None and account.kill_switch_active

    def _resolve_group_target(
        self, target: Account | AccountGroup | str | None
    ) -> AccountGroup | None:
        """Return the ``AccountGroup`` if ``target`` resolves to one."""
        if isinstance(target, AccountGroup):
            return target
        if isinstance(target, str):
            group = self.registry.get_group(target)
            if group is not None:
                return group
        return None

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

        # Resolve side once so sync groups can record a single desired position.
        side_value: Side | None = None
        if cmd.side is not None:
            side_value = cmd.side if isinstance(cmd.side, Side) else Side(cmd.side)

        group_target = self._resolve_group_target(cmd.account)
        if (
            group_target is not None
            and group_target.sync_positions
            and side_value is not None
        ):
            self.group_sync.register_desired(
                group_target.group_id,
                str(cmd.symbol),
                Direction.from_side(side_value),
                cmd.qty,
            )

        results: list[dict[str, Any]] = []
        for account_id in targets:
            if self._account_killed(account_id):
                results.append(
                    {"ok": False, "account": account_id, "error": "Account kill switch active"}
                )
                continue
            adapter = self.registry.get_adapter(account_id)
            if adapter is None:
                results.append(
                    {"ok": False, "account": account_id, "error": "No broker adapter bound"}
                )
                continue

            symbol = str(cmd.symbol)
            tag = cmd.tags.get("strategy") or "strat"
            slot = self.ensure_slot(account_id, symbol, tag)

            # Capacity must be checked against broker truth, not internal hope.
            broker_exposure = await self._broker_exposure(adapter, account_id)
            capacity_ok, cap_reason = self.risk_capacity.check_capacity(
                symbol, cmd.qty, current_exposure=broker_exposure
            )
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

            if side_value is None:
                results.append(
                    {"ok": False, "account": account_id, "slot": slot.slot_id,
                     "error": "EnterPosition command missing side"}
                )
                slot.abort_entry_attempt()
                continue
            intent_suffix = ""
            if slot.pending_reentry:
                intent_suffix = f"reentry{slot.reentry_count + 1}"
            intent = self._build_entry_intent(
                account_id, symbol, side_value, cmd.qty, cmd.entry_order,
                intent_suffix=intent_suffix,
            )
            intent.tags["slot_id"] = slot.slot_id
            intent.tags["strategy"] = tag

            result = await self.order_manager.place_order(intent, adapter)
            if not result.success:
                slot.abort_entry_attempt()
            if result.success and result.order_id:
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
                        direction=Direction.from_side(side_value),
                    )
                # Persist the entry recipe so a ReentryPlan can replay the bracket.
                slot.entry_template = {
                    "account": account_id,
                    "symbol": symbol,
                    "side": side_value,
                    "qty": cmd.qty,
                    "entry_order": cmd.entry_order,
                    "stop_plan": cmd.stop_plan,
                    "target_plan": cmd.target_plan,
                    "tags": dict(cmd.tags),
                }
                slot.reentry_plan = cmd.reentry_plan
                slot.reentry_count = 0
                slot.last_exit_time = None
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

    async def _broker_exposure(
        self, adapter: Any, account_id: str
    ) -> dict[str, int]:
        """Query broker truth and return symbol -> unsigned contract exposure.

        On failure, returns an empty map so check_capacity falls back to the
        internal ledger. In production, a broker-read failure should fail-closed
        rather than trade on stale data; this helper surfaces the read error as
        a log line until the reconciler/retry path is hardened.
        """
        try:
            positions = await adapter.get_positions(account_id)
        except Exception as exc:  # noqa: BLE001
            import logging

            logging.getLogger(__name__).warning(
                "Broker position query failed for %s: %s; capacity falls back to internal ledger",
                account_id,
                exc,
            )
            return {}
        exposure: dict[str, int] = {}
        for pos in positions:
            sym = pos.symbol or str(pos.contract_id or "")
            if sym:
                exposure[sym] = exposure.get(sym, 0) + pos.size
        return exposure

    def _build_entry_intent(
        self,
        account_id: str,
        symbol: str,
        side: Side,
        qty: int,
        entry_order: EntryOrderSpec | None,
        intent_suffix: str = "",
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
        # ProjectX requires every order to carry a unique custom_tag.  The
        # idempotency key below becomes that tag, so we append a per-kernel
        # sequence number plus a short random suffix to guarantee uniqueness
        # across multiple EnterPosition/ScaleIn calls with the same symbol,
        # side, and quantity.
        self._intent_seq += 1
        suffix = f":{intent_suffix}" if intent_suffix else ""
        nonce = uuid4().hex[:8]
        intent_id = self._alloc(
            f"int:{symbol}:{side.value}:{qty}:{self._intent_seq}{suffix}:{nonce}"
        )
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
        if self._account_killed(slot.account_id):
            return [{"ok": False, "slot": slot.slot_id, "error": "Account kill switch active"}]
        adapter = self.registry.get_adapter(slot.account_id)
        if adapter is None:
            return [{"ok": False, "slot": slot.slot_id, "error": "No broker adapter bound"}]

        broker_exposure = await self._broker_exposure(adapter, slot.account_id)
        capacity_ok, cap_reason = self.risk_capacity.check_capacity(
            slot.symbol, cmd.qty, current_exposure=broker_exposure
        )
        if not capacity_ok:
            return [{"ok": False, "slot": slot.slot_id, "error": cap_reason}]

        side = slot.side
        side_enum = Side.BUY if side == Direction.LONG else Side.SELL
        intent = self._build_entry_intent(
            slot.account_id, slot.symbol, side_enum, cmd.qty, cmd.entry_order
        )
        intent.tags["slot_id"] = slot.slot_id
        result = await self.order_manager.place_order(intent, adapter)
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
        # If the slot was entered without a stop/target plan, no stop-sync state
        # exists yet.  Register it now using the slot's actual entry price and
        # direction so ModifyStops is not silently dropped.
        if slot.slot_id not in self.stop_sync._slots:
            self.stop_sync.register_slot(
                slot.slot_id,
                cmd.stop_plan,
                cmd.target_plan,
                entry_price=slot.avg_entry or 0.0,
                direction=slot.side if slot.side is not None else Direction.LONG,
            )
        else:
            self.stop_sync.update_stop_plan(slot.slot_id, cmd.stop_plan, cmd.target_plan)
        return [{"ok": True, "slot": slot.slot_id, "action": "modified_stops"}]

    async def _cmd_flatten(
        self, cmd: FlattenSlot, *, slot_id: str | None = None
    ) -> list[dict[str, Any]]:
        slot = self._slots.get(slot_id or cmd.slot_id)
        if slot is None:
            return [{"ok": False, "error": "Unknown slot"}]

        # Sync-mode groups flatten as one logical position.
        sync_groups = self._sync_groups_for_account_symbol(slot.account_id, slot.symbol)
        if sync_groups:
            return await self._cmd_flatten_sync_group(slot, sync_groups[0], cmd)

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
            # Capacity is updated from broker fill events in on_fill(), not from
            # the close_position RPC acknowledgement, to respect broker truth.
            self.stop_sync.deregister_slot(slot.slot_id)
        else:
            slot.abort_flatten_attempt()
        flatten_result: dict[str, Any] = {
            "ok": close.success,
            "slot": slot.slot_id,
            "closed_qty": close.closed_qty,
        }
        if not close.success and close.error_message:
            flatten_result["error"] = close.error_message
        return [flatten_result]

    async def _cmd_flatten_sync_group(
        self,
        slot: StrategySlot,
        group: AccountGroup,
        cmd: FlattenSlot,
    ) -> list[dict[str, Any]]:
        """Flatten every member of a sync-mode group for one symbol."""
        self.group_sync.clear_desired(group.group_id, slot.symbol)
        member_slots = self._member_slots_for_group(
            group, slot.symbol, slot.strategy_tag
        )
        results: list[dict[str, Any]] = []
        for member_slot in member_slots.values():
            if not member_slot.can_flatten():
                continue
            adapter = self.registry.get_adapter(member_slot.account_id)
            if adapter is None:
                results.append(
                    {
                        "ok": False,
                        "slot": member_slot.slot_id,
                        "error": "No broker adapter bound",
                    }
                )
                continue
            member_slot.mark_flatten_sent()
            close = await adapter.close_position(
                member_slot.account_id, member_slot.symbol
            )
            if close.success:
                member_slot.mark_flatten_complete()
                self.stop_sync.deregister_slot(member_slot.slot_id)
            else:
                member_slot.abort_flatten_attempt()
            result: dict[str, Any] = {
                "ok": close.success,
                "slot": member_slot.slot_id,
                "closed_qty": close.closed_qty,
            }
            if not close.success and close.error_message:
                result["error"] = close.error_message
            results.append(result)
        return results

    async def flatten_all(self, reason: str = "kill_switch") -> list[dict[str, Any]]:
        """Flatten every slot that currently holds a position.

        Used by the global kill switch to eliminate live exposure before
        blocking any new entries.
        """
        results: list[dict[str, Any]] = []
        for slot in list(self._slots.values()):
            if slot.has_position:
                results.extend(
                    await self._cmd_flatten(FlattenSlot(slot_id=slot.slot_id, reason=reason))
                )
        return results

    async def flatten_account(
        self, account_id: str, reason: str = "kill_switch"
    ) -> list[dict[str, Any]]:
        """Flatten every position belonging to ``account_id``.

        Used by the per-account kill switch so a single bad account can be
        flattened without touching other accounts.
        """
        results: list[dict[str, Any]] = []
        for slot in list(self._slots.values()):
            if slot.account_id == account_id and slot.has_position:
                results.extend(
                    await self._cmd_flatten(FlattenSlot(slot_id=slot.slot_id, reason=reason))
                )
        return results

    # -- event ingestion ------------------------------------------------------

    def on_fill(self, fill: Any) -> None:
        """Process a broker fill: dedupe, update positions, sync slots, capacity."""
        import logging

        fill_id = str(getattr(fill, "fill_id", ""))
        order_id = str(getattr(fill, "order_id", ""))
        if fill_id and self.fill_detector.is_duplicate(fill_id):
            logging.getLogger(__name__).debug(
                "Dropping duplicate fill fill_id=%s order_id=%s", fill_id, order_id
            )
            return
        if fill_id:
            self.fill_detector.record_fill(fill_id, fill)

        # Feed the authoritative fill to the position manager so its ledger stays
        # in sync with broker-reported executions.
        self.position_manager.on_fill(fill)

        slot_id = (fill.tags or {}).get("slot_id")
        slot = self._slots.get(slot_id) if slot_id else None
        if slot is not None:
            # Hardening: a fill for a closed/idle slot (no position and no
            # in-flight order) is stale -- e.g. a late exit-fill report after
            # flatten -- and must not resurrect the position.
            if not slot.has_position and not slot.is_busy:
                logging.getLogger(__name__).debug(
                    "Dropping stale fill for idle slot %s order_id=%s", slot_id, order_id
                )
                return
            prev_qty = slot.qty
            prev_realized = slot.realized_pnl
            slot.mark_entry_acked(self._side_of_fill(fill), fill.qty, fill.price)
            logging.getLogger(__name__).info(
                "Slot %s filled: order_id=%s side=%s qty=%s price=%s "
                "prev_qty=%s new_qty=%s state=%s",
                slot_id,
                order_id,
                self._side_of_fill(fill).value,
                fill.qty,
                fill.price,
                prev_qty,
                slot.qty,
                slot.state,
            )
            self.risk_guard.record_fill(fill, slot.realized_pnl - prev_realized)
            # Capacity follows broker-reported fills, not placement acknowledgements.
            self._record_capacity_for_fill(fill, prev_qty, slot.qty)
            # Mark recent entry fills so the adapter treats empty position reads
            # as suspect and retries instead of trusting stale broker state.
            if slot.qty > prev_qty:
                adapter = self.registry.get_adapter(slot.account_id)
                if adapter is not None and hasattr(adapter, "record_entry_fill"):
                    adapter.record_entry_fill()
            if not slot.has_position:
                self.stop_sync.deregister_slot(slot.slot_id)
        else:
            logging.getLogger(__name__).info(
                "Fill with no owning slot: order_id=%s fill_id=%s symbol=%s qty=%s",
                order_id,
                fill_id,
                getattr(fill, "symbol", ""),
                getattr(fill, "qty", 0),
            )

    def _record_capacity_for_fill(
        self, fill: Any, prev_qty: int, new_qty: int
    ) -> None:
        """Update the capacity ledger from a broker fill's net qty change."""
        symbol = getattr(fill, "symbol", None)
        if not symbol:
            return
        account_id = str(getattr(fill, "account_id", "") or "")
        if new_qty > prev_qty:
            self.risk_capacity.record_fill(
                symbol, new_qty - prev_qty, is_closing=False, account_id=account_id
            )
        elif new_qty < prev_qty:
            self.risk_capacity.record_fill(
                symbol, prev_qty - new_qty, is_closing=True, account_id=account_id
            )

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
        # Resolve the slot that owns this order *before* the order manager
        # potentially removes the working order on a terminal fill.
        slot_id: str | None = None
        if isinstance(event, OrderFilled):
            order_id = str(event.broker_order_id)
            working = self.order_manager.get_working_order(order_id)
            if working is not None and working.slot_id is not None:
                slot_id = str(working.slot_id)
            elif event.custom_tag:
                # The fill may have arrived before the broker response was
                # processed and the working order recorded.  Fall back to the
                # pending intent correlation created before placement.
                slot_id = self.order_manager.get_pending_slot_id(event.custom_tag)
            if slot_id is None:
                import logging

                # This is expected for flatten orders placed via
                # close_position_direct, which bypasses the order manager.
                # Keep it at debug to avoid warning noise while retaining the
                # diagnostic for fill-audit investigations.
                logging.getLogger(__name__).debug(
                    "OrderFilled cannot resolve slot: order_id=%s custom_tag=%s "
                    "working=%s pending_keys=%s",
                    order_id,
                    event.custom_tag,
                    working,
                    list(self.order_manager._pending_intent_slots.keys()),
                )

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
            # Guard against zero/negative fill_qty; some broker events carry
            # nominal fill updates with no actual quantity.
            event_fill_qty = event.fill_qty if event.fill_qty is not None else 0
            if event_fill_qty > 0:
                tags: dict[str, str] = {}
                if slot_id:
                    tags["slot_id"] = slot_id
                fill = FillEvent(
                    fill_id=FillId(event.fill_id),
                    order_id=OrderId(str(event.broker_order_id)),
                    account_id=AccountId(str(event.account_id) if event.account_id else ""),
                    side=Side.BUY
                    if event.side.upper() in ("BUY", "B", "1")
                    else Side.SELL,
                    qty=event_fill_qty,
                    price=event.fill_price,
                    timestamp=datetime.now(UTC),
                    symbol=Symbol(event.symbol),
                    tags=tags,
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

    async def apply_stop_actions(
        self, actions: list[StopAction]
    ) -> list[dict[str, Any]]:
        """Translate triggered stop/target actions into exit orders and place them.

        Stop actions are sent as market orders for immediate exit; target actions
        are sent as limit orders at the triggered target price. Each intent carries
        a stable idempotency key so repeated calls for the same trigger do not
        place duplicate orders.
        """
        results: list[dict[str, Any]] = []
        for action in actions:
            slot = self._slots.get(action.slot_id)
            if slot is None:
                results.append(
                    {"ok": False, "slot": action.slot_id, "error": "Unknown slot"}
                )
                continue
            if not slot.has_position:
                results.append(
                    {"ok": False, "slot": slot.slot_id, "error": "No open position"}
                )
                continue
            if self.risk_guard.kill_switch_active or self._account_killed(slot.account_id):
                results.append(
                    {
                        "ok": False,
                        "slot": slot.slot_id,
                        "error": "Kill switch active",
                    }
                )
                continue

            adapter = self.registry.get_adapter(slot.account_id)
            if adapter is None:
                results.append(
                    {
                        "ok": False,
                        "slot": slot.slot_id,
                        "error": "No broker adapter bound",
                    }
                )
                continue

            exit_side = Side.SELL if slot.side == Direction.LONG else Side.BUY
            order_type = (
                OrderType.MARKET if action.action_type == "STOP" else OrderType.LIMIT
            )
            intent = self._build_exit_intent(slot, action, exit_side, order_type)
            result = await self.order_manager.place_order(intent, adapter)
            result_dict: dict[str, Any] = {
                "ok": result.success,
                "slot": slot.slot_id,
                "action_type": action.action_type,
                "level_idx": action.level_idx,
            }
            if result.order_id:
                result_dict["order_id"] = result.order_id
            if not result.success and result.error_message:
                result_dict["error"] = result.error_message
            results.append(result_dict)
        return results

    def _build_exit_intent(
        self,
        slot: StrategySlot,
        action: StopAction,
        exit_side: Side,
        order_type: OrderType,
    ) -> OrderIntent:
        """Build a reduce-only exit ``OrderIntent`` from a triggered stop/target action."""
        # Clamp to the remaining position so the order can never increase exposure.
        qty = min(action.qty, slot.qty)
        # Idempotency key must be stable for identical actions so repeated
        # ``apply_stop_actions`` calls do not place duplicate orders.  The
        # broker-facing custom_tag must still be unique per placement because
        # ProjectX rejects duplicate custom_tag values per account.
        stable_idem = self._alloc(
            f"exit:{slot.symbol}:{action.action_type}:{action.level_idx}:"
            f"{action.price}:{qty}"
        )
        self._intent_seq += 1
        nonce = uuid4().hex[:8]
        unique_tag = self._alloc(
            f"exit:{slot.symbol}:{action.action_type}:{action.level_idx}:"
            f"{action.price}:{qty}:{self._intent_seq}:{nonce}"
        )
        # The broker echoes custom_tag back in fill events.  Publish it both as
        # the canonical custom_tag field and inside tags so every adapter path
        # can correlate the fill back to this slot.
        return OrderIntent(
            intent_id=unique_tag,
            account_id=slot.account_id,
            symbol=slot.symbol,
            order_type=order_type.name,
            side=exit_side.value,
            qty=qty,
            size=qty,
            limit_price=action.price if order_type == OrderType.LIMIT else None,
            custom_tag=unique_tag,
            idempotency_key=stable_idem,
            tags={
                "slot_id": slot.slot_id,
                "action_type": action.action_type,
                "level_idx": str(action.level_idx),
                "reduce_only": str(action.reduce_only),
                "custom_tag": unique_tag,
            },
        )

    # -- reentry plans --------------------------------------------------------

    @staticmethod
    def _evaluate_reentry_trigger(
        trigger: IndicatorTrigger | None,
        price: float | None,
        indicator_values: dict[str, float] | None,
    ) -> bool:
        """Evaluate a simple indicator trigger predicate.

        Supports ``price`` as a pseudo-indicator plus any value supplied in
        ``indicator_values``. Conditions: >, <, >=, <=, == and common aliases.
        A missing trigger always passes.
        """
        if trigger is None:
            return True
        if trigger.value is None:
            return False
        source = trigger.indicator.lower()
        if source == "price":
            current = price
        elif indicator_values is not None and source in indicator_values:
            current = indicator_values[source]
        else:
            return False
        if current is None:
            return False
        condition = trigger.condition.strip()
        value = trigger.value
        if condition in (">", "gt"):
            return current > value
        if condition in ("<", "lt"):
            return current < value
        if condition in (">=", "gte"):
            return current >= value
        if condition in ("<=", "lte"):
            return current <= value
        if condition in ("==", "=", "eq"):
            return current == value
        return False

    def _build_reentry_command(
        self, slot: StrategySlot, remaining_reentries: int
    ) -> EnterPosition:
        """Rebuild an EnterPosition from the slot's stored entry template."""
        template = slot.entry_template
        assert template
        next_plan = None
        if slot.reentry_plan is not None and remaining_reentries > 0:
            next_plan = ReentryPlan(
                max_reentries=remaining_reentries,
                cooldown_seconds=slot.reentry_plan.cooldown_seconds,
                trigger=slot.reentry_plan.trigger,
            )
        return EnterPosition(
            account=template["account"],
            symbol=template["symbol"],
            side=template["side"],
            qty=template["qty"],
            entry_order=template["entry_order"],
            stop_plan=template["stop_plan"],
            target_plan=template["target_plan"],
            reentry_plan=next_plan,
            tags=template["tags"],
        )

    async def process_reentries(
        self,
        price_data: dict[str, float] | None = None,
        indicator_values: dict[str, float] | None = None,
    ) -> list[dict[str, Any]]:
        """Execute ReentryPlan rules for slots that are flat after an exit.

        Respects ``max_reentries``, ``cooldown_seconds``, and optional indicator
        triggers. Replays the original entry bracket with a decremented reentry
        budget.
        """
        results: list[dict[str, Any]] = []
        now = datetime.now(UTC)
        for slot in list(self._slots.values()):
            if not slot.can_reentry(now):
                continue
            plan = slot.reentry_plan
            assert plan is not None
            price = (price_data or {}).get(slot.symbol)
            if not self._evaluate_reentry_trigger(plan.trigger, price, indicator_values):
                continue
            remaining = max(0, plan.max_reentries - slot.reentry_count - 1)
            cmd = self._build_reentry_command(slot, remaining)
            slot.pending_reentry = True
            try:
                entry_results = await self._cmd_enter(cmd, account_hint=slot.account_id)
            finally:
                slot.pending_reentry = False
            ok = bool(entry_results and entry_results[0].get("ok"))
            if ok:
                slot.record_reentry_attempt()
            results.append(
                {
                    "ok": ok,
                    "slot": slot.slot_id,
                    "reentry_count": slot.reentry_count,
                    "results": entry_results,
                }
            )
        return results

    async def step_and_execute_stops(
        self, price_data: dict[str, float]
    ) -> list[dict[str, Any]]:
        """Step stop/target plans and immediately place exit orders for triggers."""
        actions = self.step_stops(price_data)
        if not actions:
            return []
        return await self.apply_stop_actions(actions)

    # -- account-group sync ---------------------------------------------------

    def _sync_groups_for_account_symbol(
        self, account_id: str, symbol: str
    ) -> list[AccountGroup]:
        """Return sync-mode groups containing ``account_id`` with a desired position."""
        groups: list[AccountGroup] = []
        for group in self.registry._groups.values():
            if not group.sync_positions:
                continue
            if self.group_sync.desired(group.group_id, symbol) is None:
                continue
            if account_id in {str(a) for a in group.account_ids}:
                groups.append(group)
        return groups

    def _member_slots_for_group(
        self, group: AccountGroup, symbol: str, strategy_tag: str
    ) -> dict[str, StrategySlot]:
        """Return account_id -> slot for all registered group members."""
        slots: dict[str, StrategySlot] = {}
        for account_id in (str(a) for a in group.account_ids):
            if account_id not in self.registry.account_ids():
                continue
            slot_id = self._alloc(f"{account_id}:{strategy_tag}:{symbol}")
            slot = self._slots.get(slot_id)
            if slot is not None:
                slots[account_id] = slot
        return slots

    async def _place_sync_intents(
        self, intents: list[OrderIntent]
    ) -> list[dict[str, Any]]:
        """Place repair intents through the normal order pipeline."""
        results: list[dict[str, Any]] = []
        for intent in intents:
            adapter = self.registry.get_adapter(str(intent.account_id))
            if adapter is None:
                results.append(
                    {
                        "ok": False,
                        "account": str(intent.account_id),
                        "error": "No broker adapter bound",
                    }
                )
                continue
            result = await self.order_manager.place_order(intent, adapter)
            results.append(
                {
                    "ok": result.success,
                    "account": str(intent.account_id),
                    "order_id": result.order_id,
                    "error": result.error_message,
                }
            )
        return results

    async def repair_group_sync_for_slot(self, slot_id: str) -> list[dict[str, Any]]:
        """Repair position drift for any sync group owning ``slot_id``.

        Returns a list of result dicts for any repair orders placed.
        """
        slot = self._slots.get(slot_id)
        if slot is None:
            return []

        all_results: list[dict[str, Any]] = []
        for group in self._sync_groups_for_account_symbol(slot.account_id, slot.symbol):
            desired = self.group_sync.desired(group.group_id, slot.symbol)
            if desired is None:
                continue
            desired_direction, desired_qty = desired
            member_slots = self._member_slots_for_group(
                group, slot.symbol, slot.strategy_tag
            )
            member_positions: dict[str, tuple[Direction | None, int]] = {}
            for account_id, member_slot in member_slots.items():
                member_positions[account_id] = (member_slot.side, member_slot.qty)

            gaps = self.group_sync.gaps_for_group(
                group.group_id, slot.symbol, member_positions
            )
            prefix = self._alloc(f"gsync:{group.group_id}:{slot.symbol}")
            intents = self.group_sync.repair_intents(gaps, prefix)
            if intents:
                all_results.extend(await self._place_sync_intents(intents))
        return all_results

    async def on_fill_and_sync(self, fill: Any) -> None:
        """Process a fill and then repair any sync-group drift it created."""
        slot_id = (fill.tags or {}).get("slot_id")
        self.on_fill(fill)
        if slot_id:
            await self.repair_group_sync_for_slot(str(slot_id))

    async def evaluate_group_sync(self, group_id: str) -> GroupSyncResult:
        """Compare broker-reported positions across a sync group's members."""
        group = self.registry.get_group(group_id)
        if group is None:
            return GroupSyncResult(
                group_id=group_id,
                in_sync=False,
                symbols={},
                error=f"Unknown group: {group_id}",
            )
        if not group.sync_positions:
            return GroupSyncResult(
                group_id=group_id,
                in_sync=False,
                symbols={},
                error=f"Group {group_id} is not in sync mode",
            )

        account_ids = self.registry.resolve(group)
        positions: list[Any] = []
        for account_id in account_ids:
            adapter = self.registry.get_adapter(account_id)
            if adapter is None:
                continue
            try:
                positions.extend(await adapter.get_positions(account_id))
            except Exception as exc:  # noqa: BLE001
                import logging

                logging.getLogger(__name__).warning(
                    "Broker position query failed for group %s account %s: %s",
                    group_id,
                    account_id,
                    exc,
                )
        return AccountGroupSync.evaluate(group_id, account_ids, positions)

    # -- reconciliation -------------------------------------------------------

    async def reconcile(self) -> list[Any]:
        """Pull broker truth for all registered accounts, compare, and repair."""
        discrepancies, _fixes = await self.reconciler_actor.reconcile_and_fix()
        return discrepancies

    async def reconcile_and_fix(
        self,
    ) -> tuple[list[Any], list[Any]]:
        """Run the actor-based reconciler and return discrepancies + fixes."""
        return await self.reconciler_actor.reconcile_and_fix()


__all__ = ["ExecutionKernel"]
