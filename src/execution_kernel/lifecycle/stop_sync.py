# CHANGE_SUMMARY
# 2026-08-09  antigravity
#   - Implemented StopSyncEngine: multi-TP/SL/trailing stops.
# 2026-08-10  qa-agent
#   - Fixed update_stop_plan to reset the triggered set so new levels are not
#     masked by previous triggers.
#   - Added reduce_only to StopAction so downstream order placement can enforce
#     reduce-only semantics.
# 2026-08-10  qa-agent
#   - Renamed loop variables in ``step_stops`` from ``level`` to ``slevel`` /
#     ``tlevel`` so mypy no longer confuses ``StopLevel`` and ``TargetLevel``.
#   - Moved inline trailing-price comments above the dataclass fields to satisfy
#     the 100-character line-length limit.
# WHY: Hardening review found that replacing a stop/target plan could leave
#      stale trigger flags and that emitted stop actions lacked reduce-only
#      metadata required by OCO/order placement.

"""Protective-stop, target, and trailing-stop synchronisation engine."""

from __future__ import annotations

from dataclasses import dataclass, field

from execution_kernel.types import Direction, StopPlan, TargetPlan


@dataclass(frozen=True, slots=True)
class StopAction:
    slot_id: str
    level_idx: int
    action_type: str  # 'STOP' or 'TARGET'
    price: float
    qty: int
    reduce_only: bool = True

@dataclass(slots=True)
class _SlotStopState:
    stop_plan: StopPlan | None
    target_plan: TargetPlan | None
    entry_price: float
    direction: Direction
    # level_idx -> trail price
    trailing_prices: dict[int, float] = field(default_factory=dict)
    # (action_type, level_idx)
    triggered: set[tuple[str, int]] = field(default_factory=set)

@dataclass(slots=True)
class StopSyncEngine:
    kernel_id: str = ""
    _slots: dict[str, _SlotStopState] = field(default_factory=dict)

    def register_slot(
        self,
        slot_id: str,
        stop_plan: StopPlan | None,
        target_plan: TargetPlan | None,
        entry_price: float,
        direction: Direction,
    ) -> None:
        """Register a new slot with its stop/target plans."""
        state = _SlotStopState(
            stop_plan=stop_plan,
            target_plan=target_plan,
            entry_price=entry_price,
            direction=direction,
        )
        # Initialise trailing stop prices
        if stop_plan:
            for i, level in enumerate(stop_plan.levels):
                if level.trailing is not None and level.price is not None:
                    state.trailing_prices[i] = level.price  # start at declared price
        self._slots[slot_id] = state

    def update_stop_plan(
        self,
        slot_id: str,
        stop_plan: StopPlan | None,
        target_plan: TargetPlan | None = None,
    ) -> None:
        """Replace the stop/target plan for an existing slot."""
        state = self._slots.get(slot_id)
        if state is None:
            return
        state.stop_plan = stop_plan
        if target_plan is not None:
            state.target_plan = target_plan
        # Reset trigger state and trailing prices for the new plan
        state.triggered.clear()
        state.trailing_prices.clear()
        if stop_plan:
            for i, level in enumerate(stop_plan.levels):
                if level.trailing is not None and level.price is not None:
                    state.trailing_prices[i] = level.price

    def on_price(self, slot_id: str, current_price: float) -> list[StopAction]:
        """Check price against stop/target levels. Return triggered actions."""
        state = self._slots.get(slot_id)
        if state is None:
            return []

        actions: list[StopAction] = []
        direction = state.direction
        is_long = direction == Direction.LONG

        # Update trailing stops first
        if state.stop_plan:
            for i, level in enumerate(state.stop_plan.levels):
                if level.trailing is None:
                    continue
                trailing = level.trailing

                # Check activation price
                if trailing.trigger_threshold is not None:
                    if is_long and current_price < trailing.trigger_threshold:
                        continue
                    if not is_long and current_price > trailing.trigger_threshold:
                        continue

                offset = trailing.distance
                base_price = level.price if level.price is not None else state.entry_price
                current_trail = state.trailing_prices.get(i, base_price)

                # Ratchet the trailing stop
                if is_long:
                    new_trail = current_price - offset
                    state.trailing_prices[i] = max(current_trail, new_trail)
                else:
                    new_trail = current_price + offset
                    state.trailing_prices[i] = min(current_trail, new_trail)

        # Check stop levels
        if state.stop_plan:
            for i, slevel in enumerate(state.stop_plan.levels):
                if ('STOP', i) in state.triggered:
                    continue

                base_price = slevel.price if slevel.price is not None else state.entry_price
                stop_price = state.trailing_prices.get(i, base_price)

                triggered = False
                # Only price-driven or active trailing stops may trigger here.
                # Indicator-driven levels with price=None and no trailing config
                # are intentionally ignored until an external predicate fires them.
                price_driven = slevel.price is not None or i in state.trailing_prices
                if price_driven:
                    triggered = (
                        (is_long and current_price <= stop_price) or
                        (not is_long and current_price >= stop_price)
                    )

                if triggered:
                    state.triggered.add(('STOP', i))
                    actions.append(StopAction(
                        slot_id=slot_id,
                        level_idx=i,
                        action_type='STOP',
                        price=stop_price,
                        qty=slevel.qty,
                        reduce_only=slevel.reduce_only,
                    ))

        # Check target levels
        if state.target_plan:
            for i, tlevel in enumerate(state.target_plan.levels):
                if ('TARGET', i) in state.triggered:
                    continue

                if tlevel.price is None:
                    continue

                triggered = (
                    (is_long and current_price >= tlevel.price) or
                    (not is_long and current_price <= tlevel.price)
                )
                if triggered:
                    state.triggered.add(('TARGET', i))
                    actions.append(StopAction(
                        slot_id=slot_id,
                        level_idx=i,
                        action_type='TARGET',
                        price=tlevel.price,
                        qty=tlevel.qty,
                        reduce_only=tlevel.reduce_only,
                    ))

        return actions

    def on_fill(self, slot_id: str, level_idx: int, action_type: str) -> None:
        """Mark a level as triggered after a fill confirms it."""
        state = self._slots.get(slot_id)
        if state:
            state.triggered.add((action_type, level_idx))

    def deregister_slot(self, slot_id: str) -> None:
        """Remove all state for a slot."""
        self._slots.pop(slot_id, None)

__all__ = ["StopSyncEngine", "StopAction"]
