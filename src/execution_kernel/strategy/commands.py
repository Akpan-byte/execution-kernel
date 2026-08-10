# CHANGE_SUMMARY
# 2026-08-09  kilo
#   - Created execution_kernel.strategy.commands stub.
# 2026-08-10  qa-agent
#   - Widened EnterPosition.account to accept plain account-id strings and
#     EnterPosition.symbol to accept strings in addition to NewType symbols.
# 2026-08-10  qa-agent (stop/target hardening)
#   - Typed EnterPosition.side as Side | None instead of Side = None with an
#     ignore comment, removing a mypy warning and making the optional side
#     contract explicit.
# WHY: Strategy commands are the immutable instructions strategies emit.

"""Strategy command dataclasses."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from execution_kernel.account.account import Account, AccountGroup
    from execution_kernel.types import (
        EntryOrderSpec,
        ReentryPlan,
        Side,
        StopPlan,
        Symbol,
        TargetPlan,
    )


@dataclass(frozen=True, slots=True)
class StrategyCommand:
    """Base class for strategy commands."""

    reason: str = ""


@dataclass(frozen=True, slots=True)
class EnterPosition(StrategyCommand):
    """Command to enter a new position."""

    account: Account | AccountGroup | str | None = None
    symbol: Symbol | str = ""
    side: Side | None = None
    qty: int = 0
    entry_order: EntryOrderSpec | None = None
    stop_plan: StopPlan | None = None
    target_plan: TargetPlan | None = None
    reentry_plan: ReentryPlan | None = None
    tags: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class ModifyStops(StrategyCommand):
    """Command to modify stop/target plans for a slot."""

    slot_id: str = ""
    stop_plan: StopPlan | None = None
    target_plan: TargetPlan | None = None


@dataclass(frozen=True, slots=True)
class FlattenSlot(StrategyCommand):
    """Command to flatten a strategy slot."""

    slot_id: str = ""


@dataclass(frozen=True, slots=True)
class ScaleIn(StrategyCommand):
    """Command to scale into an existing position."""

    slot_id: str = ""
    qty: int = 0
    entry_order: EntryOrderSpec | None = None


__all__ = [
    "EnterPosition",
    "FlattenSlot",
    "ModifyStops",
    "ScaleIn",
    "StrategyCommand",
]
