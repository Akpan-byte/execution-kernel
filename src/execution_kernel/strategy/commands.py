# CHANGE_SUMMARY
# 2026-08-09  kilo
#   - Created execution_kernel.strategy.commands stub.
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

    account: "Account | AccountGroup | None" = None
    symbol: "Symbol" = ""
    side: "Side" = None  # type: ignore[assignment]
    qty: int = 0
    entry_order: "EntryOrderSpec | None" = None
    stop_plan: "StopPlan | None" = None
    target_plan: "TargetPlan | None" = None
    reentry_plan: "ReentryPlan | None" = None
    tags: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class ModifyStops(StrategyCommand):
    """Command to modify stop/target plans for a slot."""

    slot_id: str = ""
    stop_plan: "StopPlan | None" = None
    target_plan: "TargetPlan | None" = None


@dataclass(frozen=True, slots=True)
class FlattenSlot(StrategyCommand):
    """Command to flatten a strategy slot."""

    slot_id: str = ""


@dataclass(frozen=True, slots=True)
class ScaleIn(StrategyCommand):
    """Command to scale into an existing position."""

    slot_id: str = ""
    qty: int = 0
    entry_order: "EntryOrderSpec | None" = None


__all__ = [
    "EnterPosition",
    "FlattenSlot",
    "ModifyStops",
    "ScaleIn",
    "StrategyCommand",
]
