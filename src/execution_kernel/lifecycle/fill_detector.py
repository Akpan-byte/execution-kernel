# CHANGE_SUMMARY
# 2026-08-09  kilo
#   - Implemented FillDetector with tracking and retrieval by slot_id.

"""Idempotent fill detector."""

from __future__ import annotations

from dataclasses import dataclass, field
from execution_kernel.types import FillEvent


@dataclass(slots=True)
class FillDetector:
    """Detects fills from broker events and snapshots without duplicates."""

    kernel_id: str = ""
    _seen_fills: set[str] = field(default_factory=set)
    _fills_by_slot: dict[str, list[FillEvent]] = field(default_factory=dict)

    def is_duplicate(self, fill_id: str) -> bool:
        """Return True if the fill_id has already been processed."""
        return fill_id in self._seen_fills

    def record_fill(self, fill_id: str, fill_event: FillEvent) -> None:
        """Record a fill, ignoring duplicates. Maps fill to slot_id if present."""
        if self.is_duplicate(fill_id):
            return
        
        self._seen_fills.add(fill_id)
        
        slot_id = fill_event.tags.get("slot_id")
        if slot_id:
            self._fills_by_slot.setdefault(slot_id, []).append(fill_event)

    def get_fills_for_slot(self, slot_id: str) -> list[FillEvent]:
        """Return all seen fills associated with the given slot_id."""
        return self._fills_by_slot.get(slot_id, [])

__all__ = ["FillDetector"]
