# CHANGE_SUMMARY
# 2026-08-09  kilo
#   - Created execution_kernel.account.capacity stub.
# WHY: Per-account capacity allocation prevents overfill when multiple
#      strategy slots trade the same account.

"""Per-account capacity allocator."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class CapacityAllocator:
    """Allocates contracts across strategy slots on a shared account."""

    account_id: str = ""


__all__ = ["CapacityAllocator"]
