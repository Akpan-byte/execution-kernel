# CHANGE_SUMMARY
# 2026-08-09  kilo
#   - Created execution_kernel.account.capacity stub.
# WHY: Per-account capacity allocation prevents overfill when multiple
#      strategy slots trade the same account.
# 2026-08-10  qa-agent
#   - Implemented CapacityAllocator as a thin per-account facade over the
#     shared RiskCapacity engine.
# WHY: The kernel currently holds one RiskCapacity instance and scopes exposure
#      by account_id. CapacityAllocator gives a natural per-account object for
#      future wiring (e.g. per-account max contracts from dashboard config) and
#      keeps the account package from remaining an empty stub.

"""Per-account capacity allocator."""

from __future__ import annotations

from dataclasses import dataclass, field

from execution_kernel.risk.capacity import RiskCapacity


@dataclass(slots=True)
class CapacityAllocator:
    """Allocates contracts across strategy slots on a shared account.

    This is a per-account view into a shared :class:`RiskCapacity` instance.
    All calls are scoped to ``account_id`` so that multiple accounts do not
    share the same capacity pool.
    """

    account_id: str = ""
    risk_capacity: RiskCapacity = field(default_factory=RiskCapacity)

    def check_capacity(self, symbol: str, qty: int) -> tuple[bool, str]:
        """Return (allowed, reason) for ``qty`` additional contracts."""
        return self.risk_capacity.check_capacity(symbol, qty, account_id=self.account_id)

    def reserve(self, symbol: str, qty: int) -> None:
        """Reserve capacity when an order is accepted by the broker."""
        self.risk_capacity.reserve(symbol, qty, account_id=self.account_id)

    def release_pending(self, symbol: str, qty: int) -> None:
        """Release pending capacity on cancellation or rejection."""
        self.risk_capacity.release_pending(symbol, qty, account_id=self.account_id)

    def commit_fill(self, symbol: str, qty: int, is_closing: bool) -> None:
        """Commit filled contracts and move them out of pending."""
        self.risk_capacity.commit_fill(symbol, qty, is_closing, account_id=self.account_id)

    def record_fill(self, symbol: str, qty: int, is_closing: bool) -> None:
        """Direct fill recording without pending-release (legacy/tests)."""
        self.risk_capacity.record_fill(symbol, qty, is_closing, account_id=self.account_id)

    def current_exposure(self, symbol: str) -> int:
        """Total committed exposure for this account and symbol."""
        return self.risk_capacity.current_exposure(symbol, account_id=self.account_id)

    def reset(self) -> None:
        """Clear all exposure for this account."""
        self.risk_capacity.reset_account(account_id=self.account_id)


__all__ = ["CapacityAllocator"]
