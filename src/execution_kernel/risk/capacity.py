# CHANGE_SUMMARY
# 2026-08-09  kilo
#   - Implemented RiskCapacity logic
# 2026-08-10  qa-agent
#   - Added per-account exposure isolation so multiple accounts do not share
#     a single global contract counter.
#   - Split exposure into filled exposure and pending exposure so working
#     orders consume capacity before they fill and release it on cancel/reject.
#   - Added reserve(), release_pending(), and commit_fill() methods so the
#     kernel can reserve capacity on placement, commit it on fills, and release
#     it on cancellations without leaking contracts.
# WHY: The previous implementation recorded capacity on order placement as if
#      the order had already filled and never released it when an order was
#      cancelled, causing a permanent capacity leak. Cross-account sharing also
#      violated the requirement that capacity is account-global but not
#      account-crossing.

"""Capacity / sizing rules enforcement."""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(slots=True)
class RiskCapacity:
    """Enforces max-contracts and per-symbol/per-strategy capacity limits.

    Exposure is tracked per account and split into:

    * ``_filled_exposure``  -- contracts that have actually filled.
    * ``_pending_exposure`` -- contracts tied to working orders that have been
      accepted by a broker but have not yet filled or been cancelled.

    ``check_capacity`` looks at filled + pending so two concurrent orders cannot
    overfill an account. Callers must ``reserve`` when a broker accepts an order,
    ``commit_fill`` when a fill is reported, and ``release_pending`` when an
    order is cancelled or rejected.
    """

    kernel_id: str = ""
    max_contracts_per_symbol: dict[str, int] = field(default_factory=dict)
    max_contracts_global: int = 20
    _filled_exposure: dict[str, dict[str, int]] = field(default_factory=dict, repr=False)
    _pending_exposure: dict[str, dict[str, int]] = field(default_factory=dict, repr=False)

    def _account_exposure(self, account_id: str, symbol: str) -> int:
        filled = self._filled_exposure.get(account_id, {}).get(symbol, 0)
        pending = self._pending_exposure.get(account_id, {}).get(symbol, 0)
        return filled + pending

    def _account_symbols(self, account_id: str) -> set[str]:
        filled = self._filled_exposure.get(account_id, {})
        pending = self._pending_exposure.get(account_id, {})
        return set(filled) | set(pending)

    def _total_account_exposure(self, account_id: str) -> int:
        return sum(self._account_exposure(account_id, s) for s in self._account_symbols(account_id))

    def check_capacity(
        self,
        symbol: str,
        qty: int,
        account_id: str = "",
        current_exposure: dict[str, int] | None = None,
    ) -> tuple[bool, str]:
        """Return (allowed, reason) for adding ``qty`` contracts on ``account_id``.

        If ``current_exposure`` is supplied (e.g. from a broker snapshot), it is
        used as the authoritative baseline instead of the internal ledger. This
        lets the kernel enforce limits against broker truth while still keeping
        an internal ledger for fallback and fast-path checks.
        """
        if current_exposure is not None:
            current = current_exposure.get(symbol, 0)
            total_exposure = sum(current_exposure.values())
        else:
            current = self._account_exposure(account_id, symbol)
            total_exposure = self._total_account_exposure(account_id)

        limit_for_symbol = self.max_contracts_per_symbol.get(symbol)
        if limit_for_symbol is not None and current + qty > limit_for_symbol:
            return False, f"Exceeds per-symbol limit of {limit_for_symbol}"

        if total_exposure + qty > self.max_contracts_global:
            return False, f"Exceeds global limit of {self.max_contracts_global}"

        return True, ""

    def reserve(self, symbol: str, qty: int, account_id: str = "") -> None:
        """Reserve capacity when a broker accepts an order."""
        pending = self._pending_exposure.setdefault(account_id, {})
        pending[symbol] = pending.get(symbol, 0) + qty

    def release_pending(self, symbol: str, qty: int, account_id: str = "") -> None:
        """Release pending capacity when an order is cancelled or rejected."""
        pending = self._pending_exposure.get(account_id, {})
        pending[symbol] = max(0, pending.get(symbol, 0) - qty)
        if pending[symbol] == 0:
            pending.pop(symbol, None)

    def commit_fill(
        self, symbol: str, qty: int, is_closing: bool, account_id: str = ""
    ) -> None:
        """Move ``qty`` from pending to filled exposure and adjust position."""
        self.release_pending(symbol, qty, account_id)
        filled = self._filled_exposure.setdefault(account_id, {})
        current = filled.get(symbol, 0)
        if is_closing:
            filled[symbol] = max(0, current - qty)
        else:
            filled[symbol] = current + qty
        if filled[symbol] == 0:
            filled.pop(symbol, None)

    def record_fill(
        self, symbol: str, qty: int, is_closing: bool, account_id: str = ""
    ) -> None:
        """Backward-compatible direct fill recording (no pending release).

        Tests and callers that directly adjust filled exposure without going
        through the reserve/commit cycle can still use this method.
        """
        filled = self._filled_exposure.setdefault(account_id, {})
        current = filled.get(symbol, 0)
        if is_closing:
            filled[symbol] = max(0, current - qty)
        else:
            filled[symbol] = current + qty
        if filled[symbol] == 0:
            filled.pop(symbol, None)

    def current_exposure(self, symbol: str, account_id: str = "") -> int:
        """Total committed exposure (filled + pending) for the account/symbol."""
        return self._account_exposure(account_id, symbol)

    def current_filled_exposure(self, symbol: str, account_id: str = "") -> int:
        """Actually-filled exposure for the account/symbol."""
        return self._filled_exposure.get(account_id, {}).get(symbol, 0)

    def current_pending_exposure(self, symbol: str, account_id: str = "") -> int:
        """Pending exposure for the account/symbol."""
        return self._pending_exposure.get(account_id, {}).get(symbol, 0)

    def reset_account(self, account_id: str = "") -> None:
        """Clear all exposure for an account (e.g. on session reset)."""
        self._filled_exposure.pop(account_id, None)
        self._pending_exposure.pop(account_id, None)


__all__ = ["RiskCapacity"]
