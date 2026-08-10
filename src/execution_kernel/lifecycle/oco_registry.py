# CHANGE_SUMMARY
# 2026-08-09  subagent
#   - Extended OCORegistry with mutable pair tracking and per-leg metadata.
#   - Added register_pair, sibling, symbol, account_id, and remove helpers
#     used by execution_kernel.broker.projectx.ProjectXAdapter.
# WHY: The adapter manages synthetic OCO pairs locally and needs bidirectional
#      lookup plus symbol/account context to cancel survivors and flatten on
#      double fills.

"""OCO / bracket leg tracking registry."""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(slots=True)
class OCORegistry:
    """Local registry of OCO and bracket order relationships.

    Stores bidirectional sibling mappings so that either leg of an OCO pair
    can be resolved from the other, plus the symbol and account context
    needed to cancel the survivor or flatten a double-fill race.
    """

    pairs: dict[str, str] = field(default_factory=dict)
    _symbol: dict[str, str] = field(default_factory=dict, repr=False)
    _account_id: dict[str, str] = field(default_factory=dict, repr=False)

    def register_pair(
        self,
        a: str | int,
        b: str | int,
        *,
        symbol: str | None = None,
        account_id: str | None = None,
    ) -> None:
        """Register ``a`` and ``b`` as OCO siblings."""
        a_key, b_key = str(a), str(b)
        self.pairs[a_key] = b_key
        self.pairs[b_key] = a_key
        if symbol is not None:
            self._symbol[a_key] = symbol
            self._symbol[b_key] = symbol
        if account_id is not None:
            self._account_id[a_key] = str(account_id)
            self._account_id[b_key] = str(account_id)

    def sibling(self, order_id: str | int) -> str | None:
        """Return the sibling order id for ``order_id`` if known."""
        return self.pairs.get(str(order_id))

    def symbol(self, order_id: str | int) -> str | None:
        """Return the symbol associated with ``order_id`` if known."""
        return self._symbol.get(str(order_id))

    def account_id(self, order_id: str | int) -> str | None:
        """Return the account id associated with ``order_id`` if known."""
        return self._account_id.get(str(order_id))

    def remove(self, order_id: str | int) -> None:
        """Remove ``order_id`` and its sibling from the registry."""
        key = str(order_id)
        sibling = self.pairs.pop(key, None)
        if sibling is not None:
            self.pairs.pop(sibling, None)
            self._symbol.pop(sibling, None)
            self._account_id.pop(sibling, None)
        self._symbol.pop(key, None)
        self._account_id.pop(key, None)


__all__ = ["OCORegistry"]
