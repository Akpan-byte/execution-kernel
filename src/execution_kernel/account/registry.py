# CHANGE_SUMMARY
# 2026-08-09  kilo
#   - Created execution_kernel.account.registry stub.
# WHY: Account registry will route strategy commands to the right broker
#      adapter and track account membership in groups.
#
# 2026-08-09  opencode
#   - Replaced the frozen dataclass stub with a working registry: register /
#     unregister accounts and groups, resolve a command target to concrete
#     account IDs, and look up the broker adapter responsible for an account.
# WHY: Phase 7 — multi-account command routing needs a concrete mapper between
#      accounts, groups, and broker adapters.

"""Account registry and command routing."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from execution_kernel.account.account import Account, AccountGroup

if TYPE_CHECKING:
    from execution_kernel.broker.adapter import BrokerAdapter


@dataclass(slots=True)
class AccountRegistry:
    """Registry of accounts, groups, and their broker adapters."""

    _accounts: dict[str, Account] = field(default_factory=dict, repr=False)
    _groups: dict[str, AccountGroup] = field(default_factory=dict, repr=False)
    _adapters: dict[str, BrokerAdapter] = field(default_factory=dict, repr=False)

    def register_account(self, account: Account, adapter: BrokerAdapter | None = None) -> None:
        """Register an account, optionally binding its broker adapter."""
        self._accounts[str(account.account_id)] = account
        if adapter is not None:
            self._adapters[str(account.account_id)] = adapter

    def bind_adapter(self, account_id: str, adapter: BrokerAdapter) -> None:
        """Bind or replace the broker adapter for an account."""
        self._adapters[str(account_id)] = adapter

    def unregister_account(self, account_id: str) -> None:
        """Remove an account (and its adapter binding)."""
        key = str(account_id)
        self._accounts.pop(key, None)
        self._adapters.pop(key, None)

    def get_account(self, account_id: str) -> Account | None:
        return self._accounts.get(str(account_id))

    def update_account(self, account: Account) -> None:
        """Replace an already-registered account (e.g. toggle kill switch)."""
        key = str(account.account_id)
        if key not in self._accounts:
            raise KeyError(f"unknown account: {key}")
        self._accounts[key] = account

    def set_kill_switch(self, account_id: str, active: bool) -> bool:
        """Activate or reset the per-account kill switch."""
        account = self.get_account(account_id)
        if account is None:
            return False
        self._accounts[str(account_id)] = account.__class__(
            account_id=account.account_id,
            name=account.name,
            broker=account.broker,
            credentials_ref=account.credentials_ref,
            max_contracts=account.max_contracts,
            daily_loss_limit=account.daily_loss_limit,
            kill_switch_active=active,
        )
        return True

    def get_adapter(self, account_id: str) -> BrokerAdapter | None:
        return self._adapters.get(str(account_id))

    def register_group(self, group: AccountGroup) -> None:
        """Register a named group of accounts."""
        self._groups[group.group_id] = group

    def unregister_group(self, group_id: str) -> None:
        self._groups.pop(group_id, None)

    def get_group(self, group_id: str) -> AccountGroup | None:
        return self._groups.get(group_id)

    def resolve(self, target: Account | AccountGroup | str | None) -> list[str]:
        """Translate a command target into concrete account IDs.

        Accepts an account, an account group, a raw account id, or None (which
        resolves to every registered account).  Group members that are not yet
        registered as accounts are skipped.
        """
        if target is None:
            return list(self._accounts.keys())
        if isinstance(target, str):
            # Try as an account id first, then as a group id.
            if target in self._accounts:
                return [target]
            group = self._groups.get(target)
            if group is not None:
                return [a for a in group.account_ids if str(a) in self._accounts]
            return []
        if isinstance(target, AccountGroup):
            return [str(a) for a in target.account_ids if str(a) in self._accounts]
        # Account instance
        return [str(target.account_id)]

    def account_ids(self) -> list[str]:
        return list(self._accounts.keys())

    def group_ids(self) -> list[str]:
        return list(self._groups.keys())

    def __len__(self) -> int:
        return len(self._accounts)


__all__ = ["AccountRegistry"]
