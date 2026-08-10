# CHANGE_SUMMARY
# 2026-08-09  kilo
#   - Created execution_kernel.account.account stub.
# WHY: Account and AccountGroup are the core primitives for multi-account
#      command routing.

"""Account and account-group models."""

from __future__ import annotations

from dataclasses import dataclass, field

from execution_kernel.types import AccountId


@dataclass(frozen=True, slots=True)
class Account:
    """A single prop-firm / broker account."""

    account_id: AccountId
    name: str = ""
    broker: str = ""


@dataclass(frozen=True, slots=True)
class AccountGroup:
    """A named group of accounts that can be targeted together."""

    group_id: str
    account_ids: list[AccountId] = field(default_factory=list)


__all__ = ["Account", "AccountGroup"]
