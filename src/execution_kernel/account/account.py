# CHANGE_SUMMARY
# 2026-08-09  kilo
#   - Created execution_kernel.account.account stub.
# 2026-08-10  kilo
#   - Added credentials_ref, max_contracts, and daily_loss_limit to Account so
#     the dashboard can store account-level risk/config refs.
# 2026-08-10  swarm_impl
#   - Added ``sync_positions`` flag to ``AccountGroup`` so the kernel can
#     distinguish "broadcast to all members" groups from "keep positions
#     identical across members" sync groups.
# WHY: Account and AccountGroup are the core primitives for multi-account
#      command routing. Sync mode is required so strategies can run the same
#      signal across multiple prop-firm accounts without manual drift repair.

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
    credentials_ref: str = ""
    max_contracts: int = 0
    daily_loss_limit: float = 0.0
    kill_switch_active: bool = False


@dataclass(frozen=True, slots=True)
class AccountGroup:
    """A named group of accounts that can be targeted together.

    When ``sync_positions`` is ``True``, the group is treated as a single
    logical account: all members are expected to carry identical signed
    positions for every symbol. The kernel can evaluate divergence and emit
    repair commands to bring laggard members back in line.
    """

    group_id: str
    account_ids: list[AccountId] = field(default_factory=list)
    sync_positions: bool = False


__all__ = ["Account", "AccountGroup"]
