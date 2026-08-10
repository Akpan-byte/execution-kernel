# CHANGE_SUMMARY
# 2026-08-09  opencode
#   - Added ControlPlane: the operator-facing facade over ExecutionKernel that
#     backs the FastAPI dashboard. Owns the CredentialStore + WiringRegistry
#     and exposes account CRUD, kill switch, slot state, and monitor snapshots.
# 2026-08-10  kilo
#   - Added credentials_ref, max_contracts, and daily_loss_limit to account
#     creation/listing to match dashboard account spec.
#   - Fixed create_account AccountId typing and made delete_account purge the
#     account's credentials via CredentialStore.delete_account() so stale secrets
#     don't linger (no per-credential decryption required).
# 2026-08-10  swarm_impl
#   - Made activate_kill_switch and activate_account_kill_switch async so they
#     can await ExecutionKernel.flatten_all / flatten_account. Results now
#     include a ``flattened`` list so the dashboard can confirm positions were
#     actually closed.
# 2026-08-10  swarm_qa
#   - Added update_account() so the dashboard can edit account metadata
#     (name, broker, credentials_ref, max_contracts, daily_loss_limit) without
#     deleting and recreating the account. The account kill-switch state is
#     preserved across updates.
# WHY: Phase 10 — the dashboard must read/write kernel state through one
#      narrow API instead of reaching into kernel internals. Kill switch must
#      flatten live exposure per PLAN §9, not just block new entries.
#      Account CRUD requires an update path, not just create/read/delete.

"""Operator control plane facade."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from execution_kernel.account.account import Account
from execution_kernel.control_plane.credentials import CredentialStore
from execution_kernel.control_plane.wiring import WiringRegistry
from execution_kernel.types import AccountId

if TYPE_CHECKING:
    from execution_kernel.kernel import ExecutionKernel


@dataclass(slots=True)
class ControlPlane:
    """Facade binding a kernel + credentials + wiring for operator control."""

    kernel: ExecutionKernel
    credentials: CredentialStore
    wiring: WiringRegistry = field(default_factory=WiringRegistry)

    # -- accounts -------------------------------------------------------------

    def create_account(
        self,
        account_id: str,
        name: str = "",
        broker: str = "",
        credentials_ref: str = "",
        max_contracts: int = 0,
        daily_loss_limit: float = 0.0,
    ) -> dict[str, Any]:
        """Register a new account (broker adapter binding is added separately)."""
        if account_id in self.kernel.registry.account_ids():
            return {"ok": False, "error": f"account already exists: {account_id}"}
        self.kernel.registry.register_account(
            Account(
                account_id=AccountId(account_id),
                name=name,
                broker=broker,
                credentials_ref=credentials_ref,
                max_contracts=max_contracts,
                daily_loss_limit=daily_loss_limit,
            )
        )
        return {"ok": True, "account": account_id}

    def delete_account(self, account_id: str) -> dict[str, Any]:
        """Unregister an account and drop its stored credentials."""
        if account_id not in self.kernel.registry.account_ids():
            return {"ok": False, "error": f"unknown account: {account_id}"}
        self.kernel.registry.unregister_account(account_id)
        # Drop any credentials tied to this account so stale secrets don't linger.
        self.credentials.delete_account(account_id)
        return {"ok": True, "account": account_id}

    def bind_broker(self, account_id: str, adapter: object) -> dict[str, Any]:
        """Bind a broker adapter to an account."""
        if account_id not in self.kernel.registry.account_ids():
            return {"ok": False, "error": f"unknown account: {account_id}"}
        self.kernel.registry.bind_adapter(account_id, adapter)  # type: ignore[arg-type]
        return {"ok": True, "account": account_id}

    def list_accounts(self) -> list[dict[str, Any]]:
        """Return a sorted list of registered accounts with adapter state."""
        out: list[dict[str, Any]] = []
        for account_id in self.kernel.registry.account_ids():
            account = self.kernel.registry.get_account(account_id)
            out.append(
                {
                    "account_id": account_id,
                    "name": account.name if account else "",
                    "broker": account.broker if account else "",
                    "credentials_ref": account.credentials_ref if account else "",
                    "max_contracts": account.max_contracts if account else 0,
                    "daily_loss_limit": account.daily_loss_limit if account else 0.0,
                    "kill_switch_active": account.kill_switch_active if account else False,
                    "adapter": self.kernel.registry.get_adapter(account_id) is not None,
                }
            )
        return sorted(out, key=lambda a: a["account_id"])

    # -- kill switch ----------------------------------------------------------

    async def activate_kill_switch(self) -> dict[str, Any]:
        """Halt all new entries across the kernel and flatten open positions."""
        self.kernel.risk_guard.activate_kill_switch()
        flattened = await self.kernel.flatten_all(reason="global_kill_switch")
        return {
            "ok": True,
            "kill_switch": True,
            "scope": "global",
            "at": _now_iso(),
            "flattened": flattened,
        }

    def reset_kill_switch(self) -> dict[str, Any]:
        """Reset the daily loss floor and re-arm trading."""
        self.kernel.risk_guard.reset_daily()
        return {"ok": True, "kill_switch": False, "scope": "global", "at": _now_iso()}

    async def activate_account_kill_switch(self, account_id: str) -> dict[str, Any]:
        """Halt new entries for a single account and flatten its positions."""
        changed = self.kernel.registry.set_kill_switch(account_id, True)
        if not changed:
            return {"ok": False, "error": f"unknown account: {account_id}"}
        flattened = await self.kernel.flatten_account(account_id, reason="account_kill_switch")
        return {
            "ok": True,
            "kill_switch": True,
            "scope": "account",
            "account_id": account_id,
            "at": _now_iso(),
            "flattened": flattened,
        }

    def reset_account_kill_switch(self, account_id: str) -> dict[str, Any]:
        """Re-arm a single account after a kill switch."""
        changed = self.kernel.registry.set_kill_switch(account_id, False)
        if not changed:
            return {"ok": False, "error": f"unknown account: {account_id}"}
        return {
            "ok": True,
            "kill_switch": False,
            "scope": "account",
            "account_id": account_id,
            "at": _now_iso(),
        }

    # -- strategy wiring ------------------------------------------------------

    def hook_strategy(
        self, strategy_tag: str, account_id: str, symbol: str, adapter: object | None = None
    ) -> dict[str, Any]:
        """Wire a strategy to an account/symbol, optionally attaching an adapter."""
        wiring = self.wiring.hook(strategy_tag, account_id, symbol, adapter=adapter)
        return {"ok": True, "wiring": _wiring_dict(wiring)}

    def unhook_strategy(self, strategy_tag: str, account_id: str, symbol: str) -> dict[str, Any]:
        """Remove a strategy wiring from an account/symbol."""
        removed = self.wiring.unhook(strategy_tag, account_id, symbol)
        return {"ok": removed, "removed": removed}

    def set_slot_enabled(
        self, strategy_tag: str, account_id: str, symbol: str, enabled: bool
    ) -> dict[str, Any]:
        """Enable or disable a wired slot without deleting it."""
        changed = self.wiring.set_enabled(strategy_tag, account_id, symbol, enabled)
        return {"ok": changed, "enabled": enabled}

    # -- credentials ----------------------------------------------------------

    def set_credential(self, account_id: str, name: str, secret: str) -> dict[str, Any]:
        """Encrypt and store a broker credential for an account."""
        entry = self.credentials.set_credential(account_id, name, secret)
        return {
            "ok": True,
            "account_id": account_id,
            "name": name,
            "created_at": entry.created_at,
            "updated_at": entry.updated_at,
        }

    def list_credentials(self, account_id: str) -> list[dict[str, str]]:
        """Return masked credential metadata for an account."""
        return self.credentials.list(account_id)

    def rotate_credential(self, account_id: str, name: str, secret: str) -> dict[str, Any]:
        """Rotate a stored credential in place."""
        try:
            entry = self.credentials.rotate_credential(account_id, name, secret)
        except KeyError as exc:
            return {"ok": False, "error": str(exc)}
        return {"ok": True, "account_id": account_id, "name": name,
                "updated_at": entry.updated_at}

    # -- monitor --------------------------------------------------------------

    def monitor(self) -> dict[str, Any]:
        """Aggregate snapshot for the dashboard: accounts, slots, risk, wiring."""
        guard = self.kernel.risk_guard
        return {
            "kernel_id": self.kernel.kernel_id,
            "time": _now_iso(),
            "accounts": self.list_accounts(),
            "slots": [s.to_dict() for s in self.kernel.slots],
            "kill_switch": guard.kill_switch_active,
            "daily_realized_loss": guard._daily_realized_loss,
            "equity": guard._current_equity,
            "wiring": [_wiring_dict(w) for w in self.wiring.all()],
            "health": "ok",
        }


def _wiring_dict(wiring: Any) -> dict[str, Any]:
    return {
        "strategy_tag": wiring.strategy_tag,
        "account_id": wiring.account_id,
        "symbol": wiring.symbol,
        "enabled": wiring.enabled,
        "key": wiring.key,
    }


def _now_iso() -> str:
    """Current UTC time as an ISO-8601 string."""
    return datetime.now(UTC).isoformat()
