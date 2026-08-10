# CHANGE_SUMMARY
# 2026-08-09  opencode
#   - Added control-plane tests: encrypted credential round-trip + rotation,
#     wiring hook/unhook/enable, account CRUD through the facade, kill switch,
#     monitor snapshot, and FastAPI endpoint coverage via TestClient.
# 2026-08-10  kilo
#   - Added coverage for account-level fields (credentials_ref, max_contracts,
#     daily_loss_limit), credential cleanup on account deletion, rotate/delete
#     credential endpoints, and missing 404 paths.
#   - Added security-focused tests: store/key file permissions are 0o600,
#     insecure key-file permissions raise PermissionError, rotate endpoint uses
#     request body (not query params), and account deletion purges credentials.
# 2026-08-10  swarm_impl
#   - Updated kill-switch facade tests to await the now-async activate methods.
#   - Added tests verifying global and per-account kill switches flatten open
#     positions through the facade and the FastAPI control-plane endpoints.
# 2026-08-10  kilo
#   - Added dashboard-critical endpoint tests: successful account deletion,
#     credential overwrite via the dashboard's Set/Rotate path (POST
#     /credentials), unhook wiring 404, and per-account kill-switch flattening
#     through the REST surface.
# WHY: Phase 10 — the dashboard surface must be covered before operators rely
#      on it. Kill switch must flatten live exposure, so tests verify the full
#      flow from API -> ControlPlane -> ExecutionKernel -> broker close.

"""Tests for the Phase 10 control plane (facade + FastAPI surface)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from cryptography.fernet import Fernet
from fastapi.testclient import TestClient
from pydantic import BaseModel

from execution_kernel.config import KernelConfig
from execution_kernel.control_plane import build_control_plane
from execution_kernel.control_plane.api import build_control_plane_app
from execution_kernel.control_plane.credentials import CredentialStore
from execution_kernel.kernel import ExecutionKernel
from execution_kernel.strategy.slot import SlotState
from execution_kernel.types import (
    CancelResult,
    CloseResult,
    ModifyResult,
    OrderResult,
    PositionSnapshot,
    Side,
)

pytest.importorskip("fastapi")
pytest.importorskip("httpx")


class FakeAdapter:
    """Minimal broker adapter double for kill-switch flatten tests."""

    def __init__(self) -> None:
        self.closes: list[tuple[str, str]] = []

    async def place_order(self, intent: Any) -> OrderResult:
        return OrderResult(success=True, order_id="o1")

    async def cancel_order(self, order_id: str) -> CancelResult:
        return CancelResult(success=True, order_id=order_id)

    async def modify_order(self, order_id: str, update: Any) -> ModifyResult:
        return ModifyResult(success=True, order_id=order_id)

    async def get_positions(self, account: str) -> list[PositionSnapshot]:
        return []

    async def get_orders(self, account: str) -> list[Any]:
        return []

    async def close_position(self, account: str, symbol: str) -> CloseResult:
        self.closes.append((account, symbol))
        return CloseResult(success=True, closed_qty=1)


@pytest.fixture()
def kernel(tmp_path: Path) -> ExecutionKernel:
    """A throwaway execution kernel bound to a temp data dir."""
    return ExecutionKernel(config=KernelConfig(data_dir=tmp_path), kernel_id="ctl-test")


@pytest.fixture()
def plane(kernel: ExecutionKernel, tmp_path: Path) -> Any:
    """A control plane facade wired to the fixture kernel."""
    return build_control_plane(kernel, tmp_path)


@pytest.fixture()
def store(tmp_path: Path) -> CredentialStore:
    """A throwaway encrypted credential store on disk."""
    return CredentialStore(
        key_path=tmp_path / "c.key", store_path=tmp_path / "c.json"
    )


# -- credential store ---------------------------------------------------------


class TestCredentialStore:
    """Encrypted credential store behaviour."""

    def test_roundtrip_encrypts_at_rest(self, store: CredentialStore) -> None:
        """Secrets are encrypted at rest and decrypt to the original value."""
        store.set_credential("acct-1", "api_key", "secret-abc-123")
        raw = store._store_path.read_text()
        assert "secret-abc-123" not in raw
        assert store.get_plaintext("acct-1", "api_key") == "secret-abc-123"

    def test_masked_view_never_leaks_full_secret(self, store: CredentialStore) -> None:
        """Masked output must not contain the plaintext secret or any characters."""
        store.set_credential("acct-1", "api_key", "super-secret-xyz")
        masked = store.get_masked("acct-1", "api_key")
        assert "super-secret-xyz" not in masked
        assert masked == "***16 chars***"

    def test_rotate_keeps_created_at(self, store: CredentialStore) -> None:
        """Rotation updates the value but preserves the original creation time."""
        first = store.set_credential("acct-1", "key", "v1")
        rotated = store.rotate_credential("acct-1", "key", "v2")
        assert rotated.created_at == first.created_at
        assert store.get_plaintext("acct-1", "key") == "v2"

    def test_delete_and_missing(self, store: CredentialStore) -> None:
        """Deleted credentials vanish and are unreadable afterwards."""
        store.set_credential("acct-1", "key", "v1")
        assert len(store.list("acct-1")) == 1
        store.delete("acct-1", "key")
        assert store.list("acct-1") == []
        with pytest.raises(KeyError):
            store.get_plaintext("acct-1", "key")

    def test_persists_across_reload(self, tmp_path: Path) -> None:
        """Credentials survive a store reload from disk."""
        store = CredentialStore(
            key_path=tmp_path / "c.key", store_path=tmp_path / "c.json"
        )
        store.set_credential("acct-1", "key", "persisted")
        reloaded = CredentialStore(
            key_path=tmp_path / "c.key", store_path=tmp_path / "c.json"
        )
        assert reloaded.get_plaintext("acct-1", "key") == "persisted"

    def test_store_files_are_owner_only(self, store: CredentialStore, tmp_path: Path) -> None:
        """Encrypted store and Fernet key files are created with 0o600 permissions."""
        store.set_credential("acct-1", "key", "value")
        key_mode = (tmp_path / "c.key").stat().st_mode & 0o777
        store_mode = (tmp_path / "c.json").stat().st_mode & 0o777
        assert key_mode == 0o600, f"key file mode was {oct(key_mode)}"
        assert store_mode == 0o600, f"store file mode was {oct(store_mode)}"

    def test_insecure_key_file_permissions_raise(self, tmp_path: Path) -> None:
        """Loading a Fernet key file that is readable by others is rejected."""
        key_path = tmp_path / "c.key"
        store_path = tmp_path / "c.json"
        key_path.write_text(Fernet.generate_key().decode("ascii"))
        key_path.chmod(0o644)
        with pytest.raises(PermissionError):
            CredentialStore(key_path=key_path, store_path=store_path)


# -- facade -------------------------------------------------------------------


class TestControlPlane:
    """Control plane facade operations."""

    def test_account_crud(self, plane: Any) -> None:
        """Accounts can be created, listed, and removed via the facade."""
        assert plane.create_account(
            "acct-1", "Demo", "projectx", "cred-ref", 10, 500.0
        )["ok"]
        assert not plane.create_account("acct-1")["ok"]  # dup rejected
        accounts = plane.list_accounts()
        assert accounts[0]["account_id"] == "acct-1"
        assert accounts[0]["credentials_ref"] == "cred-ref"
        assert accounts[0]["max_contracts"] == 10
        assert accounts[0]["daily_loss_limit"] == 500.0
        assert plane.delete_account("acct-1")["ok"]
        assert plane.list_accounts() == []

    def test_delete_account_drops_credentials(self, plane: Any) -> None:
        """Deleting an account purges its encrypted credentials."""
        plane.create_account("acct-1")
        plane.set_credential("acct-1", "api_key", "secret")
        assert plane.list_credentials("acct-1")
        assert plane.delete_account("acct-1")["ok"]
        assert plane.list_credentials("acct-1") == []

    def test_account_delete_removes_credentials(self, plane: Any) -> None:
        """Deleting an account purges its stored credentials."""
        plane.create_account("acct-1")
        plane.set_credential("acct-1", "api_key", "secret")
        assert len(plane.list_credentials("acct-1")) == 1
        plane.delete_account("acct-1")
        assert plane.list_credentials("acct-1") == []

    @pytest.mark.anyio
    async def test_kill_switch_blocks_entries(
        self, plane: Any, kernel: ExecutionKernel
    ) -> None:
        """The kill switch blocks pre-order checks until reset."""
        assert not kernel.risk_guard.kill_switch_active
        await plane.activate_kill_switch()
        assert kernel.risk_guard.kill_switch_active
        assert kernel.risk_guard.check_pre_order()[0] is False
        plane.reset_kill_switch()
        assert kernel.risk_guard.check_pre_order()[0] is True

    @pytest.mark.anyio
    async def test_account_kill_switch_blocks_entries(
        self, plane: Any, kernel: ExecutionKernel
    ) -> None:
        """Per-account kill switch blocks entries for that account only."""
        from execution_kernel.broker.paper import PaperBrokerAdapter

        plane.create_account("acct-killed", "Killed", "paper")
        plane.create_account("acct-live", "Live", "paper")
        kernel.registry.bind_adapter("acct-killed", PaperBrokerAdapter())
        kernel.registry.bind_adapter("acct-live", PaperBrokerAdapter())

        assert (await plane.activate_account_kill_switch("acct-killed"))["ok"]
        killed_account = kernel.registry.get_account("acct-killed")
        assert killed_account is not None
        assert killed_account.kill_switch_active
        live_account = kernel.registry.get_account("acct-live")
        assert live_account is not None
        assert not live_account.kill_switch_active

        assert not (await plane.activate_account_kill_switch("missing-account"))["ok"]

    @pytest.mark.anyio
    async def test_global_kill_switch_flattens_open_positions(
        self, plane: Any, kernel: ExecutionKernel
    ) -> None:
        """Activating the global kill switch flattens every open slot."""
        plane.create_account("acct-1", "Demo", "paper")
        adapter = FakeAdapter()
        kernel.registry.bind_adapter("acct-1", adapter)

        slot = kernel.ensure_slot("acct-1", "NQ", "ORB_V5")
        slot.mark_entry_sent()
        slot.mark_entry_acked(Side.BUY, 2, 100.0)
        assert slot.has_position

        result = await plane.activate_kill_switch()
        assert result["ok"]
        assert result["kill_switch"] is True
        assert result["scope"] == "global"
        assert len(result["flattened"]) == 1
        assert result["flattened"][0]["ok"]
        assert adapter.closes == [("acct-1", "NQ")]
        assert slot.state == SlotState.FLAT

    @pytest.mark.anyio
    async def test_account_kill_switch_flattens_only_target_account(
        self, plane: Any, kernel: ExecutionKernel
    ) -> None:
        """Per-account kill switch flattens only that account's positions."""
        plane.create_account("acct-a", "A", "paper")
        plane.create_account("acct-b", "B", "paper")
        adapter_a = FakeAdapter()
        adapter_b = FakeAdapter()
        kernel.registry.bind_adapter("acct-a", adapter_a)
        kernel.registry.bind_adapter("acct-b", adapter_b)

        slot_a = kernel.ensure_slot("acct-a", "NQ", "ORB_V5")
        slot_a.mark_entry_sent()
        slot_a.mark_entry_acked(Side.BUY, 1, 100.0)
        slot_b = kernel.ensure_slot("acct-b", "NQ", "ORB_V5")
        slot_b.mark_entry_sent()
        slot_b.mark_entry_acked(Side.BUY, 1, 100.0)

        result = await plane.activate_account_kill_switch("acct-a")
        assert result["ok"]
        assert result["flattened"][0]["slot"] == slot_a.slot_id
        assert adapter_a.closes == [("acct-a", "NQ")]
        assert adapter_b.closes == []
        assert slot_a.state == SlotState.FLAT
        assert slot_b.state == SlotState.WORKING

    def test_account_kill_switch_endpoints(self) -> None:
        """Per-account kill switch can be toggled over HTTP."""
        # Local imports avoid failing collection when fastapi is absent.
        from execution_kernel.config import KernelConfig
        from execution_kernel.control_plane import build_control_plane
        from execution_kernel.control_plane.api import build_control_plane_app
        from execution_kernel.kernel import ExecutionKernel

        kernel = ExecutionKernel(config=KernelConfig(data_dir=Path(".")), kernel_id="ks-test")
        plane = build_control_plane(kernel, Path("."))
        plane.create_account("acct-1")
        client = TestClient(build_control_plane_app(plane))

        on = client.post("/killswitch/activate/acct-1")
        assert on.status_code == 200 and on.json()["kill_switch"] is True
        assert on.json()["scope"] == "account"
        snap = client.get("/monitor").json()
        account = next(a for a in snap["accounts"] if a["account_id"] == "acct-1")
        assert account["kill_switch_active"] is True

        off = client.post("/killswitch/reset/acct-1")
        assert off.status_code == 200 and off.json()["kill_switch"] is False
        assert client.post("/killswitch/activate/missing").status_code == 404

    def test_wiring_hook_unhook_enable(self, plane: Any) -> None:
        """Wiring can be hooked, disabled (kept), and unhooked."""
        plane.create_account("acct-1")
        plane.hook_strategy("ORB_V5", "acct-1", "NQ")
        assert len(plane.wiring.active()) == 1
        plane.set_slot_enabled("ORB_V5", "acct-1", "NQ", False)
        assert plane.wiring.active() == []
        assert len(plane.wiring.all()) == 1  # wiring kept, disabled only
        assert plane.unhook_strategy("ORB_V5", "acct-1", "NQ")["removed"]
        assert plane.wiring.all() == []

    def test_monitor_snapshot_shape(self, plane: Any, kernel: ExecutionKernel) -> None:
        """The monitor snapshot carries accounts, wiring, and health."""
        plane.create_account("acct-1", "Demo", "projectx")
        plane.hook_strategy("ORB_V5", "acct-1", "NQ")
        snap = plane.monitor()
        assert snap["kernel_id"] == kernel.kernel_id
        assert snap["health"] == "ok"
        assert any(a["account_id"] == "acct-1" for a in snap["accounts"])
        assert snap["wiring"][0]["strategy_tag"] == "ORB_V5"


# -- FastAPI surface ----------------------------------------------------------


class TestApi:
    """FastAPI endpoint surface."""

    @pytest.fixture(autouse=True)
    def _client(self, plane: Any) -> None:
        self.client = TestClient(build_control_plane_app(plane))

    def test_health(self) -> None:
        """The health endpoint reports a live kernel."""
        resp = self.client.get("/health")
        assert resp.status_code == 200
        assert resp.json()["ok"] is True

    def test_account_lifecycle(self) -> None:
        """Account creation, duplication, and listing work over HTTP."""
        post = self.client.post(
            "/accounts",
            json={
                "account_id": "acct-1",
                "name": "Demo",
                "broker": "projectx",
                "credentials_ref": "ref-1",
                "max_contracts": 5,
                "daily_loss_limit": 250.0,
            },
        )
        assert post.status_code == 200 and post.json()["ok"]
        get = self.client.get("/accounts")
        account = get.json()[0]
        assert account["account_id"] == "acct-1"
        assert account["broker"] == "projectx"
        assert account["credentials_ref"] == "ref-1"
        assert account["max_contracts"] == 5
        assert account["daily_loss_limit"] == 250.0
        dup = self.client.post("/accounts", json={"account_id": "acct-1"})
        assert dup.status_code == 409
        assert self.client.delete("/accounts/missing").status_code == 404

    def test_kill_switch_endpoints(self) -> None:
        """Kill switch activate/reset round-trips over HTTP."""
        assert self.client.post("/killswitch/activate").json()["kill_switch"] is True
        assert self.client.post("/killswitch/reset").json()["kill_switch"] is False

    def test_kill_switch_endpoint_flattens_positions(self, kernel: ExecutionKernel) -> None:
        """The activate endpoint returns flattened slots when positions exist."""
        self.client.post("/accounts", json={"account_id": "acct-1", "broker": "paper"})
        adapter = FakeAdapter()
        kernel.registry.bind_adapter("acct-1", adapter)

        slot = kernel.ensure_slot("acct-1", "NQ", "ORB_V5")
        slot.mark_entry_sent()
        slot.mark_entry_acked(Side.BUY, 2, 100.0)

        resp = self.client.post("/killswitch/activate")
        assert resp.status_code == 200
        body = resp.json()
        assert body["kill_switch"] is True
        assert body["scope"] == "global"
        assert len(body["flattened"]) == 1
        assert body["flattened"][0]["slot"] == slot.slot_id
        assert adapter.closes == [("acct-1", "NQ")]
        assert slot.state == SlotState.FLAT

    def test_credential_set_and_masked_list(self) -> None:
        """Credentials set over HTTP list back masked."""
        r = self.client.post(
            "/credentials", json={"account_id": "acct-1", "name": "api_key", "secret": "s3cr3t"}
        )
        assert r.status_code == 200 and r.json()["ok"]
        listed = self.client.get("/credentials/acct-1").json()
        assert "s3cr3t" not in listed[0]["masked"]

    def test_credential_rotate_and_delete_endpoints(self) -> None:
        """Credentials can be rotated and deleted over HTTP."""
        self.client.post(
            "/credentials", json={"account_id": "acct-1", "name": "api_key", "secret": "v1"}
        )
        rotate = self.client.put(
            "/credentials/acct-1/api_key", json={"secret": "v2"}
        )
        assert rotate.status_code == 200 and rotate.json()["ok"]
        listed = self.client.get("/credentials/acct-1").json()
        assert "v1" not in listed[0]["masked"] and "v2" not in listed[0]["masked"]
        delete = self.client.delete("/credentials/acct-1/api_key")
        assert delete.status_code == 200 and delete.json()["ok"]
        assert self.client.get("/credentials/acct-1").json() == []
        assert self.client.delete("/credentials/acct-1/api_key").status_code == 404

    def test_credential_rotate_uses_body_not_query(self) -> None:
        """Rotation must accept the new secret in the request body, not the URL."""
        self.client.post(
            "/credentials", json={"account_id": "acct-1", "name": "api_key", "secret": "v1"}
        )
        rotate = self.client.put(
            "/credentials/acct-1/api_key", json={"secret": "v2"}
        )
        assert rotate.status_code == 200 and rotate.json()["ok"]
        listed = self.client.get("/credentials/acct-1").json()
        assert "v1" not in listed[0]["masked"] and "v2" not in listed[0]["masked"]

    def test_credential_delete_endpoint(self) -> None:
        """Credentials can be deleted through the REST surface."""
        self.client.post(
            "/credentials", json={"account_id": "acct-1", "name": "api_key", "secret": "s3cr3t"}
        )
        deleted = self.client.delete("/credentials/acct-1/api_key")
        assert deleted.status_code == 200 and deleted.json()["ok"]
        assert self.client.get("/credentials/acct-1").json() == []
        missing = self.client.delete("/credentials/acct-1/api_key")
        assert missing.status_code == 404

    def test_wiring_endpoints(self) -> None:
        """Wiring hook/enable/disable/unhook round-trips over HTTP."""
        self.client.post("/accounts", json={"account_id": "acct-1"})
        hook = self.client.post(
            "/wiring", json={"strategy_tag": "ORB_V5", "account_id": "acct-1", "symbol": "NQ"}
        )
        assert hook.status_code == 200
        assert self.client.get("/wiring").json()["wiring"][0]["enabled"] is True
        disable = self.client.patch(
            "/wiring/ORB_V5/acct-1/NQ?enabled=false"
        )
        assert disable.status_code == 200 and disable.json()["enabled"] is False
        assert self.client.delete(
            "/wiring/ORB_V5/acct-1/NQ"
        ).json()["removed"] is True

    def test_monitor_endpoint(self, kernel: ExecutionKernel) -> None:
        """The monitor endpoint exposes the kernel snapshot."""
        self.client.post("/accounts", json={"account_id": "acct-1"})
        snap = self.client.get("/monitor").json()
        assert snap["kernel_id"] == kernel.kernel_id

    def test_account_delete_endpoint_success(self) -> None:
        """Account deletion succeeds over HTTP and removes it from monitor."""
        self.client.post("/accounts", json={"account_id": "acct-1", "name": "Demo"})
        delete = self.client.delete("/accounts/acct-1")
        assert delete.status_code == 200 and delete.json()["ok"]
        assert self.client.get("/accounts").json() == []
        snap = self.client.get("/monitor").json()
        assert not any(a["account_id"] == "acct-1" for a in snap["accounts"])

    def test_credential_set_overwrites_existing(self) -> None:
        """The dashboard's Set/Rotate button overwrites an existing credential."""
        self.client.post(
            "/credentials", json={"account_id": "acct-1", "name": "api_key", "secret": "v1"}
        )
        overwrite = self.client.post(
            "/credentials", json={"account_id": "acct-1", "name": "api_key", "secret": "v2"}
        )
        assert overwrite.status_code == 200 and overwrite.json()["ok"]
        listed = self.client.get("/credentials/acct-1").json()
        assert len(listed) == 1
        assert "v1" not in listed[0]["masked"] and "v2" not in listed[0]["masked"]

    def test_unhook_wiring_endpoint_404(self) -> None:
        """Unhooking a non-existent wiring returns 404."""
        assert self.client.delete("/wiring/ORB_V5/acct-1/NQ").status_code == 404

    def test_account_kill_switch_endpoint_flattens_positions(
        self, kernel: ExecutionKernel
    ) -> None:
        """Per-account activate endpoint flattens only that account's positions."""
        self.client.post("/accounts", json={"account_id": "acct-a", "broker": "paper"})
        self.client.post("/accounts", json={"account_id": "acct-b", "broker": "paper"})
        adapter_a = FakeAdapter()
        adapter_b = FakeAdapter()
        kernel.registry.bind_adapter("acct-a", adapter_a)
        kernel.registry.bind_adapter("acct-b", adapter_b)

        slot_a = kernel.ensure_slot("acct-a", "NQ", "ORB_V5")
        slot_a.mark_entry_sent()
        slot_a.mark_entry_acked(Side.BUY, 1, 100.0)
        slot_b = kernel.ensure_slot("acct-b", "NQ", "ORB_V5")
        slot_b.mark_entry_sent()
        slot_b.mark_entry_acked(Side.BUY, 1, 100.0)

        resp = self.client.post("/killswitch/activate/acct-a")
        assert resp.status_code == 200
        body = resp.json()
        assert body["kill_switch"] is True
        assert body["scope"] == "account"
        assert body["account_id"] == "acct-a"
        assert len(body["flattened"]) == 1
        assert body["flattened"][0]["slot"] == slot_a.slot_id
        assert adapter_a.closes == [("acct-a", "NQ")]
        assert adapter_b.closes == []
        assert slot_a.state == SlotState.FLAT
        assert slot_b.state == SlotState.WORKING


# Keep BaseModel import referenced for potential schema reuse without lint noise.
_SchemaAnchor = BaseModel  # noqa: F401
