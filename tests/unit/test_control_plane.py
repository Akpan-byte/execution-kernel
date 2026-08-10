# CHANGE_SUMMARY
# 2026-08-09  opencode
#   - Added control-plane tests: encrypted credential round-trip + rotation,
#     wiring hook/unhook/enable, account CRUD through the facade, kill switch,
#     monitor snapshot, and FastAPI endpoint coverage via TestClient.
# WHY: Phase 10 — the dashboard surface must be covered before operators rely
#      on it.

"""Tests for the Phase 10 control plane (facade + FastAPI surface)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from pydantic import BaseModel

from execution_kernel.config import KernelConfig
from execution_kernel.control_plane import build_control_plane
from execution_kernel.control_plane.api import build_control_plane_app
from execution_kernel.control_plane.credentials import CredentialStore
from execution_kernel.kernel import ExecutionKernel

pytest.importorskip("fastapi")
pytest.importorskip("httpx")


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
        """Masked output must not contain the plaintext secret."""
        store.set_credential("acct-1", "api_key", "super-secret-xyz")
        masked = store.get_masked("acct-1", "api_key")
        assert "super-secret-xyz" not in masked
        assert masked.startswith("s") and masked.endswith("z")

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


# -- facade -------------------------------------------------------------------


class TestControlPlane:
    """Control plane facade operations."""

    def test_account_crud(self, plane: Any) -> None:
        """Accounts can be created, listed, and removed via the facade."""
        assert plane.create_account("acct-1", "Demo", "projectx")["ok"]
        assert not plane.create_account("acct-1")["ok"]  # dup rejected
        accounts = plane.list_accounts()
        assert accounts[0]["account_id"] == "acct-1"
        assert plane.delete_account("acct-1")["ok"]
        assert plane.list_accounts() == []

    def test_kill_switch_blocks_entries(self, plane: Any, kernel: ExecutionKernel) -> None:
        """The kill switch blocks pre-order checks until reset."""
        assert not kernel.risk_guard.kill_switch_active
        plane.activate_kill_switch()
        assert kernel.risk_guard.kill_switch_active
        assert kernel.risk_guard.check_pre_order()[0] is False
        plane.reset_kill_switch()
        assert kernel.risk_guard.check_pre_order()[0] is True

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
        post = self.client.post("/accounts", json={"account_id": "acct-1", "name": "Demo"})
        assert post.status_code == 200 and post.json()["ok"]
        get = self.client.get("/accounts")
        assert get.json()[0]["account_id"] == "acct-1"
        dup = self.client.post("/accounts", json={"account_id": "acct-1"})
        assert dup.status_code == 409

    def test_kill_switch_endpoints(self) -> None:
        """Kill switch activate/reset round-trips over HTTP."""
        assert self.client.post("/killswitch/activate").json()["kill_switch"] is True
        assert self.client.post("/killswitch/reset").json()["kill_switch"] is False

    def test_credential_set_and_masked_list(self) -> None:
        """Credentials set over HTTP list back masked."""
        r = self.client.post(
            "/credentials", json={"account_id": "acct-1", "name": "api_key", "secret": "s3cr3t"}
        )
        assert r.status_code == 200 and r.json()["ok"]
        listed = self.client.get("/credentials/acct-1").json()
        assert "s3cr3t" not in listed[0]["masked"]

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


# Keep BaseModel import referenced for potential schema reuse without lint noise.
_SchemaAnchor = BaseModel  # noqa: F401
