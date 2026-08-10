# CHANGE_SUMMARY
# 2026-08-09  opencode
#   - Added the FastAPI control plane: REST endpoints for account CRUD,
#     strategy hook/unhook + enable/disable, credential set/rotate/list,
#     kill switch, and a live monitor snapshot.
#   - Endpoints assert on concrete request models via pydantic and return
#     plain dicts so the frontend stays model-agnostic.
# WHY: Phase 10 — operators need a dashboard-facing REST surface over the
#      ControlPlane facade.

"""FastAPI control plane for the execution kernel."""

from __future__ import annotations

from typing import Any

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from execution_kernel.control_plane.plane import ControlPlane


class AccountCreate(BaseModel):
    account_id: str = Field(min_length=1)
    name: str = ""
    broker: str = ""


class BindBroker(BaseModel):
    account_id: str = Field(min_length=1)
    adapter: str = Field(min_length=1, description="Adapter key; resolved by the operator")


class CredentialSet(BaseModel):
    account_id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    secret: str = Field(min_length=1)


class WiringRequest(BaseModel):
    strategy_tag: str = Field(min_length=1)
    account_id: str = Field(min_length=1)
    symbol: str = Field(min_length=1)


class EnableRequest(WiringRequest):
    enabled: bool = True


class _Api:
    """Bind app routes to a concrete ControlPlane instance."""

    def __init__(self, plane: ControlPlane) -> None:
        self.plane = plane

    def router(self) -> FastAPI:
        app = FastAPI(title="Execution Kernel Control Plane", version="0.1.0")
        plane = self.plane

        @app.get("/health")
        async def health() -> dict[str, Any]:
            return {"ok": True, "kernel": plane.kernel.kernel_id}

        @app.get("/monitor")
        async def monitor() -> dict[str, Any]:
            return plane.monitor()

        # -- accounts ---------------------------------------------------------

        @app.get("/accounts")
        async def list_accounts() -> list[dict[str, Any]]:
            return plane.list_accounts()

        @app.post("/accounts")
        async def create_account(body: AccountCreate) -> dict[str, Any]:
            result = plane.create_account(body.account_id, body.name, body.broker)
            if not result["ok"]:
                raise HTTPException(status_code=409, detail=result)
            return result

        @app.delete("/accounts/{account_id}")
        async def delete_account(account_id: str) -> dict[str, Any]:
            result = plane.delete_account(account_id)
            if not result["ok"]:
                raise HTTPException(status_code=404, detail=result)
            return result

        # -- credentials ------------------------------------------------------

        @app.post("/credentials")
        async def set_credential(body: CredentialSet) -> dict[str, Any]:
            return plane.set_credential(body.account_id, body.name, body.secret)

        @app.put("/credentials/{account_id}/{name}")
        async def rotate_credential(account_id: str, name: str, secret: str) -> dict[str, Any]:
            return plane.rotate_credential(account_id, name, secret)

        @app.get("/credentials/{account_id}")
        async def list_credentials(account_id: str) -> list[dict[str, str]]:
            return plane.list_credentials(account_id)

        # -- kill switch ------------------------------------------------------

        @app.post("/killswitch/activate")
        async def killswitch_on() -> dict[str, Any]:
            return plane.activate_kill_switch()

        @app.post("/killswitch/reset")
        async def killswitch_off() -> dict[str, Any]:
            return plane.reset_kill_switch()

        # -- wiring -----------------------------------------------------------

        @app.get("/wiring")
        async def list_wiring() -> dict[str, Any]:
            return {"wiring": plane.monitor()["wiring"]}

        @app.post("/wiring")
        async def hook_wiring(body: WiringRequest) -> dict[str, Any]:
            return plane.hook_strategy(body.strategy_tag, body.account_id, body.symbol)

        @app.delete("/wiring/{strategy_tag}/{account_id}/{symbol}")
        async def unhook_wiring(strategy_tag: str, account_id: str, symbol: str) -> dict[str, Any]:
            result = plane.unhook_strategy(strategy_tag, account_id, symbol)
            if not result["ok"]:
                raise HTTPException(status_code=404, detail="nothing wired")
            return result

        @app.patch("/wiring/{strategy_tag}/{account_id}/{symbol}")
        async def set_enabled(
            strategy_tag: str, account_id: str, symbol: str, enabled: bool = True
        ) -> dict[str, Any]:
            return plane.set_slot_enabled(strategy_tag, account_id, symbol, enabled)

        return app


def build_control_plane_app(plane: ControlPlane) -> FastAPI:
    """Create the FastAPI app bound to a control plane instance."""
    return _Api(plane).router()


__all__ = ["build_control_plane_app", "ControlPlane"]
