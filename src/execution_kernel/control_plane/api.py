# CHANGE_SUMMARY
# 2026-08-09  opencode
#   - Added the FastAPI control plane: REST endpoints for account CRUD,
#     strategy hook/unhook + enable/disable, credential set/rotate/list,
#     kill switch, and a live monitor snapshot.
#   - Endpoints assert on concrete request models via pydantic and return
#     plain dicts so the frontend stays model-agnostic.
# 2026-08-09  opencode
#   - Added CORS middleware so the static GitHub Pages dashboard can call the
#     API. Origins are read from CORS_ORIGINS env var (comma-separated); default
#     allows the GitHub Pages site, localhost, and 127.0.0.1.
# 2026-08-10  kilo
#   - Extended AccountCreate with credentials_ref, max_contracts, and
#     daily_loss_limit to match the dashboard account spec.
#   - Added DELETE /credentials/{account_id}/{name} endpoint.
#   - Fixed PUT /credentials/{account_id}/{name} to accept the new secret in the
#     request body (CredentialRotate) instead of as a URL query parameter, so
#     secrets are not written to access logs or browser history.
# 2026-08-10  swarm_impl
#   - Awaited async kill-switch methods on ControlPlane so flatten results are
#     returned through the REST surface.
# WHY: Phase 10 — operators need a dashboard-facing REST surface over the
#      ControlPlane facade. Secrets must never travel in URLs or be logged.
#      Kill switch must now flatten positions, so endpoints return the result.

"""FastAPI control plane for the execution kernel."""

from __future__ import annotations

import os
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

from execution_kernel.control_plane.plane import ControlPlane


def _cors_origins() -> list[str]:
    """Return allowed CORS origins from env var or sensible defaults."""
    raw = os.getenv("CORS_ORIGINS", "")
    if raw:
        if raw.strip() == "*":
            return ["*"]
        return [origin.strip() for origin in raw.split(",") if origin.strip()]
    return [
        "https://Akpan-byte.github.io",
        "http://localhost",
        "http://127.0.0.1",
    ]


class AccountCreate(BaseModel):
    account_id: str = Field(min_length=1)
    name: str = ""
    broker: str = ""
    credentials_ref: str = ""
    max_contracts: int = Field(default=0, ge=0)
    daily_loss_limit: float = Field(default=0.0)


class BindBroker(BaseModel):
    account_id: str = Field(min_length=1)
    adapter: str = Field(min_length=1, description="Adapter key; resolved by the operator")


class CredentialSet(BaseModel):
    account_id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    secret: str = Field(min_length=1)


class CredentialRotate(BaseModel):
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
        app.add_middleware(
            CORSMiddleware,
            allow_origins=_cors_origins(),
            allow_credentials=True,
            allow_methods=["*"],
            allow_headers=["*"],
        )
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
            result = plane.create_account(
                body.account_id,
                body.name,
                body.broker,
                body.credentials_ref,
                body.max_contracts,
                body.daily_loss_limit,
            )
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
        async def rotate_credential(
            account_id: str, name: str, body: CredentialRotate
        ) -> dict[str, Any]:
            return plane.rotate_credential(account_id, name, body.secret)

        @app.get("/credentials/{account_id}")
        async def list_credentials(account_id: str) -> list[dict[str, str]]:
            return plane.list_credentials(account_id)

        @app.delete("/credentials/{account_id}/{name}")
        async def delete_credential(account_id: str, name: str) -> dict[str, Any]:
            try:
                plane.credentials.delete(account_id, name)
            except KeyError as exc:
                raise HTTPException(status_code=404, detail=str(exc)) from exc
            return {"ok": True, "account_id": account_id, "name": name}

        # -- kill switch ------------------------------------------------------

        @app.post("/killswitch/activate")
        async def killswitch_on() -> dict[str, Any]:
            return await plane.activate_kill_switch()

        @app.post("/killswitch/reset")
        async def killswitch_off() -> dict[str, Any]:
            return plane.reset_kill_switch()

        @app.post("/killswitch/activate/{account_id}")
        async def killswitch_account_on(account_id: str) -> dict[str, Any]:
            result = await plane.activate_account_kill_switch(account_id)
            if not result["ok"]:
                raise HTTPException(status_code=404, detail=result)
            return result

        @app.post("/killswitch/reset/{account_id}")
        async def killswitch_account_off(account_id: str) -> dict[str, Any]:
            result = plane.reset_account_kill_switch(account_id)
            if not result["ok"]:
                raise HTTPException(status_code=404, detail=result)
            return result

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
