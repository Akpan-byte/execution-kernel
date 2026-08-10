# CHANGE_SUMMARY
# 2026-08-09  opencode
#   - Added execution_kernel.control_plane package: encrypted CredentialStore,
#     WiringRegistry, ControlPlane facade, and the FastAPI app (api.py).
# WHY: Phase 10 — one import surface for the dashboard/operator control plane.

"""Control plane: credentials, wiring, and operator API."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from execution_kernel.control_plane.credentials import CredentialStore
from execution_kernel.control_plane.plane import ControlPlane
from execution_kernel.control_plane.wiring import Wiring, WiringRegistry

if TYPE_CHECKING:
    from execution_kernel.kernel import ExecutionKernel

__all__ = [
    "ControlPlane",
    "CredentialStore",
    "Wiring",
    "WiringRegistry",
    "build_control_plane",
]


def build_control_plane(kernel: ExecutionKernel, data_dir: Path) -> ControlPlane:
    """Build a ControlPlane wired to a kernel with on-disk credentials.

    Storage paths derive from ``data_dir``:
    - ``<data_dir>/credentials/control.key``    Fernet key (0600)
    - ``<data_dir>/credentials/store.json``      encrypted entries
    """
    root = Path(data_dir) / "credentials"
    store = CredentialStore(
        key_path=root / "control.key",
        store_path=root / "store.json",
    )
    return ControlPlane(kernel=kernel, credentials=store)


if __name__ == "__main__":  # pragma: no cover
    print(__doc__)
