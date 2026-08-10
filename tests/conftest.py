"""Pytest configuration for the execution_kernel test suite.

Also adds the sibling legacy bot packages (v5, nitro_crt) to ``sys.path`` so
paper-parity tests can run the legacy engines side by side with the kernel.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

SRC = Path(__file__).resolve().parent.parent / "src"
PARENT = Path(__file__).resolve().parent.parent.parent  # live-bots/
sys.path.insert(0, str(SRC))
# Legacy sibling packages (v5, nitro_crt, topstep_strats) live directly under
# live-bots/, so adding PARENT makes them importable for paper-parity tests.
sys.path.insert(0, str(PARENT))


@pytest.fixture
def anyio_backend() -> str:
    """Run all ``@pytest.mark.anyio`` tests on the asyncio backend."""
    return "asyncio"
