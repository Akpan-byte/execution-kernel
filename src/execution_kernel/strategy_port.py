# CHANGE_SUMMARY
# 2026-08-09  kilo
#   - Created execution_kernel.strategy_port stub.
# WHY: StrategyPort is the public boundary between strategies and the kernel.
#
# 2026-08-09  opencode
#   - Replaced the frozen dataclass stub with a live command port: strategies
#     submit StrategyCommand objects through submit_command() and the port
#     forwards them to the owned ExecutionKernel (Phase 8/9 wiring).
# WHY: The runner loop needs one narrow interface for strategies to drive the
#      kernel without circular imports.

"""Public port exposed to strategy adapters."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from execution_kernel.kernel import ExecutionKernel
    from execution_kernel.strategy.commands import StrategyCommand

logger = logging.getLogger(__name__)


class StrategyPort:
    """The interface strategies use to submit commands to the kernel."""

    def __init__(self, kernel: "ExecutionKernel") -> None:
        self._kernel = kernel

    @property
    def kernel_id(self) -> str:
        return self._kernel.kernel_id

    async def submit_command(self, command: "StrategyCommand") -> list[dict[str, Any]]:
        """Submit a strategy command to the kernel and return results."""
        return await self._kernel.execute_command(command)

    def kernel(self) -> "ExecutionKernel":
        return self._kernel


__all__ = ["StrategyPort"]