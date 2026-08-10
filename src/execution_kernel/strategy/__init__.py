# CHANGE_SUMMARY
# 2026-08-09  opencode
#   - Added exports for strategy adapters and the concrete context.
# WHY: Strategy package is the plug-in point for the kernel.

"""Strategy adapter package for the execution kernel."""

from execution_kernel.strategy.context import KernelContext
from execution_kernel.strategy.nitro_crt import NitroCrtAdapter
from execution_kernel.strategy.orb_v5 import OrbTFTuning, OrbV5Adapter

__all__ = [
    "KernelContext",
    "NitroCrtAdapter",
    "OrbTFTuning",
    "OrbV5Adapter",
]
