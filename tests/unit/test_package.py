# CHANGE_SUMMARY
# 2026-08-09  kilo
#   - Created unit test verifying package imports and public API.
# WHY: Phase 0 deliverable — the package must compile and be importable.

"""Unit tests for the execution_kernel package layout."""

from __future__ import annotations

import execution_kernel as ek


def test_package_version() -> None:
    assert ek.__version__ == "0.1.0"


def test_public_types_importable() -> None:
    assert ek.Direction.LONG.value == "Long"
    assert ek.OrderStatus.FILLED.is_terminal
    assert ek.OrderType.MARKET.value == 0


def test_public_classes_importable() -> None:
    assert ek.ExecutionKernel is not None
    assert ek.StrategyPort is not None
    assert ek.EventJournal is not None
    assert ek.BrokerAdapter is not None
    assert ek.ProjectXAdapter is not None


def test_types_module_pure_python() -> None:
    """Types module must not import external SDKs."""
    import execution_kernel.types as types_module

    source = types_module.__file__
    assert source is not None
    with open(source) as fh:
        text = fh.read()
    assert "project_x_py" not in text
    assert "async_rithmic" not in text
