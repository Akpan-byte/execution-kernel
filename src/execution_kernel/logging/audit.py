# CHANGE_SUMMARY
# 2026-08-09  kilo
#   - Created execution_kernel.logging.audit as a thin re-export of audit.py.
# WHY: PLAN.md places the audit logger under logging/, but tests and public API
#      import from execution_kernel.audit. Both paths resolve to the same logger.

"""Audit logging entry point under the logging subpackage."""

from __future__ import annotations

from execution_kernel.audit import AuditLogger

__all__ = ["AuditLogger"]
