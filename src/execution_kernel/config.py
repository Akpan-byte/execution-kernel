# CHANGE_SUMMARY
# 2026-08-09  kilo
#   - Created execution_kernel.config with KernelConfig and validation.
#   - Supports dict/file round-trips, numeric coercion, atomic writes, and
#     derived directory helpers.
# WHY: Central configuration object for journal/audit/reconciler modules;
#      every field must be guarded before downstream code depends on it.

"""Kernel-level configuration."""

from __future__ import annotations

import json
import os
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any


class ConfigValidationError(ValueError):
    """Raised when kernel configuration is invalid."""


@dataclass(frozen=True, slots=True)
class KernelConfig:
    """Top-level kernel configuration."""

    data_dir: Path
    journal_max_size: int = 100_000_000
    snapshot_interval_seconds: float = 60.0
    audit_max_size: int = 100_000_000
    default_max_retries: int = 3
    default_backoff_base: float = 1.0
    stale_quote_seconds: float = 5.0
    reconciler_interval_seconds: float = 5.0
    position_suspect_window_seconds: float = 60.0

    def __post_init__(self) -> None:
        if not isinstance(self.data_dir, Path):
            raise ConfigValidationError("data_dir must be a Path")
        _require_positive_int("journal_max_size", self.journal_max_size)
        _require_positive_int("audit_max_size", self.audit_max_size)
        _require_positive_int("default_max_retries", self.default_max_retries)
        _require_positive_float("snapshot_interval_seconds", self.snapshot_interval_seconds)
        _require_positive_float("default_backoff_base", self.default_backoff_base)
        _require_positive_float("stale_quote_seconds", self.stale_quote_seconds)
        _require_positive_float("reconciler_interval_seconds", self.reconciler_interval_seconds)
        if self.position_suspect_window_seconds < 0:
            raise ConfigValidationError(
                "position_suspect_window_seconds must be non-negative"
            )

    def journal_dir(self) -> Path:
        return self.data_dir / "journal"

    def snapshot_dir(self) -> Path:
        return self.data_dir / "snapshots"

    def audit_dir(self) -> Path:
        return self.data_dir / "audit"

    def to_dict(self) -> dict[str, Any]:
        return {
            "data_dir": str(self.data_dir),
            "journal_max_size": self.journal_max_size,
            "snapshot_interval_seconds": self.snapshot_interval_seconds,
            "audit_max_size": self.audit_max_size,
            "default_max_retries": self.default_max_retries,
            "default_backoff_base": self.default_backoff_base,
            "stale_quote_seconds": self.stale_quote_seconds,
            "reconciler_interval_seconds": self.reconciler_interval_seconds,
            "position_suspect_window_seconds": self.position_suspect_window_seconds,
        }

    def to_file(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        payload = json.dumps(self.to_dict(), indent=2, sort_keys=True)
        fd, tmp = tempfile.mkstemp(
            dir=str(path.parent),
            prefix=path.name + ".tmp-",
        )
        try:
            try:
                with os.fdopen(fd, "w", encoding="utf-8") as fh:
                    fh.write(payload)
            except Exception:
                os.close(fd)
                raise
            os.replace(tmp, path)
        except OSError:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise

    @classmethod
    def from_dict(cls, raw: Any) -> "KernelConfig":
        if not isinstance(raw, dict):
            raise ConfigValidationError("expected dict")
        data_dir = _resolve_data_dir(raw.get("data_dir"))
        kwargs: dict[str, Any] = {"data_dir": data_dir}
        for key in (
            "journal_max_size",
            "snapshot_interval_seconds",
            "audit_max_size",
            "default_max_retries",
            "default_backoff_base",
            "stale_quote_seconds",
            "reconciler_interval_seconds",
            "position_suspect_window_seconds",
        ):
            if key in raw:
                kwargs[key] = _coerce(key, raw[key])
        return cls(**kwargs)

    @classmethod
    def from_file(cls, path: Path) -> "KernelConfig":
        try:
            text = path.read_text(encoding="utf-8")
        except OSError as exc:
            raise ConfigValidationError(f"cannot read config file: {exc}") from exc
        try:
            data = json.loads(text)
        except json.JSONDecodeError as exc:
            raise ConfigValidationError(f"invalid JSON: {exc}") from exc
        if not isinstance(data, dict):
            raise ConfigValidationError("config file must contain a JSON object")
        return cls.from_dict(data)


def _resolve_data_dir(value: Any) -> Path:
    if value is None or (isinstance(value, str) and not value.strip()):
        raise ConfigValidationError("data_dir is required")
    if isinstance(value, Path):
        return value
    if isinstance(value, str):
        return Path(value)
    raise ConfigValidationError("data_dir must be a Path or string")


def _coerce(field: str, value: Any) -> Any:
    if field in {"journal_max_size", "audit_max_size", "default_max_retries"}:
        if isinstance(value, bool):
            raise ConfigValidationError(f"{field} must be an integer")
        if isinstance(value, int):
            return value
        if isinstance(value, str):
            try:
                return int(value)
            except ValueError as exc:
                raise ConfigValidationError(f"{field} must be an integer") from exc
        raise ConfigValidationError(f"{field} must be an integer")
    if field in {
        "snapshot_interval_seconds",
        "default_backoff_base",
        "stale_quote_seconds",
        "reconciler_interval_seconds",
        "position_suspect_window_seconds",
    }:
        if isinstance(value, bool):
            raise ConfigValidationError(f"{field} must be a number")
        if isinstance(value, (int, float)):
            return float(value)
        if isinstance(value, str):
            try:
                return float(value)
            except ValueError as exc:
                raise ConfigValidationError(f"{field} must be a number") from exc
        raise ConfigValidationError(f"{field} must be a number")
    return value


def _require_positive_int(name: str, value: int) -> None:
    if not isinstance(value, int) or isinstance(value, bool):
        raise ConfigValidationError(f"{name} must be an integer")
    if value <= 0:
        raise ConfigValidationError(f"{name} must be positive")


def _require_positive_float(name: str, value: float) -> None:
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        raise ConfigValidationError(f"{name} must be a number")
    if value <= 0:
        raise ConfigValidationError(f"{name} must be positive")


__all__ = ["ConfigValidationError", "KernelConfig"]
