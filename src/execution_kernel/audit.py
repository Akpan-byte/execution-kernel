# CHANGE_SUMMARY
# 2026-08-09  kilo
#   - Created execution_kernel.audit rotating JSONL audit logger.
#   - Supports append, rotation by lines/bytes, retention, gzip, iteration,
#     async append, context manager lifecycle, and atomic streaming writes.
# WHY: Every broker RPC and kernel decision must be auditable and durable.

"""Rotating JSON Lines audit logger."""

from __future__ import annotations

import asyncio
import gzip
import json
import os
import shutil
import tempfile
import threading
from collections.abc import Iterator
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


class AuditLogger:
    """Thread-safe rotating JSON Lines audit logger.

    Records are appended atomically to an active log file. When the active file
    reaches a size or line threshold it is rotated into a timestamped segment.
    Old segments beyond ``retention_segments`` are removed.
    """

    def __init__(
        self,
        base_dir: Path,
        *,
        max_segment_lines: int | None = None,
        max_segment_bytes: int = 50_000_000,
        retention_segments: int = 10,
        gzip_segments: bool = False,
    ) -> None:
        self._base_dir = Path(base_dir)
        self._base_dir.mkdir(parents=True, exist_ok=True)
        self._max_segment_lines = max_segment_lines
        self._max_segment_bytes = max_segment_bytes
        self._retention_segments = max(0, retention_segments)
        self._gzip_segments = gzip_segments
        self._lock = threading.RLock()
        self._current_path = self._base_dir / "audit.jsonl"
        self._closed = False

    @property
    def current_path(self) -> Path:
        return self._current_path

    @staticmethod
    def build_path(base_dir: Path, prefix: str, timestamp: datetime | None = None) -> Path:
        """Build an audit file path using ``<prefix>-<YYYYMMDD>.jsonl``."""
        ts = timestamp or datetime.now(timezone.utc)
        date_stamp = ts.strftime("%Y%m%d")
        return Path(base_dir) / f"{prefix}-{date_stamp}.jsonl"

    def _segment_name(self, timestamp: datetime) -> str:
        stem = f"audit-{timestamp.strftime('%Y%m%d-%H%M%S-%f')}"
        return f"{stem}.jsonl.gz" if self._gzip_segments else f"{stem}.jsonl"

    def _list_segments(self) -> list[Path]:
        pattern = "audit-*.jsonl*"
        segments = [p for p in self._base_dir.glob(pattern) if p != self._current_path]
        return sorted(segments, key=lambda p: p.stat().st_mtime, reverse=True)

    def segments(self) -> list[Path]:
        """Return archived segments, newest first."""
        return self._list_segments()

    def _ensure_open(self) -> None:
        if self._closed:
            raise RuntimeError("AuditLogger is closed")

    def _should_rotate(self) -> bool:
        if not self._current_path.exists():
            return False
        if self._max_segment_lines is not None:
            text = self._current_path.read_text(encoding="utf-8")
            lines = sum(1 for line in text.splitlines() if line)
            if lines >= self._max_segment_lines:
                return True
        size = self._current_path.stat().st_size
        if size >= self._max_segment_bytes:
            return True
        return False

    def _atomic_append(self, path: Path, line: bytes) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(
            dir=str(path.parent),
            prefix=path.name + ".tmp-",
        )
        try:
            with os.fdopen(fd, "wb") as dst:
                if path.exists():
                    with open(path, "rb") as src:
                        shutil.copyfileobj(src, dst)
                dst.write(line)
            os.replace(tmp, path)
        except OSError:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise

    def rotate(self) -> Path | None:
        """Force rotation of the active log file."""
        with self._lock:
            if not self._current_path.exists():
                return None
            timestamp = datetime.now(timezone.utc)
            segment_path = self._base_dir / self._segment_name(timestamp)
            data = self._current_path.read_bytes()
            if self._gzip_segments:
                segment_path.write_bytes(gzip.compress(data))
            else:
                segment_path.write_bytes(data)
            self._current_path.unlink()
            self._enforce_retention()
            return segment_path

    def _enforce_retention(self) -> None:
        segments = self._list_segments()
        while len(segments) > self._retention_segments:
            oldest = segments.pop()
            try:
                oldest.unlink()
            except OSError:
                pass

    def _rotate_if_needed(self) -> Path | None:
        if not self._should_rotate():
            return None
        return self.rotate()

    def append(self, record: Any) -> None:
        """Append a single JSON record atomically."""
        self._ensure_open()
        if not isinstance(record, dict):
            raise TypeError("record must be a dict")
        enriched = dict(record)
        enriched["_logged_at"] = datetime.now(timezone.utc).isoformat()
        line = json.dumps(enriched, default=str) + "\n"
        with self._lock:
            self._atomic_append(self._current_path, line.encode("utf-8"))
            self._rotate_if_needed()

    async def append_async(self, record: Any) -> None:
        """Async wrapper around ``append`` (runs in a thread)."""
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(None, self.append, record)

    def close(self) -> None:
        """Close the logger; subsequent appends raise ``RuntimeError``."""
        with self._lock:
            self._closed = True

    def __enter__(self) -> AuditLogger:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def __len__(self) -> int:
        if not self._current_path.exists():
            return 0
        return sum(1 for line in self._current_path.read_text(encoding="utf-8").splitlines() if line)

    def __iter__(self) -> Iterator[dict[str, Any]]:
        if not self._current_path.exists():
            return iter([])
        records = []
        for line in self._current_path.read_text(encoding="utf-8").splitlines():
            if line:
                records.append(json.loads(line))
        return iter(records)


__all__ = ["AuditLogger"]
