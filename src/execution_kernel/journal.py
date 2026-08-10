# CHANGE_SUMMARY
# 2026-08-09  kilo
#   - Created execution_kernel.journal append-only event journal and snapshot store.
#   - Implements atomic writes, segment files, monotonic sequences, replay, and
#     error handling.
# 2026-08-10  kilo
#   - Added fsync to atomic writes and docstrings to public properties.
#   - Made latest_snapshot fall back to the newest historical snapshot when
#     latest.json is missing or corrupt, improving crash recovery.
# WHY: Event sourcing is the kernel's source of truth for restart recovery and
#      no-hallucination state reconstruction.

"""Append-only event journal and snapshot store."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import tempfile
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any


class JournalError(Exception):
    """Raised when the journal encounters an unrecoverable problem."""


@dataclass(frozen=True, slots=True)
class JournalRecord:
    """One entry in the event journal."""

    sequence: int
    timestamp: datetime
    payload: dict[str, Any]


@dataclass(frozen=True, slots=True)
class Snapshot:
    """A snapshot of kernel state at a given sequence."""

    sequence: int
    timestamp: datetime
    state: dict[str, Any]


class EventJournal:
    """Append-only journal of kernel events with periodic snapshots.

    Uses atomic file writes (temp file + rename) to guarantee durability.
    Each event is written to a segment file named by its sequence number.
    """

    def __init__(self, base_dir: Path) -> None:
        self._base_dir = Path(base_dir)
        self._lock = asyncio.Lock()
        self._sequence = self._init_sequence()

    @property
    def journal_dir(self) -> Path:
        """Return the journal segment directory, creating it if needed."""
        path = self._base_dir / "journal"
        path.mkdir(parents=True, exist_ok=True)
        return path

    @property
    def snapshots_dir(self) -> Path:
        """Return the snapshot directory, creating it if needed."""
        path = self._base_dir / "snapshots"
        path.mkdir(parents=True, exist_ok=True)
        return path

    def _init_sequence(self) -> int:
        seq = 0
        for segment in self.journal_dir.glob("*.jsonl"):
            try:
                num = int(segment.stem)
            except ValueError:
                continue
            seq = max(seq, num)
        for snapshot in self.snapshots_dir.glob("snapshot-*.json"):
            try:
                stem_seq = int(snapshot.stem.split("-")[1])
                seq = max(seq, stem_seq)
            except (ValueError, IndexError):
                pass
        latest = self.snapshots_dir / "latest.json"
        if latest.exists():
            try:
                data = json.loads(latest.read_text(encoding="utf-8"))
                seq = max(seq, int(data.get("sequence", 0)))
            except (OSError, json.JSONDecodeError, ValueError):
                pass
        return seq

    @staticmethod
    def _atomic_write(path: Path, data: bytes) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(
            dir=str(path.parent),
            prefix=path.name + ".tmp-",
        )
        try:
            try:
                os.write(fd, data)
                os.fsync(fd)
            finally:
                os.close(fd)
            os.replace(tmp, path)
        except OSError:
            with contextlib.suppress(OSError):
                os.unlink(tmp)
            raise

    def _segment_path(self, sequence: int) -> Path:
        return self.journal_dir / f"{sequence:020d}.jsonl"

    async def append(self, payload: Any) -> JournalRecord:
        """Append a payload dict and return the journal record."""
        if not isinstance(payload, dict):
            raise JournalError("payload must be a dict")
        try:
            json.dumps(payload)
        except TypeError as exc:
            raise JournalError(f"payload is not JSON serializable: {exc}") from exc

        async with self._lock:
            self._sequence += 1
            sequence = self._sequence
            record = JournalRecord(
                sequence=sequence,
                timestamp=datetime.now(UTC),
                payload=payload,
            )
            line = json.dumps(
                {
                    "sequence": record.sequence,
                    "timestamp": record.timestamp.isoformat(),
                    "payload": record.payload,
                }
            ) + "\n"
            self._atomic_write(self._segment_path(sequence), line.encode("utf-8"))
            return record

    async def read_since(
        self,
        after_sequence: int | None = None,
        since: datetime | None = None,
    ) -> list[JournalRecord]:
        """Read records with optional sequence and time filters."""
        if after_sequence is not None and not isinstance(after_sequence, int):
            raise JournalError("after_sequence must be an integer")
        records: list[JournalRecord] = []
        for segment in sorted(self.journal_dir.glob("*.jsonl")):
            try:
                sequence = int(segment.stem)
            except ValueError:
                continue
            if after_sequence is not None and sequence <= after_sequence:
                continue
            segment_records = self._read_segment(segment)
            for record in segment_records:
                if since is not None and record.timestamp < since:
                    continue
                if after_sequence is not None and record.sequence <= after_sequence:
                    continue
                records.append(record)
        return records

    def _read_segment(self, path: Path) -> list[JournalRecord]:
        try:
            text = path.read_text(encoding="utf-8")
        except OSError as exc:
            raise JournalError(f"cannot read segment {path}: {exc}") from exc
        records: list[JournalRecord] = []
        for line in text.splitlines():
            if not line:
                continue
            try:
                data = json.loads(line)
            except json.JSONDecodeError as exc:
                raise JournalError(f"corrupt segment {path}: {exc}") from exc
            try:
                record = JournalRecord(
                    sequence=int(data["sequence"]),
                    timestamp=datetime.fromisoformat(data["timestamp"]),
                    payload=dict(data["payload"]),
                )
            except (KeyError, ValueError, TypeError) as exc:
                raise JournalError(f"malformed record in {path}: {exc}") from exc
            records.append(record)
        return records

    async def save_snapshot(
        self, state: Any, sequence: int | None = None
    ) -> Snapshot:
        """Persist a state snapshot and return the snapshot object."""
        if not isinstance(state, dict):
            raise JournalError("state must be a dict")
        try:
            json.dumps(state)
        except TypeError as exc:
            raise JournalError(f"state is not JSON serializable: {exc}") from exc

        async with self._lock:
            seq = sequence if sequence is not None else self._sequence
            snapshot = Snapshot(
                sequence=seq,
                timestamp=datetime.now(UTC),
                state=state,
            )
            wrapper = {
                "sequence": snapshot.sequence,
                "timestamp": snapshot.timestamp.isoformat(),
                "state": snapshot.state,
            }
            payload = json.dumps(wrapper, indent=2).encode("utf-8")
            historical = (
                self.snapshots_dir / f"snapshot-{snapshot.sequence:020d}.json"
            )
            self._atomic_write(historical, payload)
            self._atomic_write(self.snapshots_dir / "latest.json", payload)
            return snapshot

    def _parse_snapshot(self, path: Path) -> Snapshot | None:
        """Parse a snapshot file, returning ``None`` if it is unreadable."""
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            return Snapshot(
                sequence=int(data["sequence"]),
                timestamp=datetime.fromisoformat(data["timestamp"]),
                state=dict(data["state"]),
            )
        except (OSError, json.JSONDecodeError, KeyError, ValueError):
            return None

    async def latest_snapshot(self) -> Snapshot | None:
        """Return the most recent snapshot, if any.

        If ``latest.json`` is missing or unreadable, fall back to the newest
        historical snapshot so crash recovery can still resume from a snapshot.
        """
        latest = self.snapshots_dir / "latest.json"
        if latest.exists():
            snapshot = self._parse_snapshot(latest)
            if snapshot is not None:
                return snapshot

        fallback: Snapshot | None = None
        for historical in self.snapshots_dir.glob("snapshot-*.json"):
            snapshot = self._parse_snapshot(historical)
            if snapshot is not None and (
                fallback is None or snapshot.sequence > fallback.sequence
            ):
                fallback = snapshot
        return fallback

    async def replay(self) -> tuple[Snapshot | None, list[JournalRecord]]:
        """Return the latest snapshot and all events after it."""
        snapshot = await self.latest_snapshot()
        after_sequence = snapshot.sequence if snapshot is not None else None
        events = await self.read_since(after_sequence=after_sequence)
        return snapshot, events


__all__ = ["EventJournal", "JournalError", "JournalRecord", "Snapshot"]
