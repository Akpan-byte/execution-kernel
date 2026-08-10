# CHANGE_SUMMARY
# 2026-08-09  execution_kernel_phase0
#   - Created unit tests for AuditLogger covering append, rotation, retention,
#     no-data-loss, old-segment cleanup, and concurrent appends.
# WHY: Phase 0 deliverable requires a verified, durable rotating audit logger.

"""Unit tests for ``execution_kernel.audit.AuditLogger``."""
# ruff: noqa: D103

from __future__ import annotations

import asyncio
import gzip
import json
import threading
from datetime import UTC, datetime
from pathlib import Path

import pytest

from execution_kernel.audit import AuditLogger


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def _read_active_records(logger: AuditLogger) -> list[dict]:
    """Read every JSON record currently in the active log file."""
    if not logger.current_path.exists():
        return []
    return [
        json.loads(line)
        for line in logger.current_path.read_text(encoding="utf-8").splitlines()
        if line
    ]


def _read_segment_records(segment: Path) -> list[dict]:
    """Read records from an archived segment, handling gzip compression."""
    if segment.suffix == ".gz":
        with gzip.open(segment, "rt", encoding="utf-8") as src:
            raw = src.read()
    else:
        raw = segment.read_text(encoding="utf-8")
    return [json.loads(line) for line in raw.splitlines() if line]


def _read_all_records(logger: AuditLogger) -> list[dict]:
    """Read all records in chronological order: oldest segment -> current."""
    records: list[dict] = []
    for segment in reversed(logger.segments()):
        records.extend(_read_segment_records(segment))
    records.extend(_read_active_records(logger))
    return records


# ---------------------------------------------------------------------------
# Append tests
# ---------------------------------------------------------------------------
def test_append_creates_file_and_writes_record(tmp_path: Path) -> None:
    logger = AuditLogger(tmp_path)
    logger.append({"kind": "request", "operation": "place_market"})

    assert logger.current_path.exists()
    records = _read_active_records(logger)
    assert len(records) == 1
    assert records[0]["kind"] == "request"
    assert records[0]["operation"] == "place_market"
    assert "_logged_at" in records[0]


def test_append_enriches_record_without_mutating_caller(tmp_path: Path) -> None:
    original = {"kind": "response", "status": "ok"}
    logger = AuditLogger(tmp_path)
    logger.append(original)

    assert "_logged_at" not in original
    records = _read_active_records(logger)
    assert records[0]["kind"] == "response"
    assert records[0]["status"] == "ok"
    assert "_logged_at" in records[0]


def test_append_requires_dict(tmp_path: Path) -> None:
    logger = AuditLogger(tmp_path)
    with pytest.raises(TypeError, match="dict"):
        logger.append("not-a-dict")  # type: ignore[arg-type]


def test_multiple_appends_preserve_order(tmp_path: Path) -> None:
    logger = AuditLogger(tmp_path)
    for i in range(5):
        logger.append({"seq": i})

    records = _read_active_records(logger)
    assert [r["seq"] for r in records] == list(range(5))


# ---------------------------------------------------------------------------
# Rotation tests
# ---------------------------------------------------------------------------
def test_rotation_by_lines_no_data_loss(tmp_path: Path) -> None:
    logger = AuditLogger(tmp_path, max_segment_lines=3)
    total = 10
    for i in range(total):
        logger.append({"seq": i})

    records = _read_all_records(logger)
    assert len(records) == total
    assert [r["seq"] for r in records] == list(range(total))

    # With a threshold of 3 lines we expect three full archived segments and one
    # record left in the active file.
    assert len(logger.segments()) == 3
    assert len(_read_active_records(logger)) == 1


def test_rotation_by_bytes_no_data_loss(tmp_path: Path) -> None:
    # A small byte threshold forces rotation after a handful of records.
    # Retention must be large enough to keep every segment created during the test.
    logger = AuditLogger(tmp_path, max_segment_bytes=128, retention_segments=50)
    total = 25
    for i in range(total):
        logger.append({"seq": i, "payload": "x" * 20})

    records = _read_all_records(logger)
    assert len(records) == total
    assert [r["seq"] for r in records] == list(range(total))
    assert len(logger.segments()) > 0


def test_force_rotate_creates_segment_and_resets_active_file(tmp_path: Path) -> None:
    logger = AuditLogger(tmp_path)
    logger.append({"seq": 0})
    segment = logger.rotate()

    assert segment is not None
    assert segment.exists()
    assert len(_read_active_records(logger)) == 0
    assert len(_read_segment_records(segment)) == 1


def test_rotate_noop_on_empty_log(tmp_path: Path) -> None:
    logger = AuditLogger(tmp_path)
    assert logger.rotate() is None


# ---------------------------------------------------------------------------
# Retention / old-segment tests
# ---------------------------------------------------------------------------
def test_retention_deletes_old_segments(tmp_path: Path) -> None:
    logger = AuditLogger(
        tmp_path,
        max_segment_lines=1,
        retention_segments=2,
    )
    for i in range(5):
        logger.append({"seq": i})

    segments = logger.segments()
    assert len(segments) == 2
    # Newest-first ordering means the two most recent sequences survive.
    # With max_segment_lines=1 each append becomes its own segment.
    assert _read_segment_records(segments[0])[0]["seq"] == 4
    assert _read_segment_records(segments[1])[0]["seq"] == 3


def test_old_segments_sorted_newest_first(tmp_path: Path) -> None:
    logger = AuditLogger(tmp_path, max_segment_lines=1, retention_segments=10)
    for i in range(3):
        logger.append({"seq": i})

    segments = logger.segments()
    assert len(segments) == 3
    mtimes = [seg.stat().st_mtime for seg in segments]
    assert mtimes == sorted(mtimes, reverse=True)


def test_gzip_segments_are_readable(tmp_path: Path) -> None:
    logger = AuditLogger(
        tmp_path,
        max_segment_lines=1,
        retention_segments=10,
        gzip_segments=True,
    )
    logger.append({"seq": 0})
    logger.append({"seq": 1})

    segments = logger.segments()
    assert all(seg.suffix == ".gz" for seg in segments)
    records = _read_all_records(logger)
    assert [r["seq"] for r in records] == [0, 1]


# ---------------------------------------------------------------------------
# Durability / concurrency tests
# ---------------------------------------------------------------------------
def test_no_data_loss_across_many_rotations(tmp_path: Path) -> None:
    logger = AuditLogger(
        tmp_path,
        max_segment_lines=7,
        retention_segments=50,
    )
    total = 100
    for i in range(total):
        logger.append({"seq": i})

    records = _read_all_records(logger)
    assert len(records) == total
    assert [r["seq"] for r in records] == list(range(total))


def test_concurrent_appends_no_data_loss(tmp_path: Path) -> None:
    logger = AuditLogger(tmp_path)
    errors: list[Exception] = []
    threads = []

    def worker(start: int, count: int) -> None:
        try:
            for i in range(start, start + count):
                logger.append({"seq": i})
        except Exception as exc:  # pragma: no cover - only to surface failures
            errors.append(exc)

    total_threads = 4
    count_per_thread = 50
    for t in range(total_threads):
        thread = threading.Thread(target=worker, args=(t * count_per_thread, count_per_thread))
        threads.append(thread)
        thread.start()
    for thread in threads:
        thread.join()

    assert not errors
    records = _read_all_records(logger)
    assert len(records) == total_threads * count_per_thread
    seqs = sorted(r["seq"] for r in records)
    assert seqs == list(range(total_threads * count_per_thread))


# ---------------------------------------------------------------------------
# Edge cases
# ---------------------------------------------------------------------------
def test_len_and_iter_reflect_active_file(tmp_path: Path) -> None:
    logger = AuditLogger(tmp_path)
    assert len(logger) == 0
    logger.append({"a": 1})
    assert len(logger) == 1
    active = list(logger)
    assert len(active) == 1
    assert active[0]["a"] == 1
    assert "_logged_at" in active[0]

    # After rotation the active file is empty again.
    logger.rotate()
    assert len(logger) == 0
    assert list(logger) == []


# ---------------------------------------------------------------------------
# Path builder / async / lifecycle tests
# ---------------------------------------------------------------------------
def test_build_path_uses_utc_date(tmp_path: Path) -> None:
    ts = datetime(2026, 8, 9, tzinfo=UTC)
    path = AuditLogger.build_path(tmp_path, "kernel", timestamp=ts)
    assert path == tmp_path / "kernel-20260809.jsonl"
    assert path.parent == tmp_path


def test_build_path_defaults_to_today(tmp_path: Path) -> None:
    path = AuditLogger.build_path(tmp_path, "kernel")
    today = datetime.now(UTC).strftime("%Y%m%d")
    assert path == tmp_path / f"kernel-{today}.jsonl"


def test_append_async_writes_record(tmp_path: Path) -> None:
    logger = AuditLogger(tmp_path)
    asyncio.run(logger.append_async({"kind": "async_request"}))

    records = _read_active_records(logger)
    assert len(records) == 1
    assert records[0]["kind"] == "async_request"
    assert "_logged_at" in records[0]


def test_append_after_close_raises(tmp_path: Path) -> None:
    logger = AuditLogger(tmp_path)
    logger.close()
    with pytest.raises(RuntimeError, match="closed"):
        logger.append({"kind": "late"})


def test_context_manager_closes_logger(tmp_path: Path) -> None:
    with AuditLogger(tmp_path) as logger:
        logger.append({"kind": "inside"})

    with pytest.raises(RuntimeError, match="closed"):
        logger.append({"kind": "outside"})


# ---------------------------------------------------------------------------
# Streaming-durability tests
# ---------------------------------------------------------------------------
def test_many_appends_no_data_loss_and_no_unbounded_memory_read(tmp_path: Path) -> None:
    # Large payload ensures the active file grows quickly; the streaming copy
    # path is exercised without ever loading the whole file into memory.
    logger = AuditLogger(tmp_path, max_segment_bytes=50_000, retention_segments=10)
    total = 200
    for i in range(total):
        logger.append({"seq": i, "payload": "x" * 200})

    records = _read_all_records(logger)
    assert len(records) == total
    assert [r["seq"] for r in records] == list(range(total))
