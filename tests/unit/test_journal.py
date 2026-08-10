# CHANGE_SUMMARY
# 2026-08-09  kimi
#   - Created unit tests for ``execution_kernel.journal.EventJournal``.
#   - Covers append, read_since, latest_snapshot, save_snapshot, replay,
#     crash-safety, sequence monotonicity, and error handling.

"""Unit tests for the append-only event journal and snapshot store."""
# ruff: noqa: D103

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from execution_kernel.journal import EventJournal, JournalError, JournalRecord, Snapshot


@pytest.fixture
def journal(tmp_path: Path) -> EventJournal:
    """Return an empty ``EventJournal`` backed by a temporary directory."""
    return EventJournal(tmp_path)


@pytest.mark.anyio
async def test_append_creates_segment_and_returns_record(journal: EventJournal) -> None:
    record = await journal.append({"type": "ORDER_INTENT", "symbol": "YM"})

    assert isinstance(record, JournalRecord)
    assert record.sequence == 1
    assert record.timestamp.tzinfo is not None
    assert record.payload == {"type": "ORDER_INTENT", "symbol": "YM"}

    segments = list((journal.journal_dir).glob("*.jsonl"))
    assert len(segments) == 1
    assert segments[0].name == "00000000000000000001.jsonl"

    raw = json.loads(segments[0].read_text(encoding="utf-8"))
    assert raw["sequence"] == 1
    assert raw["payload"] == {"type": "ORDER_INTENT", "symbol": "YM"}


@pytest.mark.anyio
async def test_append_assigns_monotonic_sequences(journal: EventJournal) -> None:
    r1 = await journal.append({"n": 1})
    r2 = await journal.append({"n": 2})
    r3 = await journal.append({"n": 3})

    assert r1.sequence == 1
    assert r2.sequence == 2
    assert r3.sequence == 3


@pytest.mark.anyio
async def test_read_since_all_records(journal: EventJournal) -> None:
    await journal.append({"n": 1})
    await journal.append({"n": 2})
    await journal.append({"n": 3})

    records = await journal.read_since()

    assert [r.sequence for r in records] == [1, 2, 3]
    assert [r.payload["n"] for r in records] == [1, 2, 3]


@pytest.mark.anyio
async def test_read_since_after_sequence(journal: EventJournal) -> None:
    await journal.append({"n": 1})
    await journal.append({"n": 2})
    await journal.append({"n": 3})

    records = await journal.read_since(after_sequence=1)
    assert [r.sequence for r in records] == [2, 3]

    records = await journal.read_since(after_sequence=3)
    assert records == []


@pytest.mark.anyio
async def test_read_since_by_datetime(journal: EventJournal) -> None:
    before = datetime.now(UTC)
    await journal.append({"n": 1})
    middle = datetime.now(UTC)
    await journal.append({"n": 2})
    after = datetime.now(UTC)

    records = await journal.read_since(since=middle)
    assert [r.payload["n"] for r in records] == [2]

    records = await journal.read_since(since=before)
    assert [r.payload["n"] for r in records] == [1, 2]

    records = await journal.read_since(since=after + timedelta(seconds=1))
    assert records == []


@pytest.mark.anyio
async def test_read_since_combined_filters(journal: EventJournal) -> None:
    await journal.append({"n": 1})
    middle = datetime.now(UTC)
    await journal.append({"n": 2})
    await journal.append({"n": 3})

    records = await journal.read_since(after_sequence=1, since=middle)
    assert [r.payload["n"] for r in records] == [2, 3]


@pytest.mark.anyio
async def test_latest_snapshot_returns_none_initially(journal: EventJournal) -> None:
    assert await journal.latest_snapshot() is None


@pytest.mark.anyio
async def test_save_snapshot_roundtrip(journal: EventJournal) -> None:
    snapshot = await journal.save_snapshot({"equity": 100_000.0, "orders": []})

    assert isinstance(snapshot, Snapshot)
    assert snapshot.sequence == 0  # no events appended yet
    assert snapshot.state == {"equity": 100_000.0, "orders": []}

    latest = await journal.latest_snapshot()
    assert latest is not None
    assert latest.sequence == snapshot.sequence
    assert latest.state == snapshot.state

    latest_path = journal.snapshots_dir / "latest.json"
    assert latest_path.exists()

    hist_path = journal.snapshots_dir / "snapshot-00000000000000000000.json"
    assert hist_path.exists()


@pytest.mark.anyio
async def test_save_snapshot_uses_custom_sequence(journal: EventJournal) -> None:
    await journal.append({"n": 1})
    await journal.append({"n": 2})
    snapshot = await journal.save_snapshot({"foo": "bar"}, sequence=5)

    assert snapshot.sequence == 5
    latest = await journal.latest_snapshot()
    assert latest is not None
    assert latest.sequence == 5


@pytest.mark.anyio
async def test_replay_from_empty_journal(journal: EventJournal) -> None:
    snapshot, events = await journal.replay()

    assert snapshot is None
    assert events == []


@pytest.mark.anyio
async def test_replay_from_snapshot(journal: EventJournal) -> None:
    await journal.append({"n": 1})
    await journal.append({"n": 2})
    await journal.save_snapshot({"counter": 2})
    await journal.append({"n": 3})
    await journal.append({"n": 4})

    snapshot, events = await journal.replay()

    assert snapshot is not None
    assert snapshot.sequence == 2
    assert snapshot.state == {"counter": 2}
    assert [r.sequence for r in events] == [3, 4]
    assert [r.payload["n"] for r in events] == [3, 4]


@pytest.mark.anyio
async def test_replay_after_events_without_snapshot(journal: EventJournal) -> None:
    await journal.append({"n": 1})
    await journal.append({"n": 2})

    snapshot, events = await journal.replay()

    assert snapshot is None
    assert [r.sequence for r in events] == [1, 2]


@pytest.mark.anyio
async def test_sequence_initializes_from_existing_segments(tmp_path: Path) -> None:
    # Pre-seed the journal directory with two segment files.
    journal_dir = tmp_path / "journal"
    journal_dir.mkdir(parents=True)
    (journal_dir / "00000000000000000007.jsonl").write_text(
        json.dumps(
            {
                "sequence": 7,
                "timestamp": datetime.now(UTC).isoformat(),
                "payload": {"n": 7},
            }
        )
        + "\n",
        encoding="utf-8",
    )
    (journal_dir / "00000000000000000009.jsonl").write_text(
        json.dumps(
            {
                "sequence": 9,
                "timestamp": datetime.now(UTC).isoformat(),
                "payload": {"n": 9},
            }
        )
        + "\n",
        encoding="utf-8",
    )

    journal = EventJournal(tmp_path)
    record = await journal.append({"n": 10})

    assert record.sequence == 10


@pytest.mark.anyio
async def test_sequence_initializes_from_snapshot(tmp_path: Path) -> None:
    snapshots_dir = tmp_path / "snapshots"
    snapshots_dir.mkdir(parents=True)
    wrapper = {
        "sequence": 42,
        "timestamp": datetime.now(UTC).isoformat(),
        "state": {"counter": 42},
    }
    (snapshots_dir / "latest.json").write_text(
        json.dumps(wrapper), encoding="utf-8"
    )

    journal = EventJournal(tmp_path)
    record = await journal.append({"n": 43})

    assert record.sequence == 43


@pytest.mark.anyio
async def test_sequence_initializes_from_snapshot_and_segments(tmp_path: Path) -> None:
    journal_dir = tmp_path / "journal"
    journal_dir.mkdir(parents=True)
    (journal_dir / "00000000000000000010.jsonl").write_text(
        json.dumps(
            {
                "sequence": 10,
                "timestamp": datetime.now(UTC).isoformat(),
                "payload": {"n": 10},
            }
        )
        + "\n",
        encoding="utf-8",
    )

    snapshots_dir = tmp_path / "snapshots"
    snapshots_dir.mkdir(parents=True)
    wrapper = {
        "sequence": 25,
        "timestamp": datetime.now(UTC).isoformat(),
        "state": {"counter": 25},
    }
    (snapshots_dir / "latest.json").write_text(
        json.dumps(wrapper), encoding="utf-8"
    )

    journal = EventJournal(tmp_path)
    record = await journal.append({"n": 26})

    assert record.sequence == 26


@pytest.mark.anyio
async def test_no_temp_files_left_after_append(journal: EventJournal) -> None:
    await journal.append({"n": 1})

    temps = list(journal.journal_dir.glob("*.tmp-*"))
    assert temps == []


@pytest.mark.anyio
async def test_no_temp_files_left_after_snapshot(journal: EventJournal) -> None:
    await journal.save_snapshot({"foo": "bar"})

    temps = list(journal.snapshots_dir.glob("*.tmp-*"))
    assert temps == []


@pytest.mark.anyio
async def test_corrupt_segment_is_ignored_when_before_filter(journal: EventJournal) -> None:
    await journal.append({"n": 1})
    await journal.append({"n": 2})

    # Corrupt segment 1, but read only after sequence 1.
    segment = journal.journal_dir / "00000000000000000001.jsonl"
    segment.write_text("not-json\n", encoding="utf-8")

    records = await journal.read_since(after_sequence=1)
    assert [r.payload["n"] for r in records] == [2]


@pytest.mark.anyio
async def test_corrupt_segment_raises_on_read(journal: EventJournal) -> None:
    await journal.append({"n": 1})
    segment = journal.journal_dir / "00000000000000000001.jsonl"
    segment.write_text("not-json\n", encoding="utf-8")

    with pytest.raises(JournalError):
        await journal.read_since()


@pytest.mark.anyio
async def test_malformed_record_raises(journal: EventJournal) -> None:
    segment = journal.journal_dir / "00000000000000000001.jsonl"
    segment.write_text(json.dumps({"sequence": 1}) + "\n", encoding="utf-8")

    with pytest.raises(JournalError):
        await journal.read_since()


@pytest.mark.anyio
async def test_append_non_dict_payload_raises(journal: EventJournal) -> None:
    with pytest.raises(JournalError):
        await journal.append(["not", "a", "dict"])  # type: ignore[arg-type]


@pytest.mark.anyio
async def test_save_snapshot_non_dict_state_raises(journal: EventJournal) -> None:
    with pytest.raises(JournalError):
        await journal.save_snapshot(["not", "a", "dict"])  # type: ignore[arg-type]


@pytest.mark.anyio
async def test_non_json_serializable_payload_raises(journal: EventJournal) -> None:
    with pytest.raises(JournalError):
        await journal.append({"obj": object()})


@pytest.mark.anyio
async def test_non_json_serializable_state_raises(journal: EventJournal) -> None:
    with pytest.raises(JournalError):
        await journal.save_snapshot({"obj": object()})


@pytest.mark.anyio
async def test_read_since_invalid_after_sequence_type(journal: EventJournal) -> None:
    with pytest.raises(JournalError):
        await journal.read_since(after_sequence="not-an-int")  # type: ignore[arg-type]


@pytest.mark.anyio
async def test_concurrent_appends_are_sequential(journal: EventJournal) -> None:
    import asyncio

    async def append_n(n: int) -> JournalRecord:
        return await journal.append({"n": n})

    records = await asyncio.gather(*(append_n(i) for i in range(20)))
    sequences = sorted(r.sequence for r in records)

    assert sequences == list(range(1, 21))


@pytest.mark.anyio
async def test_latest_snapshot_reads_historical_when_latest_missing(tmp_path: Path) -> None:
    journal_dir = tmp_path / "journal"
    journal_dir.mkdir(parents=True)
    snapshots_dir = tmp_path / "snapshots"
    snapshots_dir.mkdir(parents=True)

    # Only a historical snapshot exists; latest.json is absent.
    wrapper = {
        "sequence": 5,
        "timestamp": datetime.now(UTC).isoformat(),
        "state": {"counter": 5},
    }
    (snapshots_dir / "snapshot-00000000000000000005.json").write_text(
        json.dumps(wrapper), encoding="utf-8"
    )

    journal = EventJournal(tmp_path)
    # latest_snapshot falls back to the newest historical snapshot.
    snapshot = await journal.latest_snapshot()
    assert snapshot is not None
    assert snapshot.sequence == 5
    assert snapshot.state == {"counter": 5}

    # The next append should still start after the historical snapshot.
    record = await journal.append({"n": 6})
    assert record.sequence == 6


@pytest.mark.anyio
async def test_atomic_write_is_actually_atomic(tmp_path: Path) -> None:
    """Ensure the atomic-write helper leaves no temp files behind on success."""
    target = tmp_path / "journal" / "atomic.jsonl"
    EventJournal._atomic_write(target, b'{"ok": true}\n')

    assert target.exists()
    assert target.read_text(encoding="utf-8") == '{"ok": true}\n'
    assert list(target.parent.glob("*.tmp-*")) == []


@pytest.mark.anyio
async def test_replay_applies_state_correctly_pattern(journal: EventJournal) -> None:
    """Demonstrate the canonical replay pattern: apply events to snapshot state."""

    def apply(state: dict[str, Any], payload: dict[str, Any]) -> dict[str, Any]:
        new_state = dict(state)
        if payload["type"] == "inc":
            new_state["counter"] = new_state.get("counter", 0) + payload["by"]
        return new_state

    await journal.append({"type": "inc", "by": 1})
    await journal.append({"type": "inc", "by": 2})
    await journal.save_snapshot({"counter": 3})
    await journal.append({"type": "inc", "by": 4})
    await journal.append({"type": "inc", "by": 5})

    snapshot, events = await journal.replay()
    assert snapshot is not None
    state = dict(snapshot.state)
    for record in events:
        state = apply(state, record.payload)

    assert state["counter"] == 12  # snapshot 3 + events 4 + 5
