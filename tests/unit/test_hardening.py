# CHANGE_SUMMARY
# 2026-08-09  opencode
#   - Added Phase 11 hardening tests: Hypothesis property tests over the
#     StrategySlot state machine, chaos tests (duplicate/stale fills, kill
#     switch mid-entry, stale snapshot reconciliation), and a restart-mid-trade
#     test that rebuilds the kernel + slot from the event journal/snapshot and
#     asserts no double-fill or position drift.
#   - Set a hard test timeout (Hypothesis deadline) so runaway shrinking fails
#     fast instead of hanging the suite.
# 2026-08-10  qa-agent
#   - Updated fill_series() helper to the new account-scoped slot-id format
#     (kernel_id:account_id:tag:symbol).
# WHY: Property/chaos helpers must match the kernel's new slot naming so future
#      tests do not silently target a non-existent slot.

"""Hardening tests: property, chaos, and restart-mid-trade scenarios."""

from __future__ import annotations

import asyncio
import datetime as dt
import json
from pathlib import Path
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from execution_kernel.account.account import Account
from execution_kernel.config import KernelConfig
from execution_kernel.journal import EventJournal, JournalError
from execution_kernel.kernel import ExecutionKernel
from execution_kernel.strategy.slot import SlotState, StrategySlot
from execution_kernel.types import (
    Direction,
    FillEvent,
    OrderResult,
    PositionSnapshot,
    Side,
)

# ---------------------------------------------------------------------------
# Shared doubles
# ---------------------------------------------------------------------------


class FakeAdapter:
    """Minimal broker adapter double for chaos/restart tests."""

    def __init__(self) -> None:
        """Initialize an empty adapter double."""
        self.placed: list[Any] = []
        self.positions: list[PositionSnapshot] = []

    async def place_order(self, intent: Any) -> OrderResult:
        """Place an order, returning a fabricated success result."""
        self.placed.append(intent)
        return OrderResult(success=True, order_id=f"o{len(self.placed)}")

    async def cancel_order(self, order_id: str) -> Any:
        """Cancel an order, returning a fabricated success result."""
        return type("CR", (), {"success": True, "order_id": str(order_id)})()

    async def modify_order(self, order_id: str, update: Any) -> Any:
        """Modify an order, returning a fabricated success result."""
        return type("MR", (), {"success": True, "order_id": str(order_id)})()

    async def get_positions(self, account: str) -> list[PositionSnapshot]:
        """Return the adapter double's broker position list."""
        return self.positions

    async def get_orders(self, account: str) -> list[Any]:
        """Return an empty working-order list."""
        return []

    async def close_position(self, account: str, symbol: str) -> Any:
        """Remove the symbol from broker positions and report success."""
        self.positions = [p for p in self.positions if p.symbol != symbol]
        return type("CL", (), {"success": True, "closed_qty": 1})()


def make_kernel(kernel_id: str = "k") -> ExecutionKernel:
    """Build a fresh kernel with a temp data dir."""
    return ExecutionKernel(
        config=KernelConfig(data_dir=Path("/tmp/ek-hardening")),
        kernel_id=kernel_id,
    )


def make_fill(
    fill_id: str,
    slot_id: str,
    side: Side,
    qty: int,
    price: float,
    *,
    symbol: str = "NQ",
    account_id: str = "a1",
) -> FillEvent:
    """Construct a FillEvent tagged for the given slot."""
    return FillEvent(
        fill_id=fill_id,
        order_id=f"o-{fill_id}",
        account_id=account_id,
        side=side,
        qty=qty,
        price=price,
        timestamp=dt.datetime.now(dt.UTC),
        symbol=symbol,
        tags={"slot_id": slot_id},
    )


def fill_series(
    fills: list[tuple[str, Side, int, float]],
) -> list[FillEvent]:
    """Build fills for a single make_fill slot id."""
    slot_id = "k:a1:orb:NQ"
    return [
        make_fill(fid, slot_id, side, qty, price)
        for fid, side, qty, price in fills
    ]


# ---------------------------------------------------------------------------
# Hypothesis property tests: StrategySlot state machine
# ---------------------------------------------------------------------------

_SIDE = st.sampled_from([Side.BUY, Side.SELL])
_PRICE = st.floats(min_value=0.5, max_value=5000.0, allow_nan=False, allow_infinity=False)
_QTY = st.integers(min_value=1, max_value=20)


def _check_slot_invariants(slot: StrategySlot, max_qty: int = 400) -> None:
    """Structural invariants that must hold after every transition."""
    assert slot.qty >= 0
    assert slot.qty <= max_qty
    assert (slot.side is None) == (slot.qty == 0)
    if slot.qty > 0:
        assert slot.side is not None
        assert slot.avg_entry > 0.0
    if slot.state == SlotState.WORKING:
        assert slot.qty > 0
    if slot.state == SlotState.FLAT:
        assert slot.qty == 0
    assert slot._pending_actions >= 0


class TestSlotPropertyTests:
    """Hypothesis property tests over the StrategySlot state machine."""

    @given(st.lists(st.tuples(_SIDE, _QTY, _PRICE), min_size=1, max_size=60))
    @settings(max_examples=200, deadline=2000)
    def test_same_side_weighted_average(self, entries: list[tuple[Side, int, float]]) -> None:
        """Averaging is a true weighted mean, bounded by the price range."""
        first_side = entries[0][0]
        # Only use entries of one side so the weighted-average contract holds.
        fills = [(side, qty, price) for side, qty, price in entries if side == first_side]
        if not fills:
            return
        slot = StrategySlot(slot_id="s")
        expect_qty = 0
        expect_num: float = 0.0
        for _, qty, price in fills:
            slot.mark_entry_acked(Side.BUY if first_side == Side.BUY else Side.SELL, qty, price)
            expect_qty += qty
            expect_num += qty * price
        assert slot.qty == expect_qty
        assert slot.side is not None
        assert slot.avg_entry == pytest.approx(expect_num / expect_qty, rel=1e-9)
        assert slot.state == SlotState.WORKING
        low = min(p for _, _, p in fills)
        high = max(p for _, _, p in fills)
        epsilon = max(abs(low), abs(high), 1.0) * 1e-9
        assert low - epsilon <= slot.avg_entry <= high + epsilon

    @given(st.lists(st.tuples(_SIDE, _QTY, _PRICE), min_size=1, max_size=80))
    @settings(max_examples=200, deadline=2000)
    def test_qty_never_negative_across_arbitrary_fills(
        self, fills: list[tuple[Side, int, float]]
    ) -> None:
        """Arbitrary opposite-direction fills never drive qty below zero."""
        slot = StrategySlot(slot_id="s")
        for side, qty, price in fills:
            slot.mark_entry_acked(side, qty, price)
            _check_slot_invariants(slot)

    @given(st.lists(st.tuples(_SIDE, _QTY, _PRICE), min_size=1, max_size=30))
    @settings(max_examples=100, deadline=2000)
    def test_flatten_returns_slot_to_clean_flat(self, fills: list[tuple[Side, int, float]]) -> None:
        """Outstanding positions can always be flattened back to clean FLAT."""
        slot = StrategySlot(slot_id="s")
        for side, qty, price in fills:
            slot.mark_entry_acked(side, qty, price)
            if slot.has_position and slot.can_flatten():
                assert slot.mark_flatten_sent()
        # A busied slot may be mid-flatten; force completion via opposite fills.
        if slot.qty > 0 and slot.state == SlotState.WORKING:
            slot.mark_flatten_sent()
        if slot.state == SlotState.FLATTENING:
            slot.mark_flatten_complete()
        assert slot.qty == 0
        assert slot.side is None
        assert slot.state == SlotState.FLAT
        _check_slot_invariants(slot)

    @given(st.integers(min_value=1, max_value=20), _PRICE)
    @settings(max_examples=50, deadline=2000)
    def test_entry_sent_guard_is_sticky(self, qty: int, price: float) -> None:
        """Entry send is rejected once the slot leaves FLAT."""
        slot = StrategySlot(slot_id="s")
        assert slot.mark_entry_sent() is True
        # While ENTERING, a second send must be rejected.
        assert slot.mark_entry_sent() is False
        slot.mark_entry_acked(Side.BUY, qty, price)
        # While WORKING, entry send must be rejected too.
        assert slot.mark_entry_sent() is False


# ---------------------------------------------------------------------------
# Chaos tests: duplicate, stale, and out-of-order fills
# ---------------------------------------------------------------------------


class TestFillChaos:
    """Chaos tests for duplicate, stale, and out-of-order fills."""

    def test_duplicate_fill_ids_never_double_count(self) -> None:
        """Replaying the same fill_id must not inflate the position."""
        kernel = make_kernel()
        adapter = FakeAdapter()
        kernel.register_account(Account(account_id="a1"), adapter=adapter)
        slot = kernel.ensure_slot("a1", "NQ", "orb")
        slot.mark_entry_sent()

        fill = make_fill("f1", slot.slot_id, Side.BUY, 2, 100.0)
        kernel.on_fill(fill)
        for _ in range(3):
            kernel.on_fill(fill)  # replay of the same fill_id
        assert slot.qty == 2
        assert slot.avg_entry == pytest.approx(100.0)

    def test_out_of_order_fills_converge_to_same_state(self) -> None:
        """Distinct fills landing out of order converge to the correct state."""
        # Fill order 2 lands before fill order 1 within the same slot; both
        # are distinct fill_ids so both must be applied, converging correctly.
        kernel = make_kernel()
        adapter = FakeAdapter()
        kernel.register_account(Account(account_id="a1"), adapter=adapter)
        slot = kernel.ensure_slot("a1", "NQ", "orb")
        slot.mark_entry_sent()

        f1 = make_fill("f1", slot.slot_id, Side.BUY, 1, 100.0)
        f2 = make_fill("f2", slot.slot_id, Side.BUY, 1, 110.0)
        kernel.on_fill(f2)  # out-of-order: second order confirmed first
        kernel.on_fill(f1)
        assert slot.qty == 2
        assert slot.avg_entry == pytest.approx(105.0)

    def test_stale_fill_after_flatten_does_not_resurrect_position(self) -> None:
        """A late fill for a flattened slot must not re-open the position."""
        kernel = make_kernel()
        adapter = FakeAdapter()
        kernel.register_account(Account(account_id="a1"), adapter=adapter)
        slot = kernel.ensure_slot("a1", "NQ", "orb")
        slot.mark_entry_sent()
        slot.mark_entry_acked(Side.BUY, 2, 100.0)
        assert slot.state == SlotState.WORKING

        # Flatten closes the slot.
        slot.mark_flatten_sent()
        slot.mark_flatten_complete(realized_pnl=10.0)
        assert slot.state == SlotState.FLAT

        # A late fill (new fill_id, e.g. a delayed exit fill report) arrives.
        late = make_fill("late1", slot.slot_id, Side.BUY, 2, 100.0)
        kernel.on_fill(late)
        assert slot.qty == 0
        assert slot.side is None
        assert slot.state == SlotState.FLAT

    def test_fill_without_slot_tag_is_safe(self) -> None:
        """An orphan fill must be dropped without mutating any slot."""
        kernel = make_kernel()
        adapter = FakeAdapter()
        kernel.register_account(Account(account_id="a1"), adapter=adapter)
        orphan = make_fill("orphan", "k:no-such-slot", Side.BUY, 5, 100.0)
        kernel.on_fill(orphan)  # must not raise or mutate any slot
        assert kernel.slots == []


class TestKillSwitchChaos:
    """Chaos tests around the kill switch mid-live-bracket."""

    def test_kill_switch_mid_bracket_blocks_new_entries_but_allows_in_flight(self) -> None:
        """Kill switch blocks fresh entries but does not cancel in-flight fills."""
        kernel = make_kernel()
        adapter = FakeAdapter()
        kernel.register_account(Account(account_id="a1"), adapter=adapter)
        slot = kernel.ensure_slot("a1", "NQ", "orb")
        slot.mark_entry_sent()

        # An entry is already in flight when the kill switch trips.
        kernel.risk_guard.activate_kill_switch()

        # A brand-new entry on a different symbol must be blocked.
        other = kernel.ensure_slot("a1", "ES", "orb")
        other.mark_entry_sent()
        seed = kernel.risk_guard.check_pre_order()
        assert seed[0] is False

        # The in-flight fill still lands and the slot reaches WORKING.
        fill = make_fill("f1", slot.slot_id, Side.BUY, 2, 100.0, symbol="NQ")
        kernel.on_fill(fill)
        assert slot.qty == 2
        assert slot.state == SlotState.WORKING


class TestStaleSnapshotReconciliation:
    """Reconciliation behavior against (stale) broker snapshots."""

    def test_reconcile_against_stale_snapshot_matches_broker_truth(self) -> None:
        """Matching broker truth produces no discrepancies."""
        kernel = make_kernel()
        adapter = FakeAdapter()
        kernel.register_account(Account(account_id="a1"), adapter=adapter)
        slot = kernel.ensure_slot("a1", "NQ", "orb")
        slot.mark_entry_sent()
        slot.mark_entry_acked(Side.BUY, 2, 100.0)

        # Broker truth reflects the same position.
        adapter.positions = [
            PositionSnapshot(
                account_id="a1", symbol="NQ", size=2,
                average_price=100.0, direction=Direction.LONG,
            )
        ]
        discrepancies = asyncio.run(kernel.reconcile())
        assert discrepancies == []

    def test_reconcile_flags_position_drift_after_double_count(self) -> None:
        """Internal/broker qty mismatch is surfaced as POSITION_QTY."""
        kernel = make_kernel()
        adapter = FakeAdapter()
        kernel.register_account(Account(account_id="a1"), adapter=adapter)
        slot = kernel.ensure_slot("a1", "NQ", "orb")
        slot.mark_entry_sent()
        # Force a drift: internal counts 3, broker has 2.
        slot.mark_entry_acked(Side.BUY, 3, 100.0)
        adapter.positions = [
            PositionSnapshot(
                account_id="a1", symbol="NQ", size=2,
                average_price=100.0, direction=Direction.LONG,
            )
        ]
        discrepancies = asyncio.run(kernel.reconcile())
        assert any(d.discrepancy_type == "POSITION_QTY" for d in discrepancies)


# ---------------------------------------------------------------------------
# Restart mid-trade: journal + snapshot replay must not double-fill
# ---------------------------------------------------------------------------


def _slot_from_snapshot(state: dict[str, Any]) -> StrategySlot:
    """Rebuild a StrategySlot from a journal snapshot dict."""
    return StrategySlot(
        slot_id=state["slot_id"],
        account_id=state["account_id"],
        symbol=state["symbol"],
        strategy_tag=state["strategy_tag"],
        side=Direction(state["side"]) if state.get("side") else None,
        qty=state["qty"],
        avg_entry=state["avg_entry"],
        realized_pnl=state["realized_pnl"],
        _state=state["state"],
        _pending_actions=state["pending_actions"],
    )


class TestRestartMidTrade:
    """Restart-mid-trade recovery from journal snapshots."""

    def test_restart_rebuilds_position_without_double_fill(self, tmp_path: Path) -> None:
        """Replaying committed fills after restart must not inflate qty."""
        journal = EventJournal(tmp_path / "journal")
        kernel = make_kernel(kernel_id="k")
        adapter = FakeAdapter()
        kernel.register_account(Account(account_id="a1"), adapter=adapter)
        slot = kernel.ensure_slot("a1", "NQ", "orb")

        # Lifecycle: entry sent -> fill -> WORKING (2 contracts @ 100).
        slot.mark_entry_sent()
        fill1 = make_fill("f1", slot.slot_id, Side.BUY, 2, 100.0)
        kernel.on_fill(fill1)
        assert slot.qty == 2

        # Persist committed fill + snapshot so a crash is recoverable.
        asyncio.run(journal.append({"kind": "fill", "fill_id": "f1"}))
        committed_fills = ["f1"]
        asyncio.run(
            journal.save_snapshot({"slot": slot.to_dict(), "committed_fills": committed_fills})
        )

        # Simulate restart: new kernel + rebuild slot from snapshot.
        kernel2 = make_kernel(kernel_id="k")
        kernel2.register_account(Account(account_id="a1"), adapter=adapter)
        snap, _events = asyncio.run(journal.replay())
        assert snap is not None
        restored = _slot_from_snapshot(dict(snap.state["slot"]))
        kernel2._slots[restored.slot_id] = restored
        for fid in snap.state.get("committed_fills", []):
            kernel2.fill_detector.record_fill(fid, fill1)

        # Replay the same fill: must be dropped by the detector.
        fill2 = make_fill("f1", restored.slot_id, Side.BUY, 2, 100.0)
        kernel2.on_fill(fill2)
        assert restored.qty == 2
        assert restored.avg_entry == pytest.approx(100.0)
        assert restored.state == SlotState.WORKING

        # Broker reconcile shows no drift.
        adapter.positions = [
            PositionSnapshot(
                account_id="a1", symbol="NQ", size=2,
                average_price=100.0, direction=Direction.LONG,
            )
        ]
        discrepancy = asyncio.run(kernel2.reconcile())
        assert discrepancy == []

    def test_restart_from_latest_snapshot_skips_older_events(self, tmp_path: Path) -> None:
        """Replay resumes after the snapshot sequence, skipping older events."""
        journal = EventJournal(tmp_path / "journal")
        asyncio.run(journal.append({"kind": "entry", "qty": 1}))
        asyncio.run(journal.append({"kind": "fill", "fill_id": "f-old"}))
        asyncio.run(journal.save_snapshot({"slot": {}, "committed_fills": ["f-old"]}))
        asyncio.run(journal.append({"kind": "fill", "fill_id": "f-new"}))

        snap, events = asyncio.run(journal.replay())
        assert snap is not None
        # Replay resumes *after* the snapshot sequence; only f-new is replayed.
        assert len(events) == 1
        assert events[0].payload["fill_id"] == "f-new"


# ---------------------------------------------------------------------------
# Journal durability / corruption hardening
# ---------------------------------------------------------------------------


class TestJournalChaos:
    """Journal durability and corruption hardening."""

    def test_corrupt_segment_line_raises_but_does_not_poison_others(self, tmp_path: Path) -> None:
        """A corrupt segment surfaces as JournalError and leaves others intact."""
        journal = EventJournal(tmp_path / "j2")
        asyncio.run(journal.append({"kind": "fill", "fill_id": "f1"}))
        asyncio.run(journal.append({"kind": "fill", "fill_id": "f2"}))

        # Corrupt the second segment inline.
        segs = sorted((tmp_path / "j2" / "journal").glob("*.jsonl"))
        assert len(segs) >= 2
        segs[1].write_text("{not-json\n", encoding="utf-8")

        # read_since surface the corruption as a JournalError.
        with pytest.raises(JournalError):
            asyncio.run(journal.read_since())

        # The first segment is still intact.
        first = json.loads(segs[0].read_text(encoding="utf-8"))
        assert first["payload"]["fill_id"] == "f1"
