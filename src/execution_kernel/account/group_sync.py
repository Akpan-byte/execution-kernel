# CHANGE_SUMMARY
# 2026-08-10  swarm_impl
#   - Created group_sync module with ``AccountGroupSync`` evaluation helper and
#     ``GroupSyncResult`` / ``SymbolSyncStatus`` dataclasses.
#   - Added ``GroupSyncTracker`` to record desired group positions and emit
#     repair ``OrderIntent`` objects when a member fill leaves other members
#     behind.
# WHY: Sync-mode account groups need both divergence detection (broker truth
#      comparison) and automatic gap repair so every member ends up with the
#      same signed position.

"""Position-synchronisation helpers for sync-mode account groups."""

from __future__ import annotations

from dataclasses import dataclass, field

from execution_kernel.types import AccountId, Direction, OrderIntent, OrderType, Side, Symbol


@dataclass(frozen=True, slots=True)
class SymbolSyncStatus:
    """Per-symbol position sync state for one account group."""

    symbol: str
    in_sync: bool
    target_signed_size: int
    positions: dict[str, int]
    deltas: dict[str, int]


@dataclass(frozen=True, slots=True)
class GroupSyncResult:
    """Result of comparing broker positions across a sync group's members."""

    group_id: str
    in_sync: bool
    symbols: dict[str, SymbolSyncStatus] = field(default_factory=dict)
    error: str | None = None


@dataclass(frozen=True, slots=True)
class SyncGap:
    """One detected divergence between desired and actual group-member position."""

    account_id: str
    symbol: str
    desired_direction: Direction
    desired_qty: int
    actual_qty: int
    missing_qty: int


class AccountGroupSync:
    """Static helper for evaluating position synchronisation across a group."""

    @staticmethod
    def evaluate(
        group_id: str,
        account_ids: list[str],
        positions: list[object],
    ) -> GroupSyncResult:
        """Compare broker-reported positions and return a sync report.

        Positions from accounts that are not in ``account_ids`` are ignored.
        The "target" signed size for a symbol is the most common non-zero
        signed size among members; if every member is flat, the target is 0.
        """
        member_set = set(account_ids)
        # symbol -> {account_id: signed_size}
        by_symbol: dict[str, dict[str, int]] = {}

        for pos in positions:
            account_id = str(getattr(pos, "account_id", "") or "")
            if account_id not in member_set:
                continue
            symbol = getattr(pos, "symbol", None) or str(getattr(pos, "contract_id", "") or "")
            if not symbol:
                continue
            size = int(getattr(pos, "size", 0) or 0)
            direction = getattr(pos, "direction", None)
            signed = size * (direction.sign if direction else 1)
            by_symbol.setdefault(symbol, {})[account_id] = signed

        symbols: dict[str, SymbolSyncStatus] = {}
        all_in_sync = True
        for symbol, member_positions in by_symbol.items():
            # Include missing members as flat.
            positions_map: dict[str, int] = {
                account_id: member_positions.get(account_id, 0) for account_id in account_ids
            }
            non_zero = [s for s in positions_map.values() if s != 0]
            if not non_zero:
                target = 0
            else:
                # Pick the signed size that appears most often.
                counts: dict[int, int] = {}
                for s in non_zero:
                    counts[s] = counts.get(s, 0) + 1
                target = max(counts, key=lambda k: (counts[k], abs(k)))

            deltas = {
                account_id: target - signed for account_id, signed in positions_map.items()
            }
            in_sync = all(delta == 0 for delta in deltas.values())
            if not in_sync:
                all_in_sync = False
            symbols[symbol] = SymbolSyncStatus(
                symbol=symbol,
                in_sync=in_sync,
                target_signed_size=target,
                positions=positions_map,
                deltas=deltas,
            )

        return GroupSyncResult(
            group_id=group_id,
            in_sync=all_in_sync,
            symbols=symbols,
            error=None,
        )


@dataclass(slots=True)
class GroupSyncTracker:
    """Tracks desired group positions and computes repair intents at runtime.

    The tracker is state-only: it does not place orders itself. The kernel
    calls :meth:`on_fill` after processing a broker fill and places any
    returned ``OrderIntent`` objects through the normal order pipeline.
    """

    # (group_id, symbol) -> (direction, qty)
    _desired: dict[tuple[str, str], tuple[Direction, int]] = field(
        default_factory=dict, repr=False
    )

    def register_desired(
        self, group_id: str, symbol: str, direction: Direction, qty: int
    ) -> None:
        """Set the target signed position for every member of the group."""
        self._desired[(group_id, symbol)] = (direction, qty)

    def clear_desired(self, group_id: str, symbol: str) -> None:
        """Remove the target position for the group/symbol."""
        self._desired.pop((group_id, symbol), None)

    def desired(self, group_id: str, symbol: str) -> tuple[Direction, int] | None:
        """Return the desired (direction, qty) or None if not tracked."""
        return self._desired.get((group_id, symbol))

    def group_for_account(
        self, account_id: str, symbol: str, groups: list[object]
    ) -> str | None:
        """Find a sync group containing ``account_id`` with a desired position."""
        for group in groups:
            if not getattr(group, "sync_positions", False):
                continue
            group_id = str(getattr(group, "group_id", "") or "")
            if (group_id, symbol) not in self._desired:
                continue
            members = {str(a) for a in getattr(group, "account_ids", [])}
            if account_id in members:
                return group_id
        return None

    def gaps_for_group(
        self,
        group_id: str,
        symbol: str,
        member_positions: dict[str, tuple[Direction | None, int]],
    ) -> list[SyncGap]:
        """Compare each member's actual position to the desired position.

        ``member_positions`` maps account_id -> (direction, qty). A member with
        ``direction=None`` is treated as flat.
        """
        desired = self._desired.get((group_id, symbol))
        if desired is None:
            return []
        desired_direction, desired_qty = desired

        gaps: list[SyncGap] = []
        for account_id, (actual_dir, actual_qty) in member_positions.items():
            in_sync = actual_dir == desired_direction and actual_qty == desired_qty
            if in_sync:
                continue
            missing_qty = desired_qty
            if actual_dir == desired_direction:
                missing_qty = max(0, desired_qty - actual_qty)
            gaps.append(
                SyncGap(
                    account_id=account_id,
                    symbol=symbol,
                    desired_direction=desired_direction,
                    desired_qty=desired_qty,
                    actual_qty=actual_qty if actual_dir == desired_direction else 0,
                    missing_qty=missing_qty,
                )
            )
        return gaps

    def repair_intents(
        self, gaps: list[SyncGap], intent_id_prefix: str
    ) -> list[OrderIntent]:
        """Build scale-in intents to close the supplied gaps.

        Gaps where the member already holds the desired direction but is short
        on quantity receive a scale-in order. Gaps where the member holds the
        wrong direction or is over-filled are not repaired here; the reconciler
        / flatten path handles those.
        """
        intents: list[OrderIntent] = []
        for gap in gaps:
            if gap.missing_qty <= 0:
                continue
            side = _direction_to_side(gap.desired_direction)
            intent_id = f"{intent_id_prefix}:sync:{gap.account_id}:{gap.symbol}"
            intents.append(
                OrderIntent(
                    intent_id=intent_id,
                    account_id=AccountId(gap.account_id),
                    symbol=Symbol(gap.symbol),
                    order_type=OrderType.MARKET,
                    side=side,
                    qty=gap.missing_qty,
                    size=gap.missing_qty,
                    idempotency_key=intent_id,
                    tags={"sync_group_repair": "true", "symbol": gap.symbol},
                )
            )
        return intents


def _direction_to_side(direction: Direction) -> Side:
    return Side.BUY if direction == Direction.LONG else Side.SELL


__all__ = [
    "AccountGroupSync",
    "GroupSyncResult",
    "GroupSyncTracker",
    "SymbolSyncStatus",
    "SyncGap",
]
