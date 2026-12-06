"""Service facade for M3 campaign edition control and cache invalidation propagation."""

from __future__ import annotations

from typing import Any, Sequence

from news_ab_sentinel.core.push_wal_store import PushWalStore
from news_ab_sentinel.mutex_slot_allocator.contracts import (
    AllocationAdjudication,
    AllocationAdjudicationRejected,
    CampaignSlotProposal,
    ChannelCoordinateFrozenError,
    ChannelMutexSnapshot,
    LegacySampleRow,
)
from news_ab_sentinel.mutex_slot_allocator.service import MutexSlotAllocatorService

from .contracts import (
    CacheInvalidationEvent,
    ChannelEditionRecord,
    EditionCommitReceipt,
    StaleEditionConflictError,
)
from .edition_ledger import EditionLedgerEngine, diff_edition_payloads


class CampaignVersionControlService:
    """Commits verified mutex snapshots to SQLite WAL and propagates digest invalidations."""

    def __init__(
        self,
        wal_store: PushWalStore,
        slot_allocator: MutexSlotAllocatorService,
    ) -> None:
        self.wal_store = wal_store
        self.slot_allocator = slot_allocator
        self._ledger = EditionLedgerEngine(wal_store)

    def get_current_edition(self, channel_id: str) -> ChannelEditionRecord | None:
        """Read current committed edition for a channel from SQLite WAL."""
        return self._ledger.read_latest(channel_id)

    def get_edition_history(self, channel_id: str) -> list[ChannelEditionRecord]:
        """List chronological WAL edition history for a channel."""
        return self._ledger.read_history(channel_id)

    def resolve_lineage_coordinates(
        self,
        channel_id: str,
        current: ChannelEditionRecord | None,
        total_slots: int | None,
        layer_salt: str | None,
    ) -> tuple[int, str]:
        """Resolve effective channel coordinates, enforcing the running-lineage freeze.

        The first edition defines ``(total_slots, layer_salt)``; every later switch must
        inherit them.  An explicitly requested different value is rejected with
        :class:`ChannelCoordinateFrozenError` so a running channel can never silently
        swap its slot space or hash salt through a new edition.
        """
        allocator = self.slot_allocator
        if current is None:
            effective_total = (
                allocator.default_total_slots if total_slots is None else int(total_slots)
            )
            effective_salt = (
                allocator.default_salt if layer_salt is None else str(layer_salt)
            )
            if effective_total <= 0:
                raise ValueError("total_slots must be a positive integer")
            return effective_total, effective_salt

        payload = current.snapshot_payload or {}
        frozen_total = int(payload.get("total_slots", allocator.default_total_slots))
        frozen_salt = str(payload.get("layer_salt", allocator.default_salt))
        if total_slots is not None and int(total_slots) != frozen_total:
            raise ChannelCoordinateFrozenError(
                channel_id=channel_id,
                coordinate_field="total_slots",
                expected=frozen_total,
                requested=int(total_slots),
            )
        if layer_salt is not None and str(layer_salt) != frozen_salt:
            raise ChannelCoordinateFrozenError(
                channel_id=channel_id,
                coordinate_field="layer_salt",
                expected=frozen_salt,
                requested=str(layer_salt),
            )
        return frozen_total, frozen_salt

    def adjudicate_allocation(
        self,
        channel_id: str,
        proposals: Sequence[CampaignSlotProposal],
        total_slots: int | None = None,
        layer_salt: str | None = None,
        fallback_strategy: str | None = None,
        *,
        cutover_ts: int | None = None,
        reader_ids: Sequence[str] | None = None,
        legacy_samples: Sequence[LegacySampleRow | dict[str, Any]] | None = None,
        evaluation_window_start_ts: int | None = None,
        migration_budget: dict[str, Any] | int | float | None = None,
        sticky: bool = True,
        legacy_strict: bool = False,
        anchor_campaign_ids: Sequence[str] = (),
    ) -> AllocationAdjudication:
        """Run the allocation entry's freeze + sticky-min-migration + acceptance verdict.

        This performs no WAL write and no routing-cache mutation; callers may use it
        for dry-run adjudication.  ``commit_allocation`` invokes the same path and only
        commits when the verdict is ACCEPTED.
        """
        current = self._ledger.read_latest(channel_id)
        effective_total, effective_salt = self.resolve_lineage_coordinates(
            channel_id=channel_id,
            current=current,
            total_slots=total_slots,
            layer_salt=layer_salt,
        )
        return self.slot_allocator.adjudicate_allocation(
            channel_id=channel_id,
            proposals=proposals,
            total_slots=effective_total,
            layer_salt=effective_salt,
            fallback_strategy=fallback_strategy,
            baseline_record=current,
            cutover_ts=cutover_ts,
            reader_ids=reader_ids,
            legacy_samples=legacy_samples,
            evaluation_window_start_ts=evaluation_window_start_ts,
            migration_budget=migration_budget,
            sticky=sticky,
            legacy_strict=legacy_strict,
            anchor_campaign_ids=anchor_campaign_ids,
        )

    def commit_allocation(
        self,
        channel_id: str,
        proposals: Sequence[CampaignSlotProposal],
        expected_edition: int,
        total_slots: int | None = None,
        layer_salt: str | None = None,
        fallback_strategy: str | None = None,
        reason: str = "slot_allocation_commit",
        *,
        cutover_ts: int | None = None,
        reader_ids: Sequence[str] | None = None,
        legacy_samples: Sequence[LegacySampleRow | dict[str, Any]] | None = None,
        evaluation_window_start_ts: int | None = None,
        migration_budget: dict[str, Any] | int | float | None = None,
        sticky: bool = True,
        legacy_strict: bool = False,
        anchor_campaign_ids: Sequence[str] = (),
    ) -> EditionCommitReceipt:
        """Adjudicate, verify zero-overlap slots, CAS-commit in WAL, and refresh M2 cache.

        Adjudication and acceptance complete before any WAL/cache mutation.  Any rejection
        (frozen-coordinate violation, failed acceptance/budget, leakage strict mode) or
        optimistic-lock conflict leaves the previous edition and its routing cache
        untouched, so readers keep the original bucketing.
        """
        adjudication = self.adjudicate_allocation(
            channel_id=channel_id,
            proposals=proposals,
            total_slots=total_slots,
            layer_salt=layer_salt,
            fallback_strategy=fallback_strategy,
            cutover_ts=cutover_ts,
            reader_ids=reader_ids,
            legacy_samples=legacy_samples,
            evaluation_window_start_ts=evaluation_window_start_ts,
            migration_budget=migration_budget,
            sticky=sticky,
            legacy_strict=legacy_strict,
            anchor_campaign_ids=anchor_campaign_ids,
        )
        if not adjudication.accepted or adjudication.snapshot is None:
            raise AllocationAdjudicationRejected(adjudication)
        return self._commit_snapshot_internal(
            snapshot=adjudication.snapshot,
            expected_edition=expected_edition,
            status="ACTIVE",
            active_strategy="mutex_experiment_layer",
            reason=reason,
            adjudication=adjudication,
        )

    def commit_rollback_to_fallback(
        self,
        channel_id: str,
        expected_edition: int,
        start_ts: int,
        end_ts: int,
        fallback_strategy: str,
        total_slots: int | None = None,
        layer_salt: str | None = None,
        reason: str = "kill_switch_rollback",
    ) -> EditionCommitReceipt:
        """Atomically commit a 100% fallback edition in SQLite WAL and evict prior experiment cache."""
        current = self._ledger.read_latest(channel_id)
        effective_total, effective_salt = self.resolve_lineage_coordinates(
            channel_id=channel_id,
            current=current,
            total_slots=total_slots,
            layer_salt=layer_salt,
        )
        snapshot = self.slot_allocator.build_fallback_snapshot(
            channel_id=channel_id,
            start_ts=start_ts,
            end_ts=end_ts,
            total_slots=effective_total,
            layer_salt=effective_salt,
            fallback_strategy=fallback_strategy,
        )
        return self._commit_snapshot_internal(
            snapshot=snapshot,
            expected_edition=expected_edition,
            status="ROLLED_BACK",
            active_strategy=fallback_strategy,
            reason=reason,
        )

    def reload_cache_from_wal(self, channel_id: str) -> ChannelEditionRecord | None:
        """Hydrate M2 routing cache from the latest committed WAL edition."""
        record = self._ledger.read_latest(channel_id)
        if record is None:
            return None
        snapshot = ChannelMutexSnapshot.from_dict(record.snapshot_payload)
        self.slot_allocator.bind_snapshot_cache(
            snapshot=snapshot,
            edition=record.edition,
            config_hash=record.config_hash,
        )
        return record

    def assert_fresh_config_hash(self, channel_id: str, config_hash: str) -> ChannelEditionRecord:
        """Ensure caller's config digest still matches the latest WAL edition."""
        current = self._ledger.read_latest(channel_id)
        if current is None:
            raise StaleEditionConflictError(channel_id, expected_edition=1, actual_edition=0)
        if current.config_hash != config_hash:
            raise ValueError(
                f"Stale config_hash for channel '{channel_id}': "
                f"provided={config_hash}, active={current.config_hash} (edition={current.edition})"
            )
        return current

    def _commit_snapshot_internal(
        self,
        snapshot: ChannelMutexSnapshot,
        expected_edition: int,
        status: str,
        active_strategy: str,
        reason: str,
        adjudication: AllocationAdjudication | None = None,
    ) -> EditionCommitReceipt:
        previous, committed = self._ledger.commit_cas(
            channel_id=snapshot.channel_id,
            expected_edition=expected_edition,
            snapshot_dict=snapshot.to_dict(),
            status=status,
            active_strategy=active_strategy,
            reason=reason,
        )
        cache_event = self.slot_allocator.bind_snapshot_cache(
            snapshot=snapshot,
            edition=committed.edition,
            config_hash=committed.config_hash,
        )
        invalidation = CacheInvalidationEvent(
            channel_id=committed.channel_id,
            evicted_edition=cache_event["evicted_edition"],
            evicted_config_hash=cache_event["evicted_config_hash"],
            active_edition=committed.edition,
            active_config_hash=committed.config_hash,
            invalidated=cache_event["evicted_config_hash"] is not None,
        )
        diff = diff_edition_payloads(committed.channel_id, previous, committed)
        return EditionCommitReceipt(
            record=committed,
            invalidation=invalidation,
            diff=diff,
            adjudication=adjudication,
        )
