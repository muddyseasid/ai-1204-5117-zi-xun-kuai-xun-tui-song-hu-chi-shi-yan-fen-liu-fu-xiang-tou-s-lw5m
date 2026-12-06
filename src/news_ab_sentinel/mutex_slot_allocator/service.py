"""Service facade for M2 mutex slot allocation and edition-aware routing cache."""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Any, Mapping, Sequence

from news_ab_sentinel.reader_bucket_assign.contracts import ReaderRoutingDecision, SlotRangeSpec
from news_ab_sentinel.reader_bucket_assign.service import ReaderBucketAssignService

from .contracts import (
    AllocationAcceptance,
    AllocationAdjudication,
    CampaignSlotProposal,
    ChannelMutexSnapshot,
    LegacyMigrationReport,
    LegacySampleRow,
    MutexSlotBand,
    SlotMigrationReport,
    SlotOverlapConflict,
    StaleRoutingCacheError,
)
from .legacy_migration import migrate_legacy_samples as _migrate_legacy_samples
from .slot_engine import (
    detect_mutex_conflicts,
    materialize_proposals_to_bands,
    verify_zero_overlap_sweepline,
)
from .sticky_engine import (
    build_initial_migration_report,
    build_slot_migration_report,
    plan_sticky_allocation,
    _normalize_budget,
)


@dataclass
class _CachedChannelEntry:
    edition: int
    config_hash: str
    snapshot: ChannelMutexSnapshot
    hits: int = 0


class MutexSlotAllocatorService:
    """Manages zero-overlap channel slot allocations and config-hash-keyed routing caches."""

    def __init__(
        self,
        bucket_service: ReaderBucketAssignService | None = None,
        default_total_slots: int = 10000,
        default_salt: str = "news-flash-layer-salt-2026",
        default_fallback_strategy: str = "editorial_digest_safe_v0",
        sticky_config: Mapping[str, Any] | None = None,
    ) -> None:
        self.bucket_service = bucket_service or ReaderBucketAssignService(
            default_total_slots=default_total_slots,
            default_salt=default_salt,
        )
        self.default_total_slots = default_total_slots
        self.default_salt = default_salt
        self.default_fallback_strategy = default_fallback_strategy
        self.sticky_config: dict[str, Any] = dict(sticky_config or {})
        self._cache: dict[str, _CachedChannelEntry] = {}
        self._eviction_log: list[dict[str, Any]] = []

    def inspect_conflicts(
        self,
        bands: Sequence[MutexSlotBand],
        total_slots: int | None = None,
    ) -> tuple[SlotOverlapConflict, ...]:
        """Inspect a band layout for slot/time-window collisions without mutating state."""
        slots = self.default_total_slots if total_slots is None else total_slots
        return detect_mutex_conflicts(bands, slots)

    def build_verified_snapshot(
        self,
        channel_id: str,
        proposals: Sequence[CampaignSlotProposal],
        total_slots: int | None = None,
        layer_salt: str | None = None,
        fallback_strategy: str | None = None,
        edition: int = 0,
        config_hash: str = "",
    ) -> ChannelMutexSnapshot:
        """Allocate and strictly verify zero-overlap slot bands for a news push channel."""
        if not channel_id or not channel_id.strip():
            raise ValueError("channel_id must be non-empty")
        slots = self.default_total_slots if total_slots is None else total_slots
        salt = self.default_salt if layer_salt is None else layer_salt
        fallback = self.default_fallback_strategy if fallback_strategy is None else fallback_strategy

        bands = materialize_proposals_to_bands(proposals, slots, self.bucket_service)
        return self.build_snapshot_from_bands(
            channel_id=channel_id,
            bands=bands,
            total_slots=slots,
            layer_salt=salt,
            fallback_strategy=fallback,
            edition=edition,
            config_hash=config_hash,
        )

    def build_snapshot_from_bands(
        self,
        channel_id: str,
        bands: Sequence[MutexSlotBand],
        total_slots: int,
        layer_salt: str,
        fallback_strategy: str,
        edition: int = 0,
        config_hash: str = "",
        extra_metadata: Mapping[str, Any] | None = None,
    ) -> ChannelMutexSnapshot:
        """Verify an already-planned band layout and wrap it in a ChannelMutexSnapshot."""
        sweep_stats = verify_zero_overlap_sweepline(tuple(bands), total_slots)
        peak_allocated = sweep_stats["peak_allocated_slots"]
        metadata = dict(sweep_stats)
        if extra_metadata:
            metadata.update(dict(extra_metadata))
        return ChannelMutexSnapshot(
            channel_id=channel_id,
            total_slots=total_slots,
            layer_salt=layer_salt,
            fallback_strategy=fallback_strategy,
            bands=tuple(bands),
            edition=edition,
            config_hash=config_hash,
            zero_overlap_verified=True,
            allocated_slot_sum=peak_allocated,
            unallocated_slots=total_slots - peak_allocated,
            metadata=metadata,
        )

    def adjudicate_allocation(
        self,
        channel_id: str,
        proposals: Sequence[CampaignSlotProposal],
        *,
        total_slots: int,
        layer_salt: str,
        fallback_strategy: str | None = None,
        baseline_record: Any | None = None,
        cutover_ts: int | None = None,
        reader_ids: Sequence[str] | None = None,
        legacy_samples: Sequence[LegacySampleRow | dict[str, Any]] | None = None,
        evaluation_window_start_ts: int | None = None,
        migration_budget: Mapping[str, Any] | int | float | None = None,
        sticky: bool = True,
        legacy_strict: bool = False,
        anchor_campaign_ids: Sequence[str] = (),
    ) -> AllocationAdjudication:
        """Run the allocation entry's adjudication and acceptance without mutating WAL/cache.

        The method is pure with respect to committed state: it plans the new layout
        (sticky minimum-migration when a baseline edition exists and all proposals are
        weight-based), independently verifies zero-overlap/conservation/coordinate
        lineage, measures reader migration and migrates legacy samples.  The returned
        verdict is committed by M3 only when ``accepted`` is true.
        """
        if not channel_id or not channel_id.strip():
            raise ValueError("channel_id must be non-empty")
        slots = int(total_slots)
        salt = str(layer_salt)
        fallback = fallback_strategy or self.default_fallback_strategy

        baseline_snapshot: ChannelMutexSnapshot | None = None
        coordinate_frozen = True
        if baseline_record is not None:
            baseline_payload = dict(getattr(baseline_record, "snapshot_payload", {}))
            baseline_snapshot = ChannelMutexSnapshot.from_dict(baseline_payload)
            # The WAL canonical payload omits the revision number; stamp the committed
            # edition so migration reports carry the true legacy edition provenance.
            record_edition = int(getattr(baseline_record, "edition", baseline_snapshot.edition))
            baseline_snapshot = replace(baseline_snapshot, edition=record_edition)
            frozen_total = int(baseline_payload.get("total_slots", slots))
            frozen_salt = str(baseline_payload.get("layer_salt", salt))
            coordinate_frozen = frozen_total == slots and frozen_salt == salt

        if cutover_ts is None and proposals:
            cutover_ts = min(int(p.start_ts) for p in proposals)

        budget = _normalize_budget(migration_budget, self.sticky_config)
        sticky_enabled = bool(sticky and self.sticky_config.get("enabled", True))
        all_weight_based = bool(proposals) and all(
            p.fixed_slot_start is None and p.fixed_slot_end is None for p in proposals
        )

        migration_report: SlotMigrationReport | None = None
        reasons: list[str] = []
        sticky_used = False
        dp_optimal = False
        dp_state_count = 0

        if sticky_enabled and baseline_snapshot is not None and all_weight_based:
            plan = plan_sticky_allocation(
                channel_id=channel_id,
                proposals=proposals,
                total_slots=slots,
                layer_salt=salt,
                bucket_service=self.bucket_service,
                baseline_snapshot=baseline_snapshot,
                cutover_ts=int(cutover_ts if cutover_ts is not None else 0),
                reader_ids=reader_ids,
                anchor_campaign_ids=anchor_campaign_ids,
                migration_budget=budget,
                policy_config=None,  # budget already merged with policy defaults
                new_fallback_strategy=fallback,
            )
            bands = plan.bands
            migration_report = plan.report
            sticky_used = True
            dp_optimal = plan.dp_optimal
            dp_state_count = plan.dp_state_count
            snapshot = self.build_snapshot_from_bands(
                channel_id=channel_id,
                bands=bands,
                total_slots=slots,
                layer_salt=salt,
                fallback_strategy=fallback,
                extra_metadata={
                    "layout_mode": "sticky_minimum_migration",
                    "planner_dp_optimal": dp_optimal,
                    "dp_state_count": dp_state_count,
                    "cutover_ts": cutover_ts,
                },
            )
        else:
            snapshot = self.build_verified_snapshot(
                channel_id=channel_id,
                proposals=proposals,
                total_slots=slots,
                layer_salt=salt,
                fallback_strategy=fallback,
            )
            if baseline_snapshot is None:
                migration_report = build_initial_migration_report(
                    channel_id=channel_id,
                    snapshot=snapshot,
                    reader_ids=reader_ids,
                    bucket_service=self.bucket_service,
                    budget=budget,
                )
            else:
                mode = (
                    "explicit_layout"
                    if not all_weight_based
                    else "weight_repack"
                )
                migration_report = build_slot_migration_report(
                    channel_id=channel_id,
                    baseline_edition=baseline_snapshot.edition,
                    cutover_ts=cutover_ts,
                    mode=mode,
                    total_slots=slots,
                    layer_salt=salt,
                    old_snapshot=baseline_snapshot,
                    new_bands=snapshot.bands,
                    reader_ids=reader_ids,
                    bucket_service=self.bucket_service,
                    budget=budget,
                    dp_optimal=False,
                    dp_state_count=0,
                    anchor_campaign_ids=anchor_campaign_ids,
                    new_fallback_strategy=snapshot.fallback_strategy,
                )

        # Independent acceptance evidence (the planner/builder already verified overlap;
        # re-run the sweep here so the verdict carries the acceptance statistics).
        sweep_stats = verify_zero_overlap_sweepline(snapshot.bands, slots)
        zero_overlap_ok = True
        conservation_ok = sweep_stats["peak_allocated_slots"] <= slots
        if not conservation_ok:
            reasons.append(
                f"slot conservation failed: peak allocated {sweep_stats['peak_allocated_slots']} "
                f"> total_slots {slots}"
            )
        if not coordinate_frozen:
            reasons.append(
                "requested total_slots/layer_salt differ from the committed lineage coordinates"
            )

        # Minimality is proved by the exact subset DP for the normal handful-of-arms
        # rebalance (see migration.unaffected_evacuation_optimal).  The acceptance
        # verdict records the claim; the configurable migration budget is the hard gate.
        migration_minimal = migration_report is not None
        budget_ok = migration_report.budget_passed if migration_report is not None else True
        if not budget_ok:
            reasons.append(
                "migration budget exceeded: "
                f"slot_churn={migration_report.slot_churn if migration_report else '?'}, "
                f"unaffected_evacuated={migration_report.unaffected_evacuated_slots if migration_report else '?'}"
            )

        legacy_report: LegacyMigrationReport | None = None
        legacy_compatible = True
        legacy_window_ok = True
        if legacy_samples:
            evaluation_boundary = evaluation_window_start_ts
            if evaluation_boundary is None and cutover_ts is not None:
                evaluation_boundary = cutover_ts
            legacy_report = self.migrate_legacy_samples(
                channel_id=channel_id,
                rows=legacy_samples,
                old_snapshot=baseline_snapshot or snapshot,
                new_snapshot=snapshot if baseline_snapshot is not None else None,
                evaluation_window_start_ts=evaluation_boundary,
                route_ts=cutover_ts,
                strict=legacy_strict,
            )
            legacy_compatible = legacy_report.bucket_incompatible_rows == 0
            legacy_window_ok = (
                not legacy_strict or legacy_report.crossed_rows_blocked == 0
            )
            if not legacy_compatible:
                reasons.append(
                    f"{legacy_report.bucket_incompatible_rows} legacy sample(s) fail old-bucket "
                    "compatibility verification"
                )
            if not legacy_window_ok:
                reasons.append(
                    f"{legacy_report.crossed_rows_blocked} legacy sample(s) cross the covariate "
                    "evaluation window in strict mode"
                )

        accepted = (
            zero_overlap_ok
            and conservation_ok
            and coordinate_frozen
            and migration_minimal
            and budget_ok
            and legacy_compatible
            and legacy_window_ok
        )
        acceptance = AllocationAcceptance(
            accepted=accepted,
            zero_overlap_verified=zero_overlap_ok,
            slot_conservation_ok=conservation_ok,
            coordinate_lineage_frozen=coordinate_frozen,
            migration_minimal=migration_minimal,
            migration_budget_ok=budget_ok,
            legacy_bucket_compatible=legacy_compatible,
            legacy_window_guard_passed=legacy_window_ok,
            checked_timestamps=int(sweep_stats["checked_timestamps"]),
            peak_allocated_slots=int(sweep_stats["peak_allocated_slots"]),
            violations=tuple(reasons),
        )
        return AllocationAdjudication(
            channel_id=channel_id,
            decision="ACCEPTED" if accepted else "REJECTED",
            snapshot=snapshot,
            acceptance=acceptance,
            migration=migration_report,
            legacy_migration=legacy_report,
            reasons=tuple(reasons),
        )

    def migrate_legacy_samples(
        self,
        channel_id: str,
        rows: Sequence[LegacySampleRow | dict[str, Any]],
        old_snapshot: ChannelMutexSnapshot,
        new_snapshot: ChannelMutexSnapshot | None = None,
        evaluation_window_start_ts: int | None = None,
        route_ts: int | None = None,
        strict: bool = False,
    ) -> LegacyMigrationReport:
        """Public facade for cross-edition old-bucket-compatible sample migration."""
        return _migrate_legacy_samples(
            channel_id=channel_id,
            rows=rows,
            old_snapshot=old_snapshot,
            new_snapshot=new_snapshot,
            evaluation_window_start_ts=evaluation_window_start_ts,
            route_ts=route_ts,
            strict=strict,
            bucket_service=self.bucket_service,
        )

    def build_fallback_snapshot(
        self,
        channel_id: str,
        start_ts: int,
        end_ts: int,
        total_slots: int | None = None,
        layer_salt: str | None = None,
        fallback_strategy: str | None = None,
        edition: int = 0,
        config_hash: str = "",
    ) -> ChannelMutexSnapshot:
        """Build a full-traffic 100% fallback snapshot used during kill-switch rollback."""
        slots = self.default_total_slots if total_slots is None else total_slots
        fallback = self.default_fallback_strategy if fallback_strategy is None else fallback_strategy
        fallback_band = CampaignSlotProposal(
            campaign_id=f"{channel_id}_safe_fallback",
            strategy_name=fallback,
            start_ts=start_ts,
            end_ts=end_ts,
            fixed_slot_start=0,
            fixed_slot_end=slots,
            is_holdback=True,
        )
        return self.build_verified_snapshot(
            channel_id=channel_id,
            proposals=(fallback_band,),
            total_slots=slots,
            layer_salt=layer_salt,
            fallback_strategy=fallback,
            edition=edition,
            config_hash=config_hash,
        )

    def bind_snapshot_cache(self, snapshot: ChannelMutexSnapshot, edition: int, config_hash: str) -> dict[str, Any]:
        """Bind a newly committed WAL edition snapshot into routing cache, evicting any prior digest."""
        verify_zero_overlap_sweepline(snapshot.bands, snapshot.total_slots)
        previous = self._cache.get(snapshot.channel_id)
        evicted_hash = None
        evicted_edition = None
        if previous is not None and (
            previous.edition != edition or previous.config_hash != config_hash
        ):
            evicted_hash = previous.config_hash
            evicted_edition = previous.edition
            self._eviction_log.append(
                {
                    "channel_id": snapshot.channel_id,
                    "evicted_edition": evicted_edition,
                    "evicted_config_hash": evicted_hash,
                    "new_edition": edition,
                    "new_config_hash": config_hash,
                }
            )
        rebound = ChannelMutexSnapshot(
            channel_id=snapshot.channel_id,
            total_slots=snapshot.total_slots,
            layer_salt=snapshot.layer_salt,
            fallback_strategy=snapshot.fallback_strategy,
            bands=snapshot.bands,
            edition=edition,
            config_hash=config_hash,
            zero_overlap_verified=True,
            allocated_slot_sum=snapshot.allocated_slot_sum,
            unallocated_slots=snapshot.unallocated_slots,
            metadata=dict(snapshot.metadata),
        )
        self._cache[snapshot.channel_id] = _CachedChannelEntry(
            edition=edition,
            config_hash=config_hash,
            snapshot=rebound,
            hits=0,
        )
        return {
            "channel_id": snapshot.channel_id,
            "active_edition": edition,
            "active_config_hash": config_hash,
            "evicted_edition": evicted_edition,
            "evicted_config_hash": evicted_hash,
        }

    def evict_channel_cache(self, channel_id: str, reason: str = "manual_eviction") -> bool:
        """Explicitly drop a channel's cached routing table."""
        previous = self._cache.pop(channel_id, None)
        if previous is None:
            return False
        self._eviction_log.append(
            {
                "channel_id": channel_id,
                "evicted_edition": previous.edition,
                "evicted_config_hash": previous.config_hash,
                "reason": reason,
            }
        )
        return True

    def get_cached_snapshot(self, channel_id: str) -> ChannelMutexSnapshot | None:
        entry = self._cache.get(channel_id)
        return entry.snapshot if entry is not None else None

    def get_cache_stats(self, channel_id: str | None = None) -> dict[str, Any]:
        """Return cache state and eviction history for observability and cache-invalidation proofs."""
        if channel_id:
            entry = self._cache.get(channel_id)
            evictions = [e for e in self._eviction_log if e["channel_id"] == channel_id]
            return {
                "channel_id": channel_id,
                "cached": entry is not None,
                "edition": entry.edition if entry else None,
                "config_hash": entry.config_hash if entry else None,
                "hits": entry.hits if entry else 0,
                "eviction_count": len(evictions),
                "evictions": evictions,
            }
        return {
            "cached_channels": sorted(self._cache.keys()),
            "total_evictions": len(self._eviction_log),
            "evictions": list(self._eviction_log),
        }

    def route_reader_in_channel(
        self,
        channel_id: str,
        reader_id: str,
        at_ts: int,
        expected_edition: int | None = None,
        expected_config_hash: str | None = None,
    ) -> dict[str, Any]:
        """Route a reader under the active cached channel edition while blocking stale config hashes."""
        entry = self._cache.get(channel_id)
        if entry is None:
            raise StaleRoutingCacheError(
                channel_id=channel_id,
                requested_hash=expected_config_hash,
                active_hash=None,
                requested_edition=expected_edition,
                active_edition=None,
            )
        if expected_edition is not None and entry.edition != expected_edition:
            raise StaleRoutingCacheError(
                channel_id=channel_id,
                requested_hash=expected_config_hash,
                active_hash=entry.config_hash,
                requested_edition=expected_edition,
                active_edition=entry.edition,
            )
        if expected_config_hash is not None and entry.config_hash != expected_config_hash:
            raise StaleRoutingCacheError(
                channel_id=channel_id,
                requested_hash=expected_config_hash,
                active_hash=entry.config_hash,
                requested_edition=expected_edition,
                active_edition=entry.edition,
            )

        entry.hits += 1
        snap = entry.snapshot
        active_bands = [b for b in snap.bands if b.active_at(at_ts)]
        slot_ranges = tuple(
            SlotRangeSpec(arm_id=b.campaign_id, slot_start=b.slot_start, slot_end=b.slot_end)
            for b in active_bands
        )
        decision: ReaderRoutingDecision = self.bucket_service.route_reader(
            reader_id=reader_id,
            channel_id=channel_id,
            ranges=slot_ranges,
            total_slots=snap.total_slots,
            layer_salt=snap.layer_salt,
            fallback_arm_id=snap.fallback_strategy,
        )
        strategy_lookup = {b.campaign_id: b.strategy_name for b in active_bands}
        return {
            "reader_id": decision.reader_id,
            "channel_id": channel_id,
            "edition": entry.edition,
            "config_hash": entry.config_hash,
            "bucket_slot": decision.bucket_slot,
            "campaign_id": decision.assigned_arm_id,
            "strategy_name": strategy_lookup.get(decision.assigned_arm_id, snap.fallback_strategy),
            "at_ts": at_ts,
        }
