"""Sticky minimum-migration re-layout engine for mid-run weight/scale adjustments.

The ordinary weight packer re-tiles the slot line in sorted campaign order, so a
weight change of one scaling campaign can shift every later segment ("槽段顺移")
and reshuffle a large fraction of deterministic reader buckets.

This engine keeps the channel coordinates (``total_slots`` / ``layer_salt``) frozen
and solves the contiguous tiling problem as an exact subset dynamic program.  Its
lexicographic objective is:

1. minimize the number of slots evacuated from the original segments of campaigns
   whose traffic size is unchanged (the "uninvolved activities" the requirement
   protects);
2. minimize total slot-label churn against the committed baseline layout;
3. minimize anchor displacement / moved anchor starts.

Because reader buckets are ``sha256(salt|channel|reader) % total_slots`` and the
coordinates are frozen across editions, slot-label churn is exactly the set of
buckets that may change campaign; an optional reader cohort yields the exact
reader-level migration count.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping, Sequence

from news_ab_sentinel.reader_bucket_assign.contracts import SlotRangeSpec
from news_ab_sentinel.reader_bucket_assign.service import ReaderBucketAssignService

from .contracts import (
    CHANGE_ADDED,
    CHANGE_REMOVED,
    CHANGE_RESIZED,
    CHANGE_STABLE,
    CHANGE_RELOCATED_SAME_SIZE,
    MIGRATION_MODE_INITIAL,
    MIGRATION_MODE_STICKY,
    CampaignMigrationChange,
    CampaignSlotProposal,
    ChannelMutexSnapshot,
    LegacySampleRow,
    ReaderMigrationMeasurement,
    SlotMigrationReport,
    MutexSlotBand,
)
from .slot_engine import verify_zero_overlap_sweepline

# Above this campaign count the exact subset DP is replaced by a deterministic
# old-order-anchored greedy pack (the headline mid-run tuning case has a handful
# of arms).
DP_MAX_CAMPAIGNS = 14


@dataclass(frozen=True)
class StickyPlan:
    """Planned zero-overlap bands plus the proved minimum-migration report."""

    bands: tuple[MutexSlotBand, ...]
    report: SlotMigrationReport
    dp_optimal: bool
    dp_state_count: int


def interval_overlap_len(start_a: int, end_a: int, start_b: int, end_b: int) -> int:
    """Length of the intersection of two half-open intervals."""
    return max(0, min(end_a, end_b) - max(start_a, start_b))


def active_bands_at(bands: Sequence[MutexSlotBand], at_ts: int) -> list[MutexSlotBand]:
    """Return bands whose half-open time window covers ``at_ts``."""
    return [band for band in bands if band.active_at(at_ts)]


def build_owner_labels(bands: Sequence[MutexSlotBand], total_slots: int, at_ts: int) -> list[str]:
    """Map every slot position to the campaign id owning it at ``at_ts`` ('' = unallocated)."""
    labels = [""] * total_slots
    for band in active_bands_at(bands, at_ts):
        lo = max(0, band.slot_start)
        hi = min(total_slots, band.slot_end)
        for slot in range(lo, hi):
            labels[slot] = band.campaign_id
    return labels


def _prefix_label_counts(labels: Sequence[str], campaign_ids: Sequence[str]) -> dict[str, list[int]]:
    """Per-campaign prefix counts ``prefix[cid][s]`` = occurrences in labels[0:s]."""
    prefixes: dict[str, list[int]] = {}
    for cid in campaign_ids:
        counts = [0] * (len(labels) + 1)
        running = 0
        for idx, owner in enumerate(labels):
            if owner == cid:
                running += 1
            counts[idx + 1] = running
        prefixes[cid] = counts
    return prefixes


def _normalize_budget(
    migration_budget: Mapping[str, Any] | int | float | None,
    policy_config: Mapping[str, Any] | None,
) -> dict[str, int | float | None]:
    """Normalize the optional migration acceptance budget from request or policy."""
    cfg: dict[str, Any] = dict(policy_config or {})
    budget: dict[str, Any] = {}
    if isinstance(migration_budget, (int, float)) and not isinstance(migration_budget, bool):
        budget["max_slot_churn"] = int(migration_budget)
    elif isinstance(migration_budget, Mapping):
        budget.update(dict(migration_budget))

    def _pick(request_key: str, policy_key: str) -> int | float | None:
        if request_key in budget and budget[request_key] is not None:
            return budget[request_key]
        if policy_key in cfg and cfg[policy_key] is not None:
            return cfg[policy_key]
        return None

    return {
        "max_slot_churn": _pick("max_slot_churn", "max_slot_churn"),
        "max_slot_churn_ratio": _pick("max_slot_churn_ratio", "max_slot_churn_ratio"),
        "max_unaffected_evacuated": _pick(
            "max_unaffected_evacuated", "max_unaffected_evacuated_slots"
        ),
    }


def _budget_passed(
    churn: int,
    churn_ratio: float,
    unaffected_evacuated: int,
    budget: Mapping[str, int | float | None],
) -> bool:
    max_churn = budget.get("max_slot_churn")
    if max_churn is not None and churn > int(max_churn):
        return False
    max_ratio = budget.get("max_slot_churn_ratio")
    if max_ratio is not None and churn_ratio > float(max_ratio) + 1e-12:
        return False
    max_unaff = budget.get("max_unaffected_evacuated")
    if max_unaff is not None and unaffected_evacuated > int(max_unaff):
        return False
    return True


def plan_minimum_migration_tiling(
    campaign_ids: Sequence[str],
    sizes: Mapping[str, int],
    old_intervals: Mapping[str, MutexSlotBand],
    owner_labels: Sequence[str],
    total_slots: int,
    anchor_campaign_ids: Sequence[str] = (),
) -> tuple[tuple[tuple[str, int, int], ...], bool, int]:
    """Find the contiguous order/placement minimizing protected-segment evacuation.

    Returns ``(placements, dp_optimal, state_count)`` where each placement is
    ``(campaign_id, slot_start, slot_end)`` packed from slot 0.
    """
    ids = [cid for cid in campaign_ids if int(sizes.get(cid, 0)) > 0]
    anchor_set = set(anchor_campaign_ids)
    k = len(ids)
    if k == 0:
        return (), True, 1

    def is_unaffected(cid: str, size: int) -> bool:
        old = old_intervals.get(cid)
        if cid in anchor_set:
            return True
        return old is not None and old.slot_count == size

    prefixes = _prefix_label_counts(owner_labels, list(set(ids) | set(old_intervals.keys())))

    def old_label_count(cid: str, start: int, end: int) -> int:
        prefix = prefixes.get(cid)
        if prefix is None:
            return 0
        return prefix[min(end, total_slots)] - prefix[min(start, total_slots)]

    if k > DP_MAX_CAMPAIGNS:
        # Deterministic sticky greedy: preserve baseline order of surviving campaigns,
        # append genuinely new campaigns in sorted id order, then pack contiguously.
        old_order = {
            band.campaign_id: idx
            for idx, band in enumerate(
                sorted(old_intervals.values(), key=lambda b: (b.slot_start, b.campaign_id))
            )
        }
        ordered = sorted(
            ids,
            key=lambda cid: (0, old_order[cid]) if cid in old_order else (1, cid),
        )
        placements: list[tuple[str, int, int]] = []
        cursor = 0
        for cid in ordered:
            size = int(sizes[cid])
            placements.append((cid, cursor, cursor + size))
            cursor += size
        return tuple(placements), False, 0

    size_list = [int(sizes[cid]) for cid in ids]
    size_by_mask: dict[int, int] = {0: 0}
    for mask in range(1, 1 << k):
        lsb = mask & -mask
        idx = lsb.bit_length() - 1
        size_by_mask[mask] = size_by_mask[mask ^ lsb] + size_list[idx]

    # Best-state DP.  Cost tuple is lexicographic:
    # (unaffected evacuation, interval churn, anchor displacement, moved anchor flag).
    zero_cost = (0, 0, 0, 0)
    best_cost: dict[int, tuple[int, int, int, int]] = {0: zero_cost}
    best_prev: dict[int, int] = {0: -1}
    best_last: dict[int, int] = {}

    for mask in range(1 << k):
        base_cost = best_cost.get(mask)
        if base_cost is None:
            continue
        start_pos = size_by_mask[mask]
        for idx, cid in enumerate(ids):
            bit = 1 << idx
            if mask & bit:
                continue
            size = size_list[idx]
            end_pos = start_pos + size
            old = old_intervals.get(cid)
            unaff_evac = 0
            if is_unaffected(cid, size) and old is not None:
                overlap = interval_overlap_len(
                    old.slot_start, old.slot_end, start_pos, end_pos
                )
                unaff_evac = old.slot_count - overlap
            interval_churn = size - old_label_count(cid, start_pos, end_pos)
            anchor_displace = abs(start_pos - old.slot_start) if old is not None else 0
            moved_flag = 1 if (old is not None and start_pos != old.slot_start) else 0
            step_cost = (unaff_evac, interval_churn, anchor_displace, moved_flag)
            cand_cost = tuple(base_cost[j] + step_cost[j] for j in range(4))
            new_mask = mask | bit
            current = best_cost.get(new_mask)
            if current is None or cand_cost < current:
                best_cost[new_mask] = cand_cost
                best_prev[new_mask] = mask
                best_last[new_mask] = idx

    full_mask = (1 << k) - 1
    if full_mask not in best_cost:  # pragma: no cover - defensive
        raise RuntimeError("Sticky tiling DP failed to find a placement")

    order_idx: list[int] = []
    cursor_mask = full_mask
    while cursor_mask != 0:
        idx = best_last[cursor_mask]
        order_idx.append(idx)
        cursor_mask = best_prev[cursor_mask]
    order_idx.reverse()

    placements = []
    cursor = 0
    for idx in order_idx:
        cid = ids[idx]
        size = size_list[idx]
        placements.append((cid, cursor, cursor + size))
        cursor += size
    return tuple(placements), True, 1 << k


def measure_reader_migration(
    channel_id: str,
    reader_ids: Sequence[str],
    bucket_service: ReaderBucketAssignService,
    old_bands: Sequence[MutexSlotBand],
    old_total_slots: int,
    old_salt: str,
    old_fallback: str,
    new_bands: Sequence[MutexSlotBand],
    new_total_slots: int,
    new_salt: str,
    new_fallback: str,
    at_ts: int,
) -> ReaderMigrationMeasurement:
    """Route the same cohort under old and new layouts; coordinates are normally identical."""
    old_ranges = tuple(
        SlotRangeSpec(arm_id=b.campaign_id, slot_start=b.slot_start, slot_end=b.slot_end)
        for b in active_bands_at(old_bands, at_ts)
    )
    new_ranges = tuple(
        SlotRangeSpec(arm_id=b.campaign_id, slot_start=b.slot_start, slot_end=b.slot_end)
        for b in active_bands_at(new_bands, at_ts)
    )
    migrated_by_old: dict[str, int] = {}
    changed_ids: list[str] = []
    migrated = 0
    for reader_id in reader_ids:
        old_decision = bucket_service.route_reader(
            reader_id=reader_id,
            channel_id=channel_id,
            ranges=old_ranges,
            total_slots=old_total_slots,
            layer_salt=old_salt,
            fallback_arm_id=old_fallback,
        )
        new_decision = bucket_service.route_reader(
            reader_id=reader_id,
            channel_id=channel_id,
            ranges=new_ranges,
            total_slots=new_total_slots,
            layer_salt=new_salt,
            fallback_arm_id=new_fallback,
        )
        if old_decision.assigned_arm_id != new_decision.assigned_arm_id:
            migrated += 1
            old_arm = old_decision.assigned_arm_id
            migrated_by_old[old_arm] = migrated_by_old.get(old_arm, 0) + 1
            changed_ids.append(reader_id)
    total = len(reader_ids)
    return ReaderMigrationMeasurement(
        evaluated_reader_count=total,
        migrated_reader_count=migrated,
        unchanged_reader_count=total - migrated,
        migrated_by_old_campaign=migrated_by_old,
        changed_reader_ids=tuple(changed_ids),
    )


def build_slot_migration_report(
    *,
    channel_id: str,
    baseline_edition: int | None,
    cutover_ts: int | None,
    mode: str,
    total_slots: int,
    layer_salt: str,
    old_snapshot: ChannelMutexSnapshot | None,
    new_bands: Sequence[MutexSlotBand],
    reader_ids: Sequence[str] | None,
    bucket_service: ReaderBucketAssignService,
    budget: Mapping[str, int | float | None],
    dp_optimal: bool,
    dp_state_count: int,
    anchor_campaign_ids: Sequence[str] = (),
    new_fallback_strategy: str = "",
) -> SlotMigrationReport:
    """Compare committed baseline bands with planned bands and build the migration proof."""
    at_ts = cutover_ts if cutover_ts is not None else 0
    old_bands = tuple(old_snapshot.bands) if old_snapshot is not None else ()
    old_active = active_bands_at(old_bands, at_ts) if old_snapshot is not None else ()
    new_active = active_bands_at(new_bands, at_ts)
    old_labels = build_owner_labels(old_active, total_slots, at_ts)
    new_labels = build_owner_labels(new_active, total_slots, at_ts)
    churn = sum(1 for slot in range(total_slots) if old_labels[slot] != new_labels[slot])
    churn_ratio = churn / float(total_slots) if total_slots > 0 else 0.0

    old_by_id = {b.campaign_id: b for b in old_active}
    new_by_id = {b.campaign_id: b for b in new_active}
    anchor_set = set(anchor_campaign_ids)
    changes: list[CampaignMigrationChange] = []
    stable_ids: list[str] = []
    unaffected_ids: list[str] = []
    unaffected_evacuated = 0
    unaffected_optimal = bool(dp_optimal) and mode == MIGRATION_MODE_STICKY

    for cid in sorted(set(old_by_id) | set(new_by_id)):
        old_band = old_by_id.get(cid)
        new_band = new_by_id.get(cid)
        if old_band is not None and new_band is not None:
            retained = interval_overlap_len(
                old_band.slot_start, old_band.slot_end, new_band.slot_start, new_band.slot_end
            )
            evacuated = old_band.slot_count - retained
            identical = (
                old_band.slot_start == new_band.slot_start
                and old_band.slot_end == new_band.slot_end
            )
            if identical:
                kind = CHANGE_STABLE
                stable_ids.append(cid)
            elif old_band.slot_count == new_band.slot_count:
                kind = CHANGE_RELOCATED_SAME_SIZE
            else:
                kind = CHANGE_RESIZED
            is_unaffected = (
                kind in (CHANGE_STABLE, CHANGE_RELOCATED_SAME_SIZE) or cid in anchor_set
            )
            if is_unaffected:
                unaffected_ids.append(cid)
                unaffected_evacuated += evacuated
            changes.append(
                CampaignMigrationChange(
                    campaign_id=cid,
                    change_kind=kind,
                    old_slot_start=old_band.slot_start,
                    old_slot_end=old_band.slot_end,
                    new_slot_start=new_band.slot_start,
                    new_slot_end=new_band.slot_end,
                    old_slot_count=old_band.slot_count,
                    new_slot_count=new_band.slot_count,
                    retained_slots=retained,
                    evacuated_slots=evacuated,
                )
            )
        elif old_band is not None:
            unaffected_ids.append(cid)
            unaffected_evacuated += old_band.slot_count
            changes.append(
                CampaignMigrationChange(
                    campaign_id=cid,
                    change_kind=CHANGE_REMOVED,
                    old_slot_start=old_band.slot_start,
                    old_slot_end=old_band.slot_end,
                    new_slot_start=None,
                    new_slot_end=None,
                    old_slot_count=old_band.slot_count,
                    new_slot_count=0,
                    retained_slots=0,
                    evacuated_slots=old_band.slot_count,
                )
            )
        else:
            changes.append(
                CampaignMigrationChange(
                    campaign_id=cid,
                    change_kind=CHANGE_ADDED,
                    old_slot_start=None,
                    old_slot_end=None,
                    new_slot_start=new_band.slot_start,  # type: ignore[union-attr]
                    new_slot_end=new_band.slot_end,  # type: ignore[union-attr]
                    old_slot_count=0,
                    new_slot_count=new_band.slot_count,  # type: ignore[union-attr]
                    retained_slots=0,
                    evacuated_slots=0,
                )
            )

    reader_measurement: ReaderMigrationMeasurement | None = None
    if reader_ids:
        reader_measurement = measure_reader_migration(
            channel_id=channel_id,
            reader_ids=tuple(reader_ids),
            bucket_service=bucket_service,
            old_bands=old_bands,
            old_total_slots=int(old_snapshot.total_slots if old_snapshot else total_slots),
            old_salt=str(old_snapshot.layer_salt if old_snapshot else layer_salt),
            old_fallback=str(
                old_snapshot.fallback_strategy if old_snapshot else ""
            ),
            new_bands=new_bands,
            new_total_slots=total_slots,
            new_salt=layer_salt,
            new_fallback=new_fallback_strategy,
            at_ts=at_ts,
        )

    budget_passed = _budget_passed(churn, churn_ratio, unaffected_evacuated, budget)
    return SlotMigrationReport(
        channel_id=channel_id,
        baseline_edition=old_snapshot.edition if old_snapshot is not None else None,
        cutover_ts=cutover_ts,
        mode=mode,
        total_slots=total_slots,
        layer_salt=layer_salt,
        changes=tuple(changes),
        stable_campaign_ids=tuple(sorted(stable_ids)),
        unaffected_campaign_ids=tuple(sorted(unaffected_ids)),
        slot_churn=churn,
        slot_churn_ratio=churn_ratio,
        unaffected_evacuated_slots=unaffected_evacuated,
        unaffected_evacuation_optimal=unaffected_optimal,
        planner_dp_optimal=dp_optimal,
        dp_state_count=dp_state_count,
        reader_migration=reader_measurement,
        budget_max_slot_churn=budget.get("max_slot_churn"),
        budget_max_slot_churn_ratio=budget.get("max_slot_churn_ratio"),
        budget_max_unaffected_evacuated=budget.get("max_unaffected_evacuated"),
        budget_passed=budget_passed,
    )


def build_initial_migration_report(
    *,
    channel_id: str,
    snapshot: ChannelMutexSnapshot,
    reader_ids: Sequence[str] | None,
    bucket_service: ReaderBucketAssignService,
    budget: Mapping[str, int | float | None],
) -> SlotMigrationReport:
    """Build the zero-migration report for a channel's very first committed edition."""
    changes = tuple(
        CampaignMigrationChange(
            campaign_id=b.campaign_id,
            change_kind=CHANGE_ADDED,
            old_slot_start=None,
            old_slot_end=None,
            new_slot_start=b.slot_start,
            new_slot_end=b.slot_end,
            old_slot_count=0,
            new_slot_count=b.slot_count,
            retained_slots=0,
            evacuated_slots=0,
        )
        for b in sorted(snapshot.bands, key=lambda b: (b.slot_start, b.campaign_id))
    )
    reader_measurement = None
    if reader_ids:
        # No previous edition exists: every evaluated reader is unchanged from "no layout".
        reader_measurement = ReaderMigrationMeasurement(
            evaluated_reader_count=len(tuple(reader_ids)),
            migrated_reader_count=0,
            unchanged_reader_count=len(tuple(reader_ids)),
            migrated_by_old_campaign={},
        )
    return SlotMigrationReport(
        channel_id=channel_id,
        baseline_edition=0,
        cutover_ts=None,
        mode=MIGRATION_MODE_INITIAL,
        total_slots=snapshot.total_slots,
        layer_salt=snapshot.layer_salt,
        changes=changes,
        stable_campaign_ids=(),
        unaffected_campaign_ids=(),
        slot_churn=0,
        slot_churn_ratio=0.0,
        unaffected_evacuated_slots=0,
        unaffected_evacuation_optimal=True,
        planner_dp_optimal=True,
        dp_state_count=0,
        reader_migration=reader_measurement,
        budget_max_slot_churn=budget.get("max_slot_churn"),
        budget_max_slot_churn_ratio=budget.get("max_slot_churn_ratio"),
        budget_max_unaffected_evacuated=budget.get("max_unaffected_evacuated"),
        budget_passed=_budget_passed(0, 0.0, 0, budget),
    )


def plan_sticky_allocation(
    *,
    channel_id: str,
    proposals: Sequence[CampaignSlotProposal],
    total_slots: int,
    layer_salt: str,
    bucket_service: ReaderBucketAssignService,
    baseline_snapshot: ChannelMutexSnapshot,
    cutover_ts: int,
    reader_ids: Sequence[str] | None = None,
    anchor_campaign_ids: Sequence[str] = (),
    migration_budget: Mapping[str, Any] | int | float | None = None,
    policy_config: Mapping[str, Any] | None = None,
    new_fallback_strategy: str = "",
) -> StickyPlan:
    """Allocate weight-based proposals with the exact minimum-migration sticky tiling."""
    if total_slots <= 0:
        raise ValueError("total_slots must be positive")
    if not proposals:
        return StickyPlan(bands=(), report=build_initial_migration_report(
            channel_id=channel_id,
            snapshot=ChannelMutexSnapshot(
                channel_id=channel_id,
                total_slots=total_slots,
                layer_salt=layer_salt,
                fallback_strategy="",
                bands=(),
            ),
            reader_ids=reader_ids,
            bucket_service=bucket_service,
            budget=_normalize_budget(migration_budget, policy_config),
        ), dp_optimal=True, dp_state_count=0)

    weight_map: dict[str, float] = {}
    for prop in proposals:
        if prop.campaign_id in weight_map:
            raise ValueError(f"Duplicate campaign_id in sticky allocation: '{prop.campaign_id}'")
        weight_map[prop.campaign_id] = float(prop.weight)

    quota = bucket_service.apportion_from_mapping(
        weights_by_arm=weight_map,
        total_slots=total_slots,
        start_offset=0,
    )
    sizes = {cid: int(quota.allocated_slots.get(cid, 0)) for cid in weight_map}

    old_active = active_bands_at(baseline_snapshot.bands, cutover_ts)
    old_intervals = {b.campaign_id: b for b in old_active}
    owner_labels = build_owner_labels(old_active, total_slots, cutover_ts)

    placements, dp_optimal, state_count = plan_minimum_migration_tiling(
        campaign_ids=tuple(weight_map.keys()),
        sizes=sizes,
        old_intervals=old_intervals,
        owner_labels=owner_labels,
        total_slots=total_slots,
        anchor_campaign_ids=anchor_campaign_ids,
    )
    prop_by_id = {p.campaign_id: p for p in proposals}
    bands: list[MutexSlotBand] = []
    for cid, start, end in placements:
        prop = prop_by_id[cid]
        bands.append(
            MutexSlotBand(
                campaign_id=cid,
                strategy_name=prop.strategy_name,
                slot_start=start,
                slot_end=end,
                start_ts=prop.start_ts,
                end_ts=prop.end_ts,
                is_holdback=prop.is_holdback,
            )
        )
    ordered_bands = tuple(sorted(bands, key=lambda b: (b.slot_start, b.start_ts, b.campaign_id)))
    verify_zero_overlap_sweepline(ordered_bands, total_slots)

    budget = _normalize_budget(migration_budget, policy_config)
    report = build_slot_migration_report(
        channel_id=channel_id,
        baseline_edition=baseline_snapshot.edition,
        cutover_ts=cutover_ts,
        mode=MIGRATION_MODE_STICKY,
        total_slots=total_slots,
        layer_salt=layer_salt,
        old_snapshot=baseline_snapshot,
        new_bands=ordered_bands,
        reader_ids=reader_ids,
        bucket_service=bucket_service,
        budget=budget,
        dp_optimal=dp_optimal,
        dp_state_count=state_count,
        anchor_campaign_ids=anchor_campaign_ids,
        new_fallback_strategy=new_fallback_strategy,
    )
    return StickyPlan(
        bands=ordered_bands,
        report=report,
        dp_optimal=dp_optimal,
        dp_state_count=state_count,
    )
