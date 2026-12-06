"""Cross-edition legacy sample migration with old-bucket compatibility and anti-crossing.

When a running channel advances to a new edition (mid-run rebalance), samples
collected under the previous edition must keep their historical arm attribution:
they are replayed through the OLD ``(total_slots, layer_salt)`` coordinates and the
OLD band layout, so the deterministic hash bucket reproduces the old bucket exactly
("兼容旧桶").  Rows whose covariate window closes after the new covariate evaluation
boundary (or after their outcome window starts) are quarantined; in strict mode the
whole switch adjudication is rejected so the old bucketing stays in force.
"""

from __future__ import annotations

from typing import Sequence

from news_ab_sentinel.reader_bucket_assign.contracts import SlotRangeSpec
from news_ab_sentinel.reader_bucket_assign.service import ReaderBucketAssignService

from .contracts import (
    LegacyMigrationReport,
    LegacySampleRow,
    LegacyCovariateCrossingError,
    MigratedLegacySample,
    ChannelMutexSnapshot,
)
from .sticky_engine import active_bands_at


def _normalize_rows(rows: Sequence[LegacySampleRow | dict]) -> list[LegacySampleRow]:
    normalized: list[LegacySampleRow] = []
    for row in rows:
        if isinstance(row, LegacySampleRow):
            normalized.append(row)
        elif isinstance(row, dict):
            normalized.append(LegacySampleRow.from_dict(row))
        else:  # pragma: no cover - defensive
            raise TypeError(f"Unsupported legacy sample row type: {type(row).__name__}")
    return normalized


def migrate_legacy_samples(
    *,
    channel_id: str,
    rows: Sequence[LegacySampleRow | dict],
    old_snapshot: ChannelMutexSnapshot,
    new_snapshot: ChannelMutexSnapshot | None = None,
    evaluation_window_start_ts: int | None = None,
    route_ts: int | None = None,
    strict: bool = False,
    bucket_service: ReaderBucketAssignService | None = None,
) -> LegacyMigrationReport:
    """Re-attribute old-edition samples via the old buckets and guard covariate windows."""
    sample_rows = _normalize_rows(rows)
    bucket = bucket_service or ReaderBucketAssignService(
        default_total_slots=old_snapshot.total_slots,
        default_salt=old_snapshot.layer_salt,
    )

    if route_ts is None:
        starts = [b.start_ts for b in old_snapshot.bands]
        route_ts = min(starts) if starts else 0

    old_active = active_bands_at(old_snapshot.bands, route_ts)
    old_ranges = tuple(
        SlotRangeSpec(arm_id=b.campaign_id, slot_start=b.slot_start, slot_end=b.slot_end)
        for b in old_active
    )
    strategy_by_campaign = {b.campaign_id: b.strategy_name for b in old_active}

    new_ranges: tuple[SlotRangeSpec, ...] = ()
    new_active: list = []
    if new_snapshot is not None:
        new_active = active_bands_at(new_snapshot.bands, route_ts)
        new_ranges = tuple(
            SlotRangeSpec(arm_id=b.campaign_id, slot_start=b.slot_start, slot_end=b.slot_end)
            for b in new_active
        )

    migrated_rows: list[MigratedLegacySample] = []
    crossed_ids: list[str] = []
    incompatible_ids: list[str] = []
    compatible_count = 0

    for row in sample_rows:
        old_decision = bucket.route_reader(
            reader_id=row.reader_id,
            channel_id=channel_id,
            ranges=old_ranges,
            total_slots=old_snapshot.total_slots,
            layer_salt=old_snapshot.layer_salt,
            fallback_arm_id=old_snapshot.fallback_strategy,
        )
        legacy_slot = old_decision.bucket_slot
        legacy_campaign = old_decision.assigned_arm_id
        legacy_strategy = strategy_by_campaign.get(
            legacy_campaign, old_snapshot.fallback_strategy
        )

        recorded_match: bool | None = None
        compatible = True
        if row.recorded_bucket_slot is not None:
            recorded_match = row.recorded_bucket_slot == legacy_slot
            if not recorded_match:
                compatible = False
        if row.recorded_campaign_id is not None:
            campaign_match = row.recorded_campaign_id == legacy_campaign
            recorded_match = campaign_match if recorded_match is None else (
                recorded_match and campaign_match
            )
            if not campaign_match:
                compatible = False
        if compatible:
            compatible_count += 1
        else:
            incompatible_ids.append(row.reader_id)

        crossing_reason: str | None = None
        if (
            evaluation_window_start_ts is not None
            and row.covariate_window_end_ts > evaluation_window_start_ts
        ):
            crossing_reason = (
                f"covariate_window_end_ts={row.covariate_window_end_ts} crosses "
                f"evaluation_window_start_ts={evaluation_window_start_ts}"
            )
        elif row.covariate_window_end_ts > row.outcome_window_start_ts:
            crossing_reason = (
                f"covariate_window_end_ts={row.covariate_window_end_ts} crosses "
                f"outcome_window_start_ts={row.outcome_window_start_ts}"
            )
        crosses = crossing_reason is not None
        if crosses:
            crossed_ids.append(row.reader_id)

        new_campaign_id: str | None = None
        if new_snapshot is not None:
            new_decision = bucket.route_reader(
                reader_id=row.reader_id,
                channel_id=channel_id,
                ranges=new_ranges,
                total_slots=new_snapshot.total_slots,
                layer_salt=new_snapshot.layer_salt,
                fallback_arm_id=new_snapshot.fallback_strategy,
            )
            new_campaign_id = new_decision.assigned_arm_id

        migrated_rows.append(
            MigratedLegacySample(
                reader_id=row.reader_id,
                legacy_edition=old_snapshot.edition or None,
                legacy_bucket_slot=legacy_slot,
                legacy_campaign_id=legacy_campaign,
                legacy_strategy_name=legacy_strategy,
                bucket_compatible=compatible,
                recorded_match=recorded_match,
                covariate_window_end_ts=row.covariate_window_end_ts,
                outcome_window_start_ts=row.outcome_window_start_ts,
                crosses_evaluation_window=crosses,
                crossing_reason=crossing_reason,
                new_layout_campaign_id=new_campaign_id,
            )
        )

    clean_count = sum(
        1 for row in migrated_rows if not row.crosses_evaluation_window and row.bucket_compatible
    )
    report = LegacyMigrationReport(
        channel_id=channel_id,
        baseline_edition=old_snapshot.edition or None,
        baseline_layer_salt=old_snapshot.layer_salt,
        baseline_total_slots=old_snapshot.total_slots,
        evaluation_window_start_ts=evaluation_window_start_ts,
        route_ts=route_ts,
        strict=strict,
        total_rows=len(sample_rows),
        bucket_compatible_rows=compatible_count,
        bucket_incompatible_rows=len(incompatible_ids),
        crossed_rows_blocked=len(crossed_ids),
        clean_migrated_rows=clean_count,
        rows=tuple(migrated_rows),
        crossed_reader_ids=tuple(crossed_ids),
        incompatible_reader_ids=tuple(incompatible_ids),
        passed=len(incompatible_ids) == 0 and (not strict or len(crossed_ids) == 0),
    )
    if strict and crossed_ids:
        raise LegacyCovariateCrossingError(report)
    return report
