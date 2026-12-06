"""Public contracts for M2 mutually exclusive traffic slot allocation."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


class MutexConflictError(ValueError):
    """Raised when push campaigns collide in both active time window and traffic slot range."""

    def __init__(self, message: str, conflicts: tuple["SlotOverlapConflict", ...] = ()) -> None:
        self.conflicts = conflicts
        super().__init__(message)


class StaleRoutingCacheError(RuntimeError):
    """Raised when a routing request references an evicted edition or stale config digest."""

    def __init__(
        self,
        channel_id: str,
        requested_hash: str | None,
        active_hash: str | None,
        requested_edition: int | None = None,
        active_edition: int | None = None,
    ) -> None:
        self.channel_id = channel_id
        self.requested_hash = requested_hash
        self.active_hash = active_hash
        self.requested_edition = requested_edition
        self.active_edition = active_edition
        super().__init__(
            f"Stale routing cache reference for channel '{channel_id}': "
            f"requested edition={requested_edition} hash={requested_hash}, "
            f"active edition={active_edition} hash={active_hash}"
        )


class ChannelCoordinateFrozenError(MutexConflictError):
    """Raised when a running channel edition tries to silently swap total_slots or layer_salt."""

    def __init__(
        self,
        channel_id: str,
        coordinate_field: str,
        expected: Any,
        requested: Any,
    ) -> None:
        self.channel_id = channel_id
        self.coordinate_field = coordinate_field
        self.expected_coordinate = expected
        self.requested_coordinate = requested
        super().__init__(
            f"Channel '{channel_id}' coordinate '{coordinate_field}' is frozen across the running "
            f"edition lineage: committed value={expected!r} (edition baseline), requested={requested!r}. "
            "Mid-run reallocation must keep total_slots and hash salt unchanged; a coordinate change "
            "requires a brand-new channel lineage instead of a running-channel edition switch."
        )


class LegacyCovariateCrossingError(ValueError):
    """Raised in strict migration mode when legacy samples cross the covariate evaluation window."""

    def __init__(self, report: "LegacyMigrationReport") -> None:
        self.report = report
        super().__init__(
            f"Cross-edition legacy migration for channel '{report.channel_id}' blocked in strict mode: "
            f"{report.crossed_rows_blocked} sample row(s) cross evaluation_window_start_ts="
            f"{report.evaluation_window_start_ts}; reader ids={', '.join(report.crossed_reader_ids[:5])}"
        )


class AllocationAdjudicationRejected(ValueError):
    """Raised when the allocation entry's adjudication/acceptance gate rejects a switch before commit."""

    def __init__(self, adjudication: "AllocationAdjudication") -> None:
        self.adjudication = adjudication
        reason = "; ".join(adjudication.reasons) or "allocation adjudication rejected"
        super().__init__(
            f"Allocation adjudication rejected for channel '{adjudication.channel_id}': {reason}. "
            "The previous committed edition and its reader bucketing remain active."
        )


@dataclass(frozen=True)
class CampaignSlotProposal:
    """Proposed traffic slot reservation for a news flash push campaign."""

    campaign_id: str
    strategy_name: str
    start_ts: int
    end_ts: int
    weight: float = 0.0
    fixed_slot_start: int | None = None
    fixed_slot_end: int | None = None
    is_holdback: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "campaign_id": self.campaign_id,
            "strategy_name": self.strategy_name,
            "start_ts": self.start_ts,
            "end_ts": self.end_ts,
            "weight": self.weight,
            "fixed_slot_start": self.fixed_slot_start,
            "fixed_slot_end": self.fixed_slot_end,
            "is_holdback": self.is_holdback,
        }


@dataclass(frozen=True)
class MutexSlotBand:
    """Committed non-overlapping half-open slot band [slot_start, slot_end) in a time window."""

    campaign_id: str
    strategy_name: str
    slot_start: int
    slot_end: int
    start_ts: int
    end_ts: int
    is_holdback: bool = False

    @property
    def slot_count(self) -> int:
        return self.slot_end - self.slot_start

    def active_at(self, query_ts: int) -> bool:
        return self.start_ts <= query_ts < self.end_ts

    def to_dict(self) -> dict[str, Any]:
        return {
            "campaign_id": self.campaign_id,
            "strategy_name": self.strategy_name,
            "slot_start": self.slot_start,
            "slot_end": self.slot_end,
            "slot_count": self.slot_count,
            "start_ts": self.start_ts,
            "end_ts": self.end_ts,
            "is_holdback": self.is_holdback,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "MutexSlotBand":
        return cls(
            campaign_id=str(raw["campaign_id"]),
            strategy_name=str(raw["strategy_name"]),
            slot_start=int(raw["slot_start"]),
            slot_end=int(raw["slot_end"]),
            start_ts=int(raw["start_ts"]),
            end_ts=int(raw["end_ts"]),
            is_holdback=bool(raw.get("is_holdback", False)),
        )


@dataclass(frozen=True)
class SlotOverlapConflict:
    """Detailed collision record between two mutually exclusive push campaigns."""

    campaign_a: str
    campaign_b: str
    overlap_slot_start: int
    overlap_slot_end: int
    overlap_window_start: int
    overlap_window_end: int
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "campaign_a": self.campaign_a,
            "campaign_b": self.campaign_b,
            "overlap_slot_start": self.overlap_slot_start,
            "overlap_slot_end": self.overlap_slot_end,
            "overlap_window_start": self.overlap_window_start,
            "overlap_window_end": self.overlap_window_end,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class ChannelMutexSnapshot:
    """Verified zero-overlap slot layout for a news flash push channel."""

    channel_id: str
    total_slots: int
    layer_salt: str
    fallback_strategy: str
    bands: tuple[MutexSlotBand, ...]
    edition: int = 0
    config_hash: str = ""
    zero_overlap_verified: bool = True
    allocated_slot_sum: int = 0
    unallocated_slots: int = 0
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "channel_id": self.channel_id,
            "total_slots": self.total_slots,
            "layer_salt": self.layer_salt,
            "fallback_strategy": self.fallback_strategy,
            "edition": self.edition,
            "config_hash": self.config_hash,
            "zero_overlap_verified": self.zero_overlap_verified,
            "allocated_slot_sum": self.allocated_slot_sum,
            "unallocated_slots": self.unallocated_slots,
            "bands": [b.to_dict() for b in self.bands],
            "metadata": dict(self.metadata),
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "ChannelMutexSnapshot":
        bands = tuple(MutexSlotBand.from_dict(item) for item in raw.get("bands", []))
        return cls(
            channel_id=str(raw["channel_id"]),
            total_slots=int(raw["total_slots"]),
            layer_salt=str(raw["layer_salt"]),
            fallback_strategy=str(raw["fallback_strategy"]),
            bands=bands,
            edition=int(raw.get("edition", 0)),
            config_hash=str(raw.get("config_hash", "")),
            zero_overlap_verified=bool(raw.get("zero_overlap_verified", True)),
            allocated_slot_sum=int(raw.get("allocated_slot_sum", 0)),
            unallocated_slots=int(raw.get("unallocated_slots", 0)),
            metadata=dict(raw.get("metadata", {})),
        )


# ---------------------------------------------------------------------------
# Sticky mid-run rebalance adjudication and cross-edition sample migration
# ---------------------------------------------------------------------------

CHANGE_STABLE = "stable"
CHANGE_RELOCATED_SAME_SIZE = "relocated_same_size"
CHANGE_RESIZED = "resized"
CHANGE_ADDED = "added"
CHANGE_REMOVED = "removed"

MIGRATION_MODE_INITIAL = "initial"
MIGRATION_MODE_STICKY = "sticky_minimum_migration"
MIGRATION_MODE_EXPLICIT = "explicit_layout"
MIGRATION_MODE_WEIGHT_REPACK = "weight_repack"


@dataclass(frozen=True)
class CampaignMigrationChange:
    """Per-campaign slot segment comparison between the previous and planned edition."""

    campaign_id: str
    change_kind: str
    old_slot_start: int | None
    old_slot_end: int | None
    new_slot_start: int | None
    new_slot_end: int | None
    old_slot_count: int
    new_slot_count: int
    retained_slots: int
    evacuated_slots: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "campaign_id": self.campaign_id,
            "change_kind": self.change_kind,
            "old_slot_start": self.old_slot_start,
            "old_slot_end": self.old_slot_end,
            "new_slot_start": self.new_slot_start,
            "new_slot_end": self.new_slot_end,
            "old_slot_count": self.old_slot_count,
            "new_slot_count": self.new_slot_count,
            "retained_slots": self.retained_slots,
            "evacuated_slots": self.evacuated_slots,
        }


@dataclass(frozen=True)
class ReaderMigrationMeasurement:
    """Exact reader-cohort bucket migration measured under the frozen channel coordinates."""

    evaluated_reader_count: int
    migrated_reader_count: int
    unchanged_reader_count: int
    migrated_by_old_campaign: dict[str, int]
    changed_reader_ids: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "evaluated_reader_count": self.evaluated_reader_count,
            "migrated_reader_count": self.migrated_reader_count,
            "unchanged_reader_count": self.unchanged_reader_count,
            "migrated_by_old_campaign": dict(sorted(self.migrated_by_old_campaign.items())),
            "changed_reader_ids": list(self.changed_reader_ids[:50]),
            "changed_reader_id_sample_size": len(self.changed_reader_ids),
        }


@dataclass(frozen=True)
class SlotMigrationReport:
    """Proof that a mid-run rebalance moves the minimum number of untouched readers' slots."""

    channel_id: str
    baseline_edition: int | None
    cutover_ts: int | None
    mode: str
    total_slots: int
    layer_salt: str
    changes: tuple[CampaignMigrationChange, ...]
    stable_campaign_ids: tuple[str, ...]
    unaffected_campaign_ids: tuple[str, ...]
    slot_churn: int
    slot_churn_ratio: float
    unaffected_evacuated_slots: int
    unaffected_evacuation_optimal: bool
    planner_dp_optimal: bool
    dp_state_count: int
    reader_migration: ReaderMigrationMeasurement | None
    budget_max_slot_churn: int | None
    budget_max_slot_churn_ratio: float | None
    budget_max_unaffected_evacuated: int | None
    budget_passed: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "channel_id": self.channel_id,
            "baseline_edition": self.baseline_edition,
            "cutover_ts": self.cutover_ts,
            "mode": self.mode,
            "total_slots": self.total_slots,
            "layer_salt": self.layer_salt,
            "changes": [c.to_dict() for c in self.changes],
            "stable_campaign_ids": list(self.stable_campaign_ids),
            "unaffected_campaign_ids": list(self.unaffected_campaign_ids),
            "slot_churn": self.slot_churn,
            "slot_churn_ratio": round(self.slot_churn_ratio, 6),
            "unaffected_evacuated_slots": self.unaffected_evacuated_slots,
            "unaffected_evacuation_optimal": self.unaffected_evacuation_optimal,
            "planner_dp_optimal": self.planner_dp_optimal,
            "dp_state_count": self.dp_state_count,
            "reader_migration": None if self.reader_migration is None else self.reader_migration.to_dict(),
            "budget": {
                "max_slot_churn": self.budget_max_slot_churn,
                "max_slot_churn_ratio": self.budget_max_slot_churn_ratio,
                "max_unaffected_evacuated": self.budget_max_unaffected_evacuated,
                "passed": self.budget_passed,
            },
        }


@dataclass(frozen=True)
class AllocationAcceptance:
    """Independent entry-point acceptance verdict for a planned channel switch."""

    accepted: bool
    zero_overlap_verified: bool
    slot_conservation_ok: bool
    coordinate_lineage_frozen: bool
    migration_minimal: bool
    migration_budget_ok: bool
    legacy_bucket_compatible: bool
    legacy_window_guard_passed: bool
    checked_timestamps: int
    peak_allocated_slots: int
    violations: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "accepted": self.accepted,
            "zero_overlap_verified": self.zero_overlap_verified,
            "slot_conservation_ok": self.slot_conservation_ok,
            "coordinate_lineage_frozen": self.coordinate_lineage_frozen,
            "migration_minimal": self.migration_minimal,
            "migration_budget_ok": self.migration_budget_ok,
            "legacy_bucket_compatible": self.legacy_bucket_compatible,
            "legacy_window_guard_passed": self.legacy_window_guard_passed,
            "checked_timestamps": self.checked_timestamps,
            "peak_allocated_slots": self.peak_allocated_slots,
            "violations": list(self.violations),
        }


@dataclass(frozen=True)
class LegacySampleRow:
    """One old-edition reader sample offered for cross-version migration."""

    reader_id: str
    covariate_window_end_ts: int
    outcome_window_start_ts: int
    recorded_bucket_slot: int | None = None
    recorded_campaign_id: str | None = None
    route_ts: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "reader_id": self.reader_id,
            "covariate_window_end_ts": self.covariate_window_end_ts,
            "outcome_window_start_ts": self.outcome_window_start_ts,
            "recorded_bucket_slot": self.recorded_bucket_slot,
            "recorded_campaign_id": self.recorded_campaign_id,
            "route_ts": self.route_ts,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "LegacySampleRow":
        return cls(
            reader_id=str(raw["reader_id"]),
            covariate_window_end_ts=int(raw["covariate_window_end_ts"]),
            outcome_window_start_ts=int(raw["outcome_window_start_ts"]),
            recorded_bucket_slot=(
                None
                if raw.get("recorded_bucket_slot") is None
                else int(raw["recorded_bucket_slot"])
            ),
            recorded_campaign_id=(
                None
                if raw.get("recorded_campaign_id") is None
                else str(raw["recorded_campaign_id"])
            ),
            route_ts=None if raw.get("route_ts") is None else int(raw["route_ts"]),
        )


@dataclass(frozen=True)
class MigratedLegacySample:
    """A legacy sample re-attributed through the OLD bucket coordinates and time slice."""

    reader_id: str
    legacy_edition: int | None
    legacy_bucket_slot: int
    legacy_campaign_id: str
    legacy_strategy_name: str
    bucket_compatible: bool
    recorded_match: bool | None
    covariate_window_end_ts: int
    outcome_window_start_ts: int
    crosses_evaluation_window: bool
    crossing_reason: str | None
    new_layout_campaign_id: str | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "reader_id": self.reader_id,
            "legacy_edition": self.legacy_edition,
            "legacy_bucket_slot": self.legacy_bucket_slot,
            "legacy_campaign_id": self.legacy_campaign_id,
            "legacy_strategy_name": self.legacy_strategy_name,
            "bucket_compatible": self.bucket_compatible,
            "recorded_match": self.recorded_match,
            "covariate_window_end_ts": self.covariate_window_end_ts,
            "outcome_window_start_ts": self.outcome_window_start_ts,
            "crosses_evaluation_window": self.crosses_evaluation_window,
            "crossing_reason": self.crossing_reason,
            "new_layout_campaign_id": self.new_layout_campaign_id,
        }


@dataclass(frozen=True)
class LegacyMigrationReport:
    """Compatibility and anti-crossing audit for old-edition samples crossing a version switch."""

    channel_id: str
    baseline_edition: int | None
    baseline_layer_salt: str
    baseline_total_slots: int
    evaluation_window_start_ts: int | None
    route_ts: int
    strict: bool
    total_rows: int
    bucket_compatible_rows: int
    bucket_incompatible_rows: int
    crossed_rows_blocked: int
    clean_migrated_rows: int
    rows: tuple[MigratedLegacySample, ...]
    crossed_reader_ids: tuple[str, ...]
    incompatible_reader_ids: tuple[str, ...]
    passed: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "channel_id": self.channel_id,
            "baseline_edition": self.baseline_edition,
            "baseline_layer_salt": self.baseline_layer_salt,
            "baseline_total_slots": self.baseline_total_slots,
            "evaluation_window_start_ts": self.evaluation_window_start_ts,
            "route_ts": self.route_ts,
            "strict": self.strict,
            "total_rows": self.total_rows,
            "bucket_compatible_rows": self.bucket_compatible_rows,
            "bucket_incompatible_rows": self.bucket_incompatible_rows,
            "crossed_rows_blocked": self.crossed_rows_blocked,
            "clean_migrated_rows": self.clean_migrated_rows,
            "rows": [r.to_dict() for r in self.rows],
            "crossed_reader_ids": list(self.crossed_reader_ids),
            "incompatible_reader_ids": list(self.incompatible_reader_ids),
            "passed": self.passed,
        }


@dataclass(frozen=True)
class AllocationAdjudication:
    """The allocation entry's verdict plus the planned snapshot and every acceptance proof."""

    channel_id: str
    decision: str
    snapshot: ChannelMutexSnapshot | None
    acceptance: AllocationAcceptance
    migration: SlotMigrationReport | None = None
    legacy_migration: LegacyMigrationReport | None = None
    reasons: tuple[str, ...] = ()

    @property
    def accepted(self) -> bool:
        return self.decision == "ACCEPTED"

    def to_dict(self) -> dict[str, Any]:
        return {
            "channel_id": self.channel_id,
            "decision": self.decision,
            "accepted": self.accepted,
            "reasons": list(self.reasons),
            "snapshot": None if self.snapshot is None else self.snapshot.to_dict(),
            "acceptance": self.acceptance.to_dict(),
            "migration": None if self.migration is None else self.migration.to_dict(),
            "legacy_migration": (
                None if self.legacy_migration is None else self.legacy_migration.to_dict()
            ),
        }
