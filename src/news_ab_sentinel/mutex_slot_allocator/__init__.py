"""M2: Zero-overlap mutually exclusive traffic slot allocator and active window conflict guard."""

from .contracts import (
    AllocationAcceptance,
    AllocationAdjudication,
    AllocationAdjudicationRejected,
    CampaignMigrationChange,
    CampaignSlotProposal,
    ChannelCoordinateFrozenError,
    ChannelMutexSnapshot,
    LegacyMigrationReport,
    LegacyCovariateCrossingError,
    LegacySampleRow,
    MigratedLegacySample,
    MutexConflictError,
    MutexSlotBand,
    ReaderMigrationMeasurement,
    SlotMigrationReport,
    SlotOverlapConflict,
    StaleRoutingCacheError,
)
from .legacy_migration import migrate_legacy_samples
from .service import MutexSlotAllocatorService
from .sticky_engine import (
    StickyPlan,
    build_slot_migration_report,
    plan_minimum_migration_tiling,
    plan_sticky_allocation,
)

__all__ = [
    "AllocationAcceptance",
    "AllocationAdjudication",
    "AllocationAdjudicationRejected",
    "CampaignMigrationChange",
    "CampaignSlotProposal",
    "ChannelCoordinateFrozenError",
    "ChannelMutexSnapshot",
    "LegacyMigrationReport",
    "LegacyCovariateCrossingError",
    "LegacySampleRow",
    "MigratedLegacySample",
    "MutexConflictError",
    "MutexSlotAllocatorService",
    "MutexSlotBand",
    "ReaderMigrationMeasurement",
    "SlotMigrationReport",
    "SlotOverlapConflict",
    "StaleRoutingCacheError",
    "StickyPlan",
    "build_slot_migration_report",
    "migrate_legacy_samples",
    "plan_minimum_migration_tiling",
    "plan_sticky_allocation",
]
