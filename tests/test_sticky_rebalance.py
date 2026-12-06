"""Tests for sticky minimum-migration rebalance, coordinate freeze, atomic switch failure,
and cross-edition legacy sample migration (the mid-run scaling/weight-adjustment contract)."""

from __future__ import annotations

import io
import itertools
import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from contextlib import redirect_stdout
from dataclasses import replace
from pathlib import Path

from news_ab_sentinel import cli
from news_ab_sentinel.campaign_version_ctl import CampaignVersionControlService
from news_ab_sentinel.core import PushWalStore
from news_ab_sentinel.mutex_slot_allocator import (
    AllocationAdjudicationRejected,
    CampaignSlotProposal,
    ChannelCoordinateFrozenError,
    ChannelMutexSnapshot,
    LegacyCovariateCrossingError,
    MutexConflictError,
    MutexSlotAllocatorService,
)
from news_ab_sentinel.mutex_slot_allocator.sticky_engine import plan_minimum_migration_tiling
from news_ab_sentinel.push_ab_audit_store import PushAbAuditStoreService
from news_ab_sentinel.server import create_server
from news_ab_sentinel.reader_bucket_assign.contracts import SlotRangeSpec
from news_ab_sentinel.reader_bucket_assign.hash_router import compute_reader_slot


WINDOW_START = 1765200000
WINDOW_END = 1765214400


def _proposals(weights: dict[str, float], *, holdback: str | None = None) -> list[CampaignSlotProposal]:
    return [
        CampaignSlotProposal(
            campaign_id=cid,
            strategy_name=f"strategy_{cid}",
            start_ts=WINDOW_START,
            end_ts=WINDOW_END,
            weight=weight,
            is_holdback=(cid == holdback),
        )
        for cid, weight in weights.items()
    ]


def _http_request(url: str, method: str = "GET", body: dict | None = None) -> tuple[int, dict]:
    data = None if body is None else json.dumps(body).encode("utf-8")
    headers = {"Content-Type": "application/json"} if body is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode("utf-8"))


class StickyRebalanceTestBase(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="test_sticky_")
        self.tmp_dir = Path(self._tmp.name)
        self.wal = PushWalStore(self.tmp_dir / "sticky.db")
        self.allocator = MutexSlotAllocatorService(
            default_total_slots=self.TOTAL_SLOTS,
            default_salt=self.SALT,
        )
        self.ctl = CampaignVersionControlService(wal_store=self.wal, slot_allocator=self.allocator)
        self.audit = PushAbAuditStoreService(self.wal)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _route_v1_cohort(self, reader_ids: list[str], edition_record) -> dict[str, str]:
        """Route readers under a committed edition snapshot using the bucket facade (keyword args)."""
        snapshot = ChannelMutexSnapshot.from_dict(edition_record.snapshot_payload)
        ranges = tuple(
            SlotRangeSpec(arm_id=b.campaign_id, slot_start=b.slot_start, slot_end=b.slot_end)
            for b in snapshot.bands
            if b.active_at(WINDOW_START + 60)
        )
        assignment: dict[str, str] = {}
        for rid in reader_ids:
            decision = self.allocator.bucket_service.route_reader(
                reader_id=rid,
                channel_id=edition_record.channel_id,
                ranges=ranges,
                total_slots=snapshot.total_slots,
                layer_salt=snapshot.layer_salt,
                fallback_arm_id=snapshot.fallback_strategy,
            )
            assignment[rid] = decision.assigned_arm_id
        return assignment


class TestStickyMinimumMigration(StickyRebalanceTestBase):
    TOTAL_SLOTS = 1000
    SALT = "sticky-test-salt"
    CHANNEL = "flash_sticky_pin"

    def test_first_commit_carries_initial_adjudication_report(self) -> None:
        receipt = self.ctl.commit_allocation(
            self.CHANNEL,
            _proposals({"arm_stable": 0.3, "ctrl_donor": 0.5, "exp_new": 0.2}, holdback="ctrl_donor"),
            expected_edition=0,
        )
        self.assertEqual(receipt.record.edition, 1)
        adj = receipt.adjudication
        self.assertIsNotNone(adj)
        self.assertTrue(adj.accepted)
        self.assertEqual(adj.migration.mode, "initial")
        self.assertEqual(adj.migration.baseline_edition, 0)
        self.assertTrue(adj.acceptance.accepted)
        # Receipt JSON keeps the adjudication proof for the allocation entry consumers.
        serialized = json.loads(json.dumps(receipt.to_dict(), ensure_ascii=False))
        self.assertEqual(serialized["adjudication"]["migration"]["mode"], "initial")

    def test_ramp_pins_unaffected_segment_with_zero_eviction_and_zero_reader_moves(self) -> None:
        """The untouched stable arm keeps its exact slot interval; only the scaling/donor boundary moves."""
        v1_weights = {"arm_stable": 0.3, "ctrl_donor": 0.5, "exp_scale_new": 0.2}
        v2_weights = {"arm_stable": 0.3, "ctrl_donor": 0.4, "exp_scale_new": 0.3}
        r1 = self.ctl.commit_allocation(
            self.CHANNEL, _proposals(v1_weights, holdback="ctrl_donor"), expected_edition=0
        )
        v1_bands = {b["campaign_id"]: (b["slot_start"], b["slot_end"])
                    for b in r1.record.snapshot_payload["bands"]}
        self.assertEqual(
            v1_bands,
            {"arm_stable": (0, 300), "ctrl_donor": (300, 800), "exp_scale_new": (800, 1000)},
        )

        reader_ids = [f"rdr_pin_{i:05d}" for i in range(3000)]
        r2 = self.ctl.commit_allocation(
            self.CHANNEL,
            _proposals(v2_weights, holdback="ctrl_donor"),
            expected_edition=1,
            reader_ids=reader_ids,
        )
        adj = r2.adjudication
        self.assertTrue(adj.accepted, adj.reasons)
        migration = adj.migration
        self.assertEqual(migration.mode, "sticky_minimum_migration")
        self.assertTrue(migration.planner_dp_optimal)
        self.assertEqual(migration.stable_campaign_ids, ("arm_stable",))
        self.assertEqual(migration.unaffected_evacuated_slots, 0)
        self.assertTrue(migration.unaffected_evacuation_optimal)
        # Only the 100-slot boundary strip between donor and scaling arm churns.
        self.assertEqual(migration.slot_churn, 100)
        self.assertAlmostEqual(migration.slot_churn_ratio, 0.1, places=6)

        v2_bands = {b["campaign_id"]: (b["slot_start"], b["slot_end"])
                    for b in r2.record.snapshot_payload["bands"]}
        self.assertEqual(v2_bands["arm_stable"], (0, 300))  # pinned, identical
        self.assertEqual(v2_bands["ctrl_donor"], (300, 700))
        self.assertEqual(v2_bands["exp_scale_new"], (700, 1000))

        # Exact reader-cohort proof: no reader that was in the stable arm under v1 moves.
        before = self._route_v1_cohort(reader_ids, r1.record)
        stable_readers = [rid for rid, arm in before.items() if arm == "arm_stable"]
        self.assertGreater(len(stable_readers), 700)
        measurement = migration.reader_migration
        self.assertIsNotNone(measurement)
        # The report's own measurement attributes every migration to the donor segment.
        self.assertNotIn("arm_stable", measurement.migrated_by_old_campaign)
        self.assertEqual(
            set(measurement.migrated_by_old_campaign.keys()), {"ctrl_donor"}
        )
        # Cache routing under edition 2 confirms every stable-arm reader stays put.
        for rid in stable_readers:
            decision = self.allocator.route_reader_in_channel(
                self.CHANNEL, rid, at_ts=WINDOW_START + 60,
                expected_edition=2, expected_config_hash=r2.record.config_hash,
            )
            self.assertEqual(decision["campaign_id"], "arm_stable", f"stable reader {rid} moved")

        # The sticky chain still passes independent M7 audit reconciliation.
        history = self.ctl.get_edition_history(self.CHANNEL)
        audit = self.audit.reconcile_channel(r2.record, history, persist=False)
        self.assertTrue(audit.all_invariants_passed, audit.to_dict())

    def test_middle_unchanged_segment_moves_at_proven_global_minimum(self) -> None:
        """When geometry makes pinning impossible, the DP reaches the exact minimum evacuation."""
        channel = "flash_sticky_middle"
        v1_weights = {"a_new_strategy": 0.2, "b_stable_arm": 0.3, "c_ctrl_donor": 0.5}
        v2_weights = {"a_new_strategy": 0.3, "b_stable_arm": 0.3, "c_ctrl_donor": 0.4}
        r1 = self.ctl.commit_allocation(channel, _proposals(v1_weights), expected_edition=0)
        self.assertEqual(
            [(b["campaign_id"], b["slot_start"], b["slot_end"])
             for b in r1.record.snapshot_payload["bands"]],
            [("a_new_strategy", 0, 200), ("b_stable_arm", 200, 500), ("c_ctrl_donor", 500, 1000)],
        )
        r2 = self.ctl.commit_allocation(channel, _proposals(v2_weights), expected_edition=1)
        migration = r2.adjudication.migration
        # Brute-force over every campaign order confirms 100 evacuated slots is the minimum
        # for the same-size untouched middle campaign under contiguous tiling.
        brute_min = self._bruteforce_min_unaffected_evacuation(
            old_sizes={"a_new_strategy": 200, "b_stable_arm": 300, "c_ctrl_donor": 500},
            new_sizes={"a_new_strategy": 300, "b_stable_arm": 300, "c_ctrl_donor": 400},
            unaffected={"b_stable_arm"},
        )
        self.assertEqual(migration.unaffected_evacuated_slots, brute_min)
        self.assertEqual(migration.unaffected_evacuated_slots, 100)
        self.assertTrue(migration.unaffected_evacuation_optimal)
        self.assertEqual(migration.slot_churn, 200)
        b_change = next(c for c in migration.changes if c.campaign_id == "b_stable_arm")
        self.assertEqual(b_change.change_kind, "relocated_same_size")
        self.assertEqual((b_change.old_slot_start, b_change.old_slot_end), (200, 500))
        self.assertEqual((b_change.new_slot_start, b_change.new_slot_end), (300, 600))

    def test_dp_objective_matches_bruteforce_across_random_tilings(self) -> None:
        """The subset DP attains the brute-force minimum protected-segment evacuation."""
        import random

        rng = random.Random(20261206)
        for case in range(25):
            k = rng.randint(2, 6)
            t = 1000
            old_sizes = self._random_composition(rng, k, t)
            new_sizes = self._random_composition(rng, k, t)
            cids = [f"arm_{i}" for i in range(k)]
            old_bands = {}
            cursor = 0
            labels = [""] * t
            for cid, size in zip(cids, old_sizes):
                old_bands[cid] = self._band(cid, cursor, cursor + size)
                for slot in range(cursor, cursor + size):
                    labels[slot] = cid
                cursor += size
            unaffected = {
                cid for cid, old_size, new_size in zip(cids, old_sizes, new_sizes)
                if old_size == new_size
            }
            placements, optimal, states = plan_minimum_migration_tiling(
                campaign_ids=cids,
                sizes=dict(zip(cids, new_sizes)),
                old_intervals=old_bands,
                owner_labels=labels,
                total_slots=t,
            )
            self.assertTrue(optimal)
            achieved = self._evacuation_of_placements(placements, old_bands, unaffected)
            brute = self._bruteforce_min_unaffected_evacuation(
                old_sizes=dict(zip(cids, old_sizes)),
                new_sizes=dict(zip(cids, new_sizes)),
                unaffected=unaffected,
            )
            self.assertEqual(achieved, brute, f"case {case}: dp={achieved} brute={brute}")
            # Placements always conserve and never overlap.
            ends = [end for _, _, end in placements]
            starts = [start for _, start, _ in placements]
            self.assertEqual(min(starts), 0)
            self.assertLessEqual(max(ends), t)

    def test_large_campaign_set_uses_valid_anchor_ordered_greedy_fallback(self) -> None:
        """Beyond the exact-DP cap the greedy fallback still yields a conserved, ordered tiling."""
        k = 16
        t = 1600
        cids = [f"arm_{i:02d}" for i in range(k)]
        sizes = {cid: 100 for cid in cids}
        old_bands = {}
        labels = [""] * t
        cursor = 0
        for cid in cids:
            old_bands[cid] = self._band(cid, cursor, cursor + 100)
            for slot in range(cursor, cursor + 100):
                labels[slot] = cid
            cursor += 100
        placements, optimal, state_count = plan_minimum_migration_tiling(
            campaign_ids=cids,
            sizes=sizes,
            old_intervals=old_bands,
            owner_labels=labels,
            total_slots=t,
        )
        self.assertFalse(optimal)
        self.assertEqual(state_count, 0)
        self.assertEqual([cid for cid, _, _ in placements], cids)  # baseline order preserved
        self.assertEqual([(start, end) for _, start, end in placements],
                         [(i * 100, (i + 1) * 100) for i in range(k)])

    @staticmethod
    def _band(cid: str, start: int, end: int):
        from news_ab_sentinel.mutex_slot_allocator import MutexSlotBand

        return MutexSlotBand(
            campaign_id=cid, strategy_name="s", slot_start=start, slot_end=end,
            start_ts=WINDOW_START, end_ts=WINDOW_END,
        )

    @staticmethod
    def _random_composition(rng: random.Random, k: int, total: int) -> list[int]:
        cuts = sorted(rng.sample(range(1, total), k - 1)) if k > 1 else []
        points = [0, *cuts, total]
        return [points[i + 1] - points[i] for i in range(k)]

    @classmethod
    def _bruteforce_min_unaffected_evacuation(
        cls, old_sizes: dict[str, int], new_sizes: dict[str, int], unaffected: set[str]
    ) -> int:
        cids = [cid for cid, size in new_sizes.items() if size > 0]
        best = None
        for order in itertools.permutations(cids):
            cursor = 0
            evac = 0
            for cid in order:
                size = new_sizes[cid]
                start, end = cursor, cursor + size
                if cid in unaffected and cid in old_sizes:
                    old_start = sum(
                        old_sizes[prev] for prev in list(old_sizes.keys())[: list(old_sizes).index(cid)]
                    )
                    old_end = old_start + old_sizes[cid]
                    overlap = max(0, min(end, old_end) - max(start, old_start))
                    evac += old_sizes[cid] - overlap
                cursor = end
            best = evac if best is None else min(best, evac)
        return best if best is not None else 0

    @staticmethod
    def _evacuation_of_placements(placements, old_bands, unaffected) -> int:
        total = 0
        for cid, start, end in placements:
            if cid in unaffected and cid in old_bands:
                old = old_bands[cid]
                overlap = max(0, min(end, old.slot_end) - max(start, old.slot_start))
                total += old.slot_count - overlap
        return total


class TestCoordinateFreezeAndAtomicSwitch(StickyRebalanceTestBase):
    TOTAL_SLOTS = 10000
    SALT = "freeze-salt-2026"
    CHANNEL = "flash_freeze"

    def _commit_v1(self, **overrides):
        kwargs = dict(
            channel_id=self.CHANNEL,
            proposals=_proposals({"ctrl": 0.5, "exp_a": 0.5}, holdback="ctrl"),
            expected_edition=0,
            total_slots=self.TOTAL_SLOTS,
            layer_salt=self.SALT,
        )
        kwargs.update(overrides)
        return self.ctl.commit_allocation(**kwargs)

    def test_total_slots_change_is_rejected_and_old_bucket_kept(self) -> None:
        r1 = self._commit_v1()
        reader = "rdr_freeze_1"
        before = self.allocator.route_reader_in_channel(
            self.CHANNEL, reader, at_ts=WINDOW_START + 10,
            expected_edition=1, expected_config_hash=r1.record.config_hash,
        )
        with self.assertRaises(ChannelCoordinateFrozenError) as ctx:
            self.ctl.commit_allocation(
                self.CHANNEL,
                _proposals({"ctrl": 0.6, "exp_a": 0.4}),
                expected_edition=1,
                total_slots=20000,
                layer_salt=self.SALT,
            )
        self.assertEqual(ctx.exception.coordinate_field, "total_slots")
        self.assertEqual(ctx.exception.expected_coordinate, 10000)
        self.assertEqual(ctx.exception.requested_coordinate, 20000)

        current = self.ctl.get_current_edition(self.CHANNEL)
        self.assertEqual(current.edition, 1)
        self.assertEqual(current.config_hash, r1.record.config_hash)
        after = self.allocator.route_reader_in_channel(
            self.CHANNEL, reader, at_ts=WINDOW_START + 10,
            expected_edition=1, expected_config_hash=r1.record.config_hash,
        )
        self.assertEqual(after, before)

    def test_salt_change_is_rejected_and_old_bucket_kept(self) -> None:
        r1 = self._commit_v1()
        with self.assertRaises(ChannelCoordinateFrozenError) as ctx:
            self.ctl.commit_allocation(
                self.CHANNEL,
                _proposals({"ctrl": 0.6, "exp_a": 0.4}),
                expected_edition=1,
                total_slots=self.TOTAL_SLOTS,
                layer_salt="a-completely-different-salt",
            )
        self.assertEqual(ctx.exception.coordinate_field, "layer_salt")
        self.assertEqual(ctx.exception.expected_coordinate, self.SALT)
        current = self.ctl.get_current_edition(self.CHANNEL)
        self.assertEqual(current.edition, 1)
        cached = self.allocator.get_cached_snapshot(self.CHANNEL)
        self.assertEqual(cached.layer_salt, self.SALT)
        self.assertEqual(cached.total_slots, self.TOTAL_SLOTS)

    def test_migration_budget_rejection_preserves_old_edition_and_cache(self) -> None:
        # Ramp that necessarily churns 1000 slots (T=10000, 5000/5000 -> 7000/3000).
        r1 = self._commit_v1(
            proposals=_proposals({"ctrl": 0.5, "exp_a": 0.5}, holdback="ctrl"),
        )
        with self.assertRaises(AllocationAdjudicationRejected) as ctx:
            self.ctl.commit_allocation(
                self.CHANNEL,
                _proposals({"ctrl": 0.7, "exp_a": 0.3}, holdback="ctrl"),
                expected_edition=1,
                migration_budget={"max_slot_churn": 0},
            )
        adj = ctx.exception.adjudication
        self.assertEqual(adj.decision, "REJECTED")
        self.assertFalse(adj.accepted)
        self.assertFalse(adj.acceptance.accepted)
        self.assertFalse(adj.acceptance.migration_budget_ok)
        self.assertGreater(adj.migration.slot_churn, 0)
        # No WAL advance and no cache rebind: old hash still routes.
        current = self.ctl.get_current_edition(self.CHANNEL)
        self.assertEqual(current.edition, 1)
        self.assertEqual(current.config_hash, r1.record.config_hash)
        routed = self.allocator.route_reader_in_channel(
            self.CHANNEL, "rdr_budget_1", at_ts=WINDOW_START + 10,
            expected_edition=1, expected_config_hash=r1.record.config_hash,
        )
        self.assertEqual(routed["edition"], 1)

    def test_overlap_conflict_during_switch_preserves_old_bucketing(self) -> None:
        r1 = self._commit_v1()
        bad = [
            CampaignSlotProposal("c_a", "s1", WINDOW_START, WINDOW_END,
                                 fixed_slot_start=0, fixed_slot_end=6000),
            CampaignSlotProposal("c_b", "s2", WINDOW_START + 10, WINDOW_END,
                                 fixed_slot_start=5000, fixed_slot_end=9000),
        ]
        with self.assertRaises(MutexConflictError):
            self.ctl.commit_allocation(self.CHANNEL, bad, expected_edition=1)
        current = self.ctl.get_current_edition(self.CHANNEL)
        self.assertEqual(current.edition, 1)
        routed = self.allocator.route_reader_in_channel(
            self.CHANNEL, "rdr_conflict_1", at_ts=WINDOW_START + 100,
            expected_config_hash=r1.record.config_hash,
        )
        self.assertEqual(routed["edition"], 1)

    def test_stale_optimistic_lock_preserves_newer_edition_bucketing(self) -> None:
        r1 = self._commit_v1()
        r2 = self.ctl.commit_allocation(
            self.CHANNEL,
            _proposals({"ctrl": 0.7, "exp_a": 0.3}, holdback="ctrl"),
            expected_edition=1,
        )
        # Stale writer still holds expected_edition=1 while WAL is at 2.
        from news_ab_sentinel.campaign_version_ctl import StaleEditionConflictError

        with self.assertRaises(StaleEditionConflictError):
            self.ctl.commit_allocation(
                self.CHANNEL,
                _proposals({"ctrl": 0.1, "exp_rogue": 0.9}),
                expected_edition=1,
            )
        current = self.ctl.get_current_edition(self.CHANNEL)
        self.assertEqual(current.edition, 2)
        self.assertEqual(current.config_hash, r2.record.config_hash)
        routed = self.allocator.route_reader_in_channel(
            self.CHANNEL, "rdr_stale_1", at_ts=WINDOW_START + 10,
            expected_edition=2, expected_config_hash=r2.record.config_hash,
        )
        self.assertEqual(routed["edition"], 2)
        # The v1 hash must now be stale.
        from news_ab_sentinel.mutex_slot_allocator import StaleRoutingCacheError

        with self.assertRaises(StaleRoutingCacheError):
            self.allocator.route_reader_in_channel(
                self.CHANNEL, "rdr_stale_1", at_ts=WINDOW_START + 10,
                expected_config_hash=r1.record.config_hash,
            )


class TestLegacySampleCrossEditionMigration(StickyRebalanceTestBase):
    TOTAL_SLOTS = 1000
    SALT = "legacy-salt-2026"
    CHANNEL = "flash_legacy_migrate"

    def _build_chain(self):
        v1 = self.ctl.commit_allocation(
            self.CHANNEL,
            _proposals({"arm_stable": 0.3, "ctrl_donor": 0.5, "exp_new": 0.2}, holdback="ctrl_donor"),
            expected_edition=0,
        )
        v2 = self.ctl.commit_allocation(
            self.CHANNEL,
            _proposals({"arm_stable": 0.3, "ctrl_donor": 0.4, "exp_new": 0.3}, holdback="ctrl_donor"),
            expected_edition=1,
        )
        snap1 = replace(
            ChannelMutexSnapshot.from_dict(v1.record.snapshot_payload),
            edition=v1.record.edition,
        )
        snap2 = self.allocator.get_cached_snapshot(self.CHANNEL)
        return v1, v2, snap1, snap2

    def test_legacy_rows_replay_old_buckets_and_quarantine_crossing(self) -> None:
        v1, v2, snap1, snap2 = self._build_chain()
        # Find a reader whose OLD bucket is the stable arm segment [0,300).
        stable_reader = next(
            rid for rid in (f"legacy_rdr_{i}" for i in range(5000))
            if compute_reader_slot(rid, self.CHANNEL, self.SALT, self.TOTAL_SLOTS) < 300
        )
        stable_slot = compute_reader_slot(stable_reader, self.CHANNEL, self.SALT, self.TOTAL_SLOTS)
        rows = [
            {
                "reader_id": stable_reader,
                "covariate_window_end_ts": WINDOW_START - 10,
                "outcome_window_start_ts": WINDOW_START + 100,
                "recorded_bucket_slot": stable_slot,
                "recorded_campaign_id": "arm_stable",
            },
            {
                "reader_id": "legacy_crossing_reader",
                "covariate_window_end_ts": WINDOW_START + 500,  # crosses evaluation boundary
                "outcome_window_start_ts": WINDOW_START + 1000,
            },
            {
                "reader_id": "legacy_record_mismatch",
                "covariate_window_end_ts": WINDOW_START - 5,
                "outcome_window_start_ts": WINDOW_START + 100,
                "recorded_bucket_slot": 123456,
                "recorded_campaign_id": "not_the_real_arm",
            },
        ]
        report = self.allocator.migrate_legacy_samples(
            channel_id=self.CHANNEL,
            rows=rows,
            old_snapshot=snap1,
            new_snapshot=snap2,
            evaluation_window_start_ts=WINDOW_START,
            route_ts=WINDOW_START + 60,
        )
        self.assertEqual(report.total_rows, 3)
        self.assertEqual(report.bucket_compatible_rows, 2)
        self.assertEqual(report.bucket_incompatible_rows, 1)
        self.assertEqual(report.crossed_rows_blocked, 1)
        self.assertEqual(report.clean_migrated_rows, 1)
        self.assertFalse(report.passed)  # incompatible recorded bucket is a hard failure signal
        clean = next(r for r in report.rows if r.reader_id == stable_reader)
        self.assertTrue(clean.bucket_compatible)
        self.assertTrue(clean.recorded_match)
        self.assertEqual(clean.legacy_edition, 1)
        self.assertEqual(clean.legacy_bucket_slot, stable_slot)
        self.assertEqual(clean.legacy_campaign_id, "arm_stable")
        self.assertEqual(clean.legacy_strategy_name, "strategy_arm_stable")
        self.assertFalse(clean.crosses_evaluation_window)
        crossing = next(r for r in report.rows if r.reader_id == "legacy_crossing_reader")
        self.assertTrue(crossing.crosses_evaluation_window)
        self.assertIn("evaluation_window_start_ts", crossing.crossing_reason)
        # The crossing reader is still attributed via the OLD bucket (never re-hashed with new coords).
        self.assertEqual(
            crossing.legacy_bucket_slot,
            compute_reader_slot("legacy_crossing_reader", self.CHANNEL, self.SALT, self.TOTAL_SLOTS),
        )

    def test_strict_mode_raises_on_covariate_crossing_and_commit_keeps_old_edition(self) -> None:
        v1, v2, snap1, _ = self._build_chain()
        rows = [
            {
                "reader_id": "strict_crosser",
                "covariate_window_end_ts": WINDOW_START + 1,
                "outcome_window_start_ts": WINDOW_START + 2,
            }
        ]
        with self.assertRaises(LegacyCovariateCrossingError) as ctx:
            self.allocator.migrate_legacy_samples(
                channel_id=self.CHANNEL,
                rows=rows,
                old_snapshot=snap1,
                evaluation_window_start_ts=WINDOW_START,
                route_ts=WINDOW_START + 60,
                strict=True,
            )
        self.assertEqual(ctx.exception.report.crossed_rows_blocked, 1)

        # Through the allocation entry in strict mode the switch must not commit.
        with self.assertRaises(LegacyCovariateCrossingError):
            self.ctl.commit_allocation(
                self.CHANNEL,
                _proposals({"arm_stable": 0.3, "ctrl_donor": 0.4, "exp_new": 0.3}),
                expected_edition=2,
                legacy_samples=rows,
                evaluation_window_start_ts=WINDOW_START,
                legacy_strict=True,
            )
        current = self.ctl.get_current_edition(self.CHANNEL)
        self.assertEqual(current.edition, 2)  # v2 chain head untouched

    def test_allocate_adjudication_includes_legacy_migration_report(self) -> None:
        self._build_chain()
        adjudication = self.ctl.adjudicate_allocation(
            self.CHANNEL,
            _proposals({"arm_stable": 0.3, "ctrl_donor": 0.4, "exp_new": 0.3}),
            legacy_samples=[
                {"reader_id": "leg_a", "covariate_window_end_ts": WINDOW_START - 1,
                 "outcome_window_start_ts": WINDOW_START + 10}
            ],
            evaluation_window_start_ts=WINDOW_START,
        )
        self.assertTrue(adjudication.accepted, adjudication.reasons)
        self.assertIsNotNone(adjudication.legacy_migration)
        self.assertEqual(adjudication.legacy_migration.clean_migrated_rows, 1)


class TestAllocateEntryHttpAndCli(StickyRebalanceTestBase):
    TOTAL_SLOTS = 10000
    SALT = "entry-salt-2026"
    CHANNEL = "flash_entry"

    def _start_server(self):
        server = create_server(host="127.0.0.1", port=0, db_path=self.tmp_dir / "http_entry.db")
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        def _stop() -> None:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)

        self.addCleanup(_stop)
        return f"http://127.0.0.1:{port}"

    def test_http_allocate_returns_adjudication_and_maps_freeze_rejection_to_409(self) -> None:
        base = self._start_server()
        v1_body = {
            "channel_id": self.CHANNEL,
            "expected_edition": 0,
            "total_slots": self.TOTAL_SLOTS,
            "layer_salt": self.SALT,
            "proposals": [
                {"campaign_id": "ctrl", "strategy_name": "safe", "start_ts": WINDOW_START,
                 "end_ts": WINDOW_END, "weight": 0.5},
                {"campaign_id": "exp_a", "strategy_name": "v1", "start_ts": WINDOW_START,
                 "end_ts": WINDOW_END, "weight": 0.5},
            ],
        }
        st, r1 = _http_request(f"{base}/api/channels/allocate", "POST", v1_body)
        self.assertEqual(st, 200, r1)
        self.assertEqual(r1["record"]["edition"], 1)
        self.assertIn("adjudication", r1)
        self.assertEqual(r1["adjudication"]["migration"]["mode"], "initial")

        # Frozen coordinate swap -> 409 with structured coordinate detail.
        bad = dict(v1_body, expected_edition=1, total_slots=20000)
        st, err = _http_request(f"{base}/api/channels/allocate", "POST", bad)
        self.assertEqual(st, 409)
        self.assertEqual(err["error_type"], "ChannelCoordinateFrozenError")
        self.assertEqual(err["coordinate_field"], "total_slots")

        # Budget gate rejection -> 400 with full adjudication payload.
        ramp = {
            "channel_id": self.CHANNEL,
            "expected_edition": 1,
            "total_slots": self.TOTAL_SLOTS,
            "layer_salt": self.SALT,
            "migration_budget": {"max_slot_churn": 0},
            "proposals": [
                {"campaign_id": "ctrl", "strategy_name": "safe", "start_ts": WINDOW_START,
                 "end_ts": WINDOW_END, "weight": 0.7},
                {"campaign_id": "exp_a", "strategy_name": "v1", "start_ts": WINDOW_START,
                 "end_ts": WINDOW_END, "weight": 0.3},
            ],
        }
        st, rejected = _http_request(f"{base}/api/channels/allocate", "POST", ramp)
        self.assertEqual(st, 400)
        self.assertIn("adjudication", rejected)
        self.assertEqual(rejected["adjudication"]["decision"], "REJECTED")

        # Dry-run does not advance editions and returns the verdict.
        dry = dict(ramp, dry_run=True, migration_budget=None)
        st, dry_res = _http_request(f"{base}/api/channels/allocate", "POST", dry)
        self.assertEqual(st, 200)
        self.assertTrue(dry_res["dry_run"])
        self.assertTrue(dry_res["adjudication"]["accepted"])
        st, edition = _http_request(f"{base}/api/channels/{self.CHANNEL}/edition")
        self.assertEqual(st, 200)
        self.assertEqual(edition["edition_record"]["edition"], 1)

    def test_cli_allocate_sticky_chain_dry_run_and_freeze_exit_code(self) -> None:
        db_file = self.tmp_dir / "cli_entry.db"
        v1_file = self.tmp_dir / "rebalance_v1.json"
        v2_file = self.tmp_dir / "rebalance_v2.json"
        bad_salt_file = self.tmp_dir / "rebalance_bad_salt.json"
        base_payload = {
            "channel_id": "flash_cli_entry",
            "total_slots": 1000,
            "layer_salt": "cli-sticky-salt",
            "window_start_ts": WINDOW_START,
        }
        v1_file.write_text(json.dumps({
            **base_payload,
            "proposals": [
                {"campaign_id": "arm_stable", "strategy_name": "stable", "start_ts": WINDOW_START,
                 "end_ts": WINDOW_END, "weight": 0.3},
                {"campaign_id": "ctrl_donor", "strategy_name": "safe", "start_ts": WINDOW_START,
                 "end_ts": WINDOW_END, "weight": 0.5, "is_holdback": True},
                {"campaign_id": "exp_new", "strategy_name": "push_v2", "start_ts": WINDOW_START,
                 "end_ts": WINDOW_END, "weight": 0.2},
            ],
        }), encoding="utf-8")
        v2_payload = {
            **base_payload,
            "reader_ids": [f"cli_rdr_{i}" for i in range(500)],
            "proposals": [
                {"campaign_id": "arm_stable", "strategy_name": "stable", "start_ts": WINDOW_START,
                 "end_ts": WINDOW_END, "weight": 0.3},
                {"campaign_id": "ctrl_donor", "strategy_name": "safe", "start_ts": WINDOW_START,
                 "end_ts": WINDOW_END, "weight": 0.4, "is_holdback": True},
                {"campaign_id": "exp_new", "strategy_name": "push_v2", "start_ts": WINDOW_START,
                 "end_ts": WINDOW_END, "weight": 0.3},
            ],
        }
        v2_file.write_text(json.dumps(v2_payload), encoding="utf-8")
        bad_salt_file.write_text(json.dumps({**v2_payload, "layer_salt": "changed-salt"}),
                                 encoding="utf-8")

        buf = io.StringIO()
        with redirect_stdout(buf):
            code1 = cli.main(["allocate", "--db", str(db_file), "--input", str(v1_file)])
        self.assertEqual(code1, 0)
        out1 = json.loads(buf.getvalue())
        self.assertEqual(out1["record"]["edition"], 1)
        self.assertEqual(out1["adjudication"]["migration"]["mode"], "initial")

        # Dry-run v2 first: no edition advance.
        buf = io.StringIO()
        with redirect_stdout(buf):
            dry_code = cli.main(
                ["allocate", "--db", str(db_file), "--input", str(v2_file), "--dry-run"]
            )
        self.assertEqual(dry_code, 0)
        dry_out = json.loads(buf.getvalue())
        self.assertTrue(dry_out["dry_run"])
        self.assertEqual(
            dry_out["adjudication"]["migration"]["stable_campaign_ids"], ["arm_stable"]
        )

        # Real v2 commit.
        buf = io.StringIO()
        with redirect_stdout(buf):
            code2 = cli.main(["allocate", "--db", str(db_file), "--input", str(v2_file)])
        self.assertEqual(code2, 0)
        out2 = json.loads(buf.getvalue())
        self.assertEqual(out2["record"]["edition"], 2)
        self.assertEqual(
            out2["adjudication"]["migration"]["unaffected_evacuated_slots"], 0
        )
        self.assertIsNotNone(
            out2["adjudication"]["migration"]["reader_migration"]
        )

        # Salt swap via CLI -> structured JSON error and exit code 3, edition stays 2.
        buf = io.StringIO()
        with redirect_stdout(buf):
            bad_code = cli.main(["allocate", "--db", str(db_file), "--input", str(bad_salt_file)])
        self.assertEqual(bad_code, 3)
        err_out = json.loads(buf.getvalue())
        self.assertFalse(err_out["ok"])
        self.assertEqual(err_out["error_type"], "ChannelCoordinateFrozenError")
        wal = PushWalStore(db_file)
        current = wal.get_channel_edition("flash_cli_entry")
        self.assertEqual(current["edition"], 2)

    def test_shipped_sticky_rebalance_fixtures_drive_the_entry_contract(self) -> None:
        """The repository sample_data v1/v2 pair demonstrates and verifies the full contract."""
        sample_dir = Path(__file__).resolve().parents[1] / "sample_data"
        db_file = self.tmp_dir / "shipped_ramp.db"
        v1 = sample_dir / "flash_push_sticky_rebalance_v1.json"
        v2 = sample_dir / "flash_push_sticky_rebalance_v2.json"

        buf = io.StringIO()
        with redirect_stdout(buf):
            self.assertEqual(
                cli.main(["allocate", "--db", str(db_file), "--input", str(v1)]), 0
            )
        out1 = json.loads(buf.getvalue())
        self.assertEqual(out1["record"]["edition"], 1)

        buf = io.StringIO()
        with redirect_stdout(buf):
            self.assertEqual(
                cli.main(["allocate", "--db", str(db_file), "--input", str(v2)]), 0
            )
        out2 = json.loads(buf.getvalue())
        self.assertEqual(out2["record"]["edition"], 2)
        migration = out2["adjudication"]["migration"]
        self.assertEqual(migration["mode"], "sticky_minimum_migration")
        self.assertEqual(migration["stable_campaign_ids"], ["stable_strategy_a"])
        self.assertEqual(migration["unaffected_evacuated_slots"], 0)
        self.assertTrue(migration["planner_dp_optimal"])
        self.assertTrue(migration["budget"]["passed"])
        self.assertEqual(
            migration["reader_migration"]["migrated_by_old_campaign"],
            {"control_holdback": 2},
        )
        legacy = out2["adjudication"]["legacy_migration"]
        self.assertEqual(legacy["crossed_rows_blocked"], 1)
        self.assertEqual(legacy["clean_migrated_rows"], 1)
        self.assertEqual(legacy["bucket_incompatible_rows"], 0)

        history = PushWalStore(db_file).list_edition_history("flash_news_ramp")
        self.assertEqual([row["edition"] for row in history], [1, 2])


if __name__ == "__main__":
    unittest.main()
