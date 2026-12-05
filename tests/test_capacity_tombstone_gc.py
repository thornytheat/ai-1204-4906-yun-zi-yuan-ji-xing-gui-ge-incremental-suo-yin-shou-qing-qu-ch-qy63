"""Unit tests for M3 capacity_tombstone_gc (covers )."""

from __future__ import annotations

import random
import tempfile
import unittest
from pathlib import Path

from cloud_sku_index.capacity_tombstone_gc import (
    CapacityTombstoneGcService,
    SkuCapacitySignal,
    TombstoneRule,
)
from cloud_sku_index.core.shard_sqlite import ShardSqliteStore, load_shard_policy
from cloud_sku_index.shard_pointer_vault import PointerCommitRequest, ShardPointerVaultService


class TestCapacityTombstoneGc(unittest.TestCase):
    """Verify M3 priority rule arbitration, SQLite WAL persistence, and GC safety."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.store = ShardSqliteStore(Path(self.tmp.name) / "tombstone.db")
        self.policy = load_shard_policy()
        self.vault = ShardPointerVaultService(self.store)
        self.gc_svc = CapacityTombstoneGcService(self.store, self.vault, self.policy)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _commit_gen(self, gen: int, expected_ver: int) -> None:
        self.vault.commit_generation(
            PointerCommitRequest(
                namespace="prod-compute-cn",
                generation=gen,
                shard_id=f"shard-g{gen}",
                expected_version=expected_ver,
                config_fingerprint=f"fp-{gen}",
                shard_payload={"documents": {}},
                doc_count=0,
            )
        )

    def test_multi_rule_priority_order_invariance(self) -> None:
        """Shuffling rule registration order never alters winning action or conflict report."""
        signal = SkuCapacitySignal(
            sku_key="cn-east-1a::ecs.c8a.4xlarge",
            az_code="cn-east-1a",
            sku_id="ecs.c8a.4xlarge",
            stock_units=2,
            op_type="UPSERT",
            az_health="OUTAGE",
            reserved_pool=True,
            drain_flag=True,
        )
        base_rules = list(self.gc_svc.rules)
        baseline = self.gc_svc.evaluate_signal(signal, rules_override=base_rules)
        self.assertEqual(baseline.winning_action, "TOMBSTONE")
        self.assertEqual(baseline.winning_rule_id, "R-AZ-OUTAGE")
        self.assertTrue(baseline.has_conflict)
        self.assertIn("PROTECT", baseline.conflict_actions)
        self.assertIn("TOMBSTONE", baseline.conflict_actions)

        rng = random.Random(4906)
        for _ in range(10):
            shuffled = list(base_rules)
            rng.shuffle(shuffled)
            decision = self.gc_svc.evaluate_signal(signal, rules_override=shuffled)
            self.assertEqual(decision, baseline)

    def test_reserved_pool_protect_beats_drain_when_az_healthy(self) -> None:
        """Priority 80 PROTECT overrides priority 50 DRAIN when AZ is HEALTHY and stock > 0."""
        signal = SkuCapacitySignal(
            sku_key="cn-east-1a::ecs.gn8v.8xlarge",
            az_code="cn-east-1a",
            sku_id="ecs.gn8v.8xlarge",
            stock_units=5,
            op_type="UPSERT",
            az_health="HEALTHY",
            reserved_pool=True,
            drain_flag=True,
        )
        reversed_rules = list(reversed(self.gc_svc.rules))
        d_fwd = self.gc_svc.evaluate_signal(signal)
        d_rev = self.gc_svc.evaluate_signal(signal, rules_override=reversed_rules)
        self.assertEqual(d_fwd, d_rev)
        self.assertEqual(d_fwd.winning_action, "PROTECT")
        self.assertEqual(d_fwd.winning_rule_id, "R-RESERVED-PROTECT")
        self.assertTrue(d_fwd.has_conflict)

    def test_priority_tie_breaker_deterministic_by_rule_id(self) -> None:
        """Equal priority rules break ties deterministically by lexicographical rule_id."""
        r_a = TombstoneRule("R-01-ALPHA", "alpha", priority=75, action="PROTECT", condition="drain_flag == True")
        r_b = TombstoneRule("R-02-BETA", "beta", priority=75, action="TOMBSTONE", condition="drain_flag == True")
        sig = SkuCapacitySignal("cn-east-1a::sku-tie", "cn-east-1a", "sku-tie", stock_units=5, drain_flag=True)

        d1 = self.gc_svc.evaluate_signal(sig, rules_override=[r_a, r_b])
        d2 = self.gc_svc.evaluate_signal(sig, rules_override=[r_b, r_a])
        self.assertEqual(d1, d2)
        self.assertEqual(d1.winning_rule_id, "R-01-ALPHA")
        self.assertEqual(d1.winning_action, "PROTECT")

    def test_tombstones_persisted_to_sqlite_wal_bound_to_active_generation(self) -> None:
        """Applying sold-out signals binds persisted tombstones strictly to the active generation."""
        self._commit_gen(gen=1, expected_ver=0)
        signals = [
            SkuCapacitySignal("cn-east-1b::ecs.gn8v.8xlarge", "cn-east-1b", "ecs.gn8v.8xlarge", stock_units=0, op_type="SOLDOUT"),
            SkuCapacitySignal("cn-east-1a::ecs.g8i.2xlarge", "cn-east-1a", "ecs.g8i.2xlarge", stock_units=20, op_type="UPSERT"),
        ]
        report = self.gc_svc.apply_signals("prod-compute-cn", signals)
        self.assertEqual(report.generation, 1)
        self.assertEqual(report.tombstoned_keys, ("cn-east-1b::ecs.gn8v.8xlarge",))
        active_keys = self.gc_svc.get_tombstoned_sku_keys("prod-compute-cn", generation=1)
        self.assertEqual(active_keys, frozenset({"cn-east-1b::ecs.gn8v.8xlarge"}))
        self.assertEqual(self.gc_svc.get_tombstoned_sku_keys("prod-compute-cn", generation=2), frozenset())

    def test_gc_sweep_reclaims_old_generations_but_protects_active(self) -> None:
        """GC reclaims tombstones older than retention cutoff and never reclaims active generation."""
        self._commit_gen(gen=1, expected_ver=0)
        self.gc_svc.apply_signals(
            "prod-compute-cn",
            [SkuCapacitySignal("cn-east-1a::sku-old", "cn-east-1a", "sku-old", stock_units=0, op_type="SOLDOUT")],
            generation=1,
        )
        self._commit_gen(gen=2, expected_ver=1)
        self._commit_gen(gen=3, expected_ver=2)
        self.gc_svc.apply_signals(
            "prod-compute-cn",
            [SkuCapacitySignal("cn-east-1a::sku-cur", "cn-east-1a", "sku-cur", stock_units=0, op_type="SOLDOUT")],
            generation=3,
        )

        sweep = self.gc_svc.run_gc_sweep("prod-compute-cn", retain_generations=1)
        self.assertEqual(sweep.active_generation, 3)
        self.assertEqual(sweep.reclaimed_count, 1)
        self.assertEqual(sweep.remaining_active_count, 1)
        self.assertEqual(self.gc_svc.get_tombstoned_sku_keys("prod-compute-cn", generation=1), frozenset())
        self.assertEqual(self.gc_svc.get_tombstoned_sku_keys("prod-compute-cn", generation=3), frozenset({"cn-east-1a::sku-cur"}))

    def test_tombstone_digest_changes_when_tombstone_set_updates(self) -> None:
        """Generation tombstone digest changes deterministically whenever tombstones are added."""
        self._commit_gen(gen=1, expected_ver=0)
        d0 = self.gc_svc.get_tombstone_digest("prod-compute-cn", generation=1)
        self.gc_svc.apply_signals(
            "prod-compute-cn",
            [SkuCapacitySignal("cn-east-1b::sku-z", "cn-east-1b", "sku-z", stock_units=0, op_type="SOLDOUT")],
            generation=1,
        )
        d1 = self.gc_svc.get_tombstone_digest("prod-compute-cn", generation=1)
        self.assertNotEqual(d0, d1)
        self.assertEqual(d1, self.gc_svc.get_tombstone_digest("prod-compute-cn", generation=1))


if __name__ == "__main__":
    unittest.main()
