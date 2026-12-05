"""Unit tests for M5 zone_rollback_guard (covers )."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from cloud_sku_index.capacity_tombstone_gc import (
    CapacityTombstoneGcService,
    SkuCapacitySignal,
)
from cloud_sku_index.core.shard_sqlite import (
    ConfigCycleError,
    ShardSqliteStore,
    load_shard_policy,
)
from cloud_sku_index.shard_pointer_vault import (
    PointerCommitRequest,
    ShardPointerVaultService,
)
from cloud_sku_index.zone_rollback_guard import ZoneRollbackGuardService


class TestZoneRollbackGuard(unittest.TestCase):
    """Verify M5 atomic rollback, DAG cycle guard, and fingerprint cache invalidation."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.store = ShardSqliteStore(Path(self.tmp.name) / "rollback.db")
        self.policy = load_shard_policy()
        self.vault = ShardPointerVaultService(self.store)
        self.tomb = CapacityTombstoneGcService(self.store, self.vault, self.policy)
        self.guard = ZoneRollbackGuardService(self.store, self.vault, self.tomb, self.policy)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _seed_two_generations(self) -> None:
        docs_g1 = {
            f"cn-east-1a::sku-{i}": {"sku_key": f"cn-east-1a::sku-{i}", "az_code": "cn-east-1a", "stock_units": 10}
            for i in range(1, 5)
        }
        docs_g2 = dict(docs_g1)
        docs_g2["cn-east-1b::sku-5"] = {"sku_key": "cn-east-1b::sku-5", "az_code": "cn-east-1b", "stock_units": 0}
        self.vault.commit_generation(
            PointerCommitRequest("prod-compute-cn", 1, "shard-g1", 0, "fp-g1", {"documents": docs_g1}, len(docs_g1))
        )
        self.vault.commit_generation(
            PointerCommitRequest("prod-compute-cn", 2, "shard-g2", 1, "fp-g2", {"documents": docs_g2}, len(docs_g2))
        )

    def test_upstream_config_change_invalidates_cached_artifact(self) -> None:
        """Mutating upstream config hyper-parameter rejects stale cache and recomputes."""
        self._seed_two_generations()
        calls = {"count": 0}

        def compute_artifact(tag: str) -> dict:
            calls["count"] += 1
            return {"tag": tag, "run": calls["count"]}

        cfg_v1 = {"code_version": "0.1.0", "bucket_edges": {"vcpu": [4, 16, 64]}, "rrf_k": 60}
        cfg_v2 = {"code_version": "0.1.0", "bucket_edges": {"vcpu": [4, 32, 128]}, "rrf_k": 60}

        val1, res1 = self.guard.get_or_compute_cached_artifact(
            "prod-compute-cn", "norm_cache", lambda: compute_artifact("v1"), upstream_config=cfg_v1
        )
        self.assertFalse(res1.hit)
        self.assertEqual(res1.status_code, "CACHE_MISS")

        val2, res2 = self.guard.get_or_compute_cached_artifact(
            "prod-compute-cn", "norm_cache", lambda: compute_artifact("v1-again"), upstream_config=cfg_v1
        )
        self.assertTrue(res2.hit)
        self.assertEqual(res2.status_code, "CACHE_HIT")
        self.assertEqual(val2, val1)
        self.assertEqual(calls["count"], 1)

        val3, res3 = self.guard.get_or_compute_cached_artifact(
            "prod-compute-cn", "norm_cache", lambda: compute_artifact("v2"), upstream_config=cfg_v2
        )
        self.assertFalse(res3.hit)
        self.assertEqual(res3.status_code, "CACHE_STALE_INVALIDATED")
        self.assertEqual(val3["tag"], "v2")
        self.assertEqual(calls["count"], 2)

    def test_stage_dag_cycle_detection_rejects_cyclic_graph(self) -> None:
        """Stage DAG validation raises ConfigCycleError with explicit cycle path on cycles."""
        cyclic = {
            "intake": ("ledger",),
            "indexer": ("intake",),
            "ledger": ("indexer",),
        }
        with self.assertRaises(ConfigCycleError) as ctx:
            self.guard.verify_stage_dag(cyclic)
        self.assertGreaterEqual(len(ctx.exception.cycle_path), 3)
        self.assertEqual(ctx.exception.cycle_path[0], ctx.exception.cycle_path[-1])

        order = self.guard.verify_stage_dag()
        self.assertEqual(order[0], "intake_stream")
        self.assertLess(order.index("pointer_commit"), order.index("rrf_facet_query"))

    def test_tombstone_change_invalidates_cached_artifact(self) -> None:
        """Adding a tombstone changes generation digest and invalidates downstream cache."""
        self._seed_two_generations()
        cfg = {"code_version": "0.1.0", "rrf_k": 60}
        self.guard.get_or_compute_cached_artifact(
            "prod-compute-cn", "query_plan", lambda: {"plan": 1}, upstream_config=cfg
        )
        self.tomb.apply_signals(
            "prod-compute-cn",
            [SkuCapacitySignal("cn-east-1b::sku-5", "cn-east-1b", "sku-5", stock_units=0, op_type="SOLDOUT")],
            generation=2,
        )
        val, res = self.guard.get_or_compute_cached_artifact(
            "prod-compute-cn", "query_plan", lambda: {"plan": 2}, upstream_config=cfg
        )
        self.assertEqual(res.status_code, "CACHE_STALE_INVALIDATED")
        self.assertEqual(val["plan"], 2)

    def test_excessive_soldout_ratio_triggers_atomic_rollback_and_cache_purge(self) -> None:
        """Breaching max_soldout_ratio rolls back pointer to gen 1 and purges namespace cache."""
        self._seed_two_generations()
        self.guard.get_or_compute_cached_artifact(
            "prod-compute-cn", "k1", lambda: {"ok": True}
        )
        self.assertEqual(self.guard.cache.size("prod-compute-cn"), 1)

        signals = [
            SkuCapacitySignal(f"cn-east-1a::sku-{i}", "cn-east-1a", f"sku-{i}", stock_units=0, op_type="SOLDOUT")
            for i in range(1, 4)
        ]
        self.tomb.apply_signals("prod-compute-cn", signals, generation=2)
        result = self.guard.evaluate_and_rollback_if_needed("prod-compute-cn", canary_probe_ok=True)

        self.assertTrue(result.rolled_back)
        self.assertEqual(result.from_generation, 2)
        self.assertEqual(result.active_generation, 1)
        self.assertEqual(result.cache_invalidated_count, 1)
        self.assertEqual(self.guard.cache.size("prod-compute-cn"), 0)
        assert result.audit_event is not None
        self.assertEqual(len(self.guard.list_rollback_events("prod-compute-cn")), 1)

    def test_healthy_release_does_not_rollback(self) -> None:
        """Healthy release within soldout and canary bounds keeps current generation active."""
        self._seed_two_generations()
        result = self.guard.evaluate_and_rollback_if_needed("prod-compute-cn", canary_probe_ok=True)
        self.assertFalse(result.rolled_back)
        self.assertEqual(result.active_generation, 2)
        self.assertIsNone(result.audit_event)

    def test_canary_failure_forces_rollback_even_with_low_soldout_ratio(self) -> None:
        """Canary probe failure triggers atomic pointer revert to prior generation."""
        self._seed_two_generations()
        result = self.guard.evaluate_and_rollback_if_needed("prod-compute-cn", canary_probe_ok=False)
        self.assertTrue(result.rolled_back)
        self.assertEqual(result.active_generation, 1)
        self.assertIn("CANARY_PROBE_FAILED", result.assessment.trigger_reasons)


if __name__ == "__main__":
    unittest.main()
