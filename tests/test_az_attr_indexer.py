"""Unit tests for M2 az_attr_indexer (covers )."""

from __future__ import annotations

import math
import unittest

from cloud_sku_index.az_attr_indexer import AzAttrIndexerService, InvertedShardSnapshot
from cloud_sku_index.core.shard_sqlite import load_shard_policy
from cloud_sku_index.flavor_stream_intake import FlavorDeltaEvent, ReservationWindow


def _make_event(
    sku_id: str,
    az_code: str,
    family: str = "gpu-gn8v",
    vcpu: float = 16.0,
    memory_gib: float = 64.0,
    nvme_gb: float = 1000.0,
    net_gbps: float = 25.0,
    price_per_hr: float = 1.5,
    tags: tuple[str, ...] = ("gpu", "h100"),
) -> FlavorDeltaEvent:
    return FlavorDeltaEvent(
        event_id=f"ev-{az_code}-{sku_id}",
        sku_id=sku_id,
        az_code=az_code,
        sku_key=f"{az_code}::{sku_id}",
        family=family,
        vcpu=vcpu,
        memory_gib=memory_gib,
        nvme_gb=nvme_gb,
        net_gbps=net_gbps,
        price_per_hr=price_per_hr,
        stock_units=10,
        op_type="UPSERT",
        event_ts=1764840100,
        window=ReservationWindow(1764840000, 1764840300),
        tags=tags,
    )


class TestAzAttrIndexer(unittest.TestCase):
    """Verify M2 inverted shard construction and Welford normalization stability."""

    def setUp(self) -> None:
        self.policy = load_shard_policy()
        self.indexer = AzAttrIndexerService(self.policy)

    def test_welford_large_offset_no_catastrophic_cancellation(self) -> None:
        """Large offset 1e7 + tiny perturbation yields accurate non-negative Welford variance."""
        offset = 1e7
        deltas = [1e-3, 2e-3, 3e-3, 4e-3]
        events = {
            f"cn-east-1a::sku-{i}": _make_event(
                f"sku-{i}",
                "cn-east-1a",
                vcpu=8.0 * (i + 1),
                memory_gib=32.0 * (i + 1),
                nvme_gb=offset + d,
                net_gbps=25.0 * (i + 1),
                price_per_hr=1.0 + 0.5 * i,
            )
            for i, d in enumerate(deltas)
        }
        shard = self.indexer.build_shard(events, namespace="prod-compute-cn", generation=1)
        nvme_stat = shard.welford_stats["nvme_gb"]
        expected_var = 1.25e-6  # population variance of [1e-3, 2e-3, 3e-3, 4e-3]
        self.assertGreaterEqual(nvme_stat.variance, 0.0)
        self.assertAlmostEqual(nvme_stat.variance, expected_var, places=9)
        self.assertFalse(nvme_stat.is_constant)
        for doc in shard.documents.values():
            for val in doc.norm_vector.values():
                self.assertTrue(math.isfinite(val))

    def test_welford_zero_variance_constant_feature_guard(self) -> None:
        """Constant feature across all SKUs never divides by zero or produces NaN/Inf."""
        events = {
            "cn-west-4a::sku-c1": _make_event("sku-c1", "cn-west-4a", vcpu=16, memory_gib=64, nvme_gb=500, net_gbps=25, price_per_hr=1.0),
            "cn-west-4a::sku-c2": _make_event("sku-c2", "cn-west-4a", vcpu=16, memory_gib=64, nvme_gb=500, net_gbps=25, price_per_hr=1.0),
            "cn-west-4a::sku-c3": _make_event("sku-c3", "cn-west-4a", vcpu=16, memory_gib=64, nvme_gb=500, net_gbps=25, price_per_hr=1.0),
        }
        shard = self.indexer.build_shard(events, namespace="prod-compute-cn", generation=1)
        self.assertEqual(set(shard.constant_features), set(shard.feature_fields))
        for stat in shard.welford_stats.values():
            self.assertTrue(stat.is_constant)
            self.assertGreater(stat.std_safe, 0.0)
        for doc in shard.documents.values():
            for val in doc.norm_vector.values():
                self.assertEqual(val, 0.0)

    def test_inverted_postings_and_az_family_facets(self) -> None:
        """Inverted postings index lexical tokens, az/family facets, tags, and numeric buckets."""
        e1 = _make_event("ecs.gn8v.8xlarge", "cn-east-1a", family="gpu-gn8v", vcpu=64, memory_gib=512, nvme_gb=3840, net_gbps=200, tags=("gpu", "h100"))
        e2 = _make_event("ecs.i4g.4xlarge", "cn-north-2a", family="storage-i4g", vcpu=16, memory_gib=128, nvme_gb=7680, net_gbps=40, tags=("nvme", "olap"))
        shard = self.indexer.build_shard({e1.sku_key: e1, e2.sku_key: e2}, namespace="prod-compute-cn", generation=2)

        self.assertIn("az:cn-east-1a", shard.postings)
        self.assertIn(e1.sku_key, shard.postings["tag:h100"])
        self.assertIn(e2.sku_key, shard.postings["family:storage-i4g"])
        self.assertEqual(shard.az_sku_index["cn-east-1a"], (e1.sku_key,))
        self.assertEqual(shard.family_sku_index["storage-i4g"], (e2.sku_key,))
        self.assertIn("bucket:vcpu:64.0_128.0", shard.postings)

    def test_shard_serialization_roundtrip_exact(self) -> None:
        """InvertedShardSnapshot survives dict roundtrip with identical stats and postings."""
        e1 = _make_event("sku-1", "cn-east-1a", vcpu=8, memory_gib=32)
        e2 = _make_event("sku-2", "cn-east-1b", vcpu=32, memory_gib=128)
        shard = self.indexer.build_shard({e1.sku_key: e1, e2.sku_key: e2}, namespace="prod-compute-cn", generation=3)
        restored = self.indexer.deserialize_shard(shard.to_dict())
        self.assertIsInstance(restored, InvertedShardSnapshot)
        self.assertEqual(restored.shard_id, shard.shard_id)
        self.assertEqual(restored.config_fingerprint, shard.config_fingerprint)
        self.assertEqual(restored.postings, shard.postings)
        self.assertEqual(restored.documents.keys(), shard.documents.keys())

    def test_config_fingerprint_changes_on_bucket_or_eps_override(self) -> None:
        """Changing upstream bucket_edges or eps alters config_fingerprint deterministically."""
        fp_default = self.indexer.compute_config_fingerprint("prod-compute-cn")
        fp_eps = self.indexer.compute_config_fingerprint(
            "prod-compute-cn",
            policy_override={"normalization": {"eps": 1e-6, "feature_fields": self.policy["normalization"]["feature_fields"]}},
        )
        self.assertNotEqual(fp_default, fp_eps)
        self.assertEqual(fp_default, self.indexer.compute_config_fingerprint("prod-compute-cn"))

    def test_empty_catalog_builds_valid_shard_without_division_error(self) -> None:
        """Building a shard with zero events produces empty postings and zero avg_doc_len safely."""
        shard = self.indexer.build_shard({}, namespace="prod-compute-cn", generation=1)
        self.assertEqual(len(shard.documents), 0)
        self.assertEqual(shard.avg_doc_len, 0.0)
        self.assertEqual(len(shard.postings), 0)


if __name__ == "__main__":
    unittest.main()
