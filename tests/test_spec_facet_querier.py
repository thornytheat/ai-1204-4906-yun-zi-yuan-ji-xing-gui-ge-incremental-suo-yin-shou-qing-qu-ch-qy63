"""Unit tests for M6 spec_facet_querier (covers  and )."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from cloud_sku_index.az_attr_indexer import AzAttrIndexerService
from cloud_sku_index.capacity_tombstone_gc import (
    CapacityTombstoneGcService,
    SkuCapacitySignal,
)
from cloud_sku_index.core.shard_sqlite import ShardSqliteStore, load_shard_policy
from cloud_sku_index.flavor_stream_intake import FlavorDeltaEvent, ReservationWindow
from cloud_sku_index.shard_pointer_vault import (
    PointerCommitRequest,
    ShardPointerVaultService,
)
from cloud_sku_index.spec_facet_querier import (
    FacetSearchRequest,
    SpecFacetQuerierService,
)


def _ev(
    sku_id: str,
    az: str,
    family: str,
    vcpu: float,
    mem: float,
    nvme: float,
    net: float,
    price: float,
    tags: tuple[str, ...],
) -> FlavorDeltaEvent:
    return FlavorDeltaEvent(
        event_id=f"e-{az}-{sku_id}",
        sku_id=sku_id,
        az_code=az,
        sku_key=f"{az}::{sku_id}",
        family=family,
        vcpu=vcpu,
        memory_gib=mem,
        nvme_gb=nvme,
        net_gbps=net,
        price_per_hr=price,
        stock_units=12,
        op_type="UPSERT",
        event_ts=1764840100,
        window=ReservationWindow(1764840000, 1764840300),
        tags=tags,
    )


class TestSpecFacetQuerier(unittest.TestCase):
    """Verify M6 RRF scale invariance, IPS debiasing, tombstone exclusion, and empty-hit safety."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.store = ShardSqliteStore(Path(self.tmp.name) / "query.db")
        self.policy = load_shard_policy()
        self.indexer = AzAttrIndexerService(self.policy)
        self.vault = ShardPointerVaultService(self.store)
        self.tomb = CapacityTombstoneGcService(self.store, self.vault, self.policy)
        self.querier = SpecFacetQuerierService(self.vault, self.tomb, self.policy)

        events = {
            "cn-east-1a::ecs.gn8v.8xlarge": _ev("ecs.gn8v.8xlarge", "cn-east-1a", "gpu-gn8v", 64, 512, 3840, 200, 12.8, ("gpu", "h100", "training", "rdma")),
            "cn-east-1a::ecs.gn8v.16xlarge": _ev("ecs.gn8v.16xlarge", "cn-east-1a", "gpu-gn8v", 128, 1024, 7680, 400, 24.5, ("gpu", "h100", "nvlink", "training")),
            "cn-east-1b::ecs.gn8v.8xlarge": _ev("ecs.gn8v.8xlarge", "cn-east-1b", "gpu-gn8v", 64, 512, 3840, 200, 12.6, ("gpu", "h100", "inference")),
            "cn-north-2a::ecs.i4g.4xlarge": _ev("ecs.i4g.4xlarge", "cn-north-2a", "storage-i4g", 16, 128, 7680, 40, 1.35, ("nvme", "olap", "arm")),
        }
        shard = self.indexer.build_shard(events, namespace="prod-compute-cn", generation=1)
        self.vault.commit_generation(
            PointerCommitRequest(
                namespace="prod-compute-cn",
                generation=1,
                shard_id=shard.shard_id,
                expected_version=0,
                config_fingerprint=shard.config_fingerprint,
                shard_payload=shard.to_dict(),
                doc_count=len(shard.documents),
            )
        )

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_rrf_rank_fusion_invariant_to_channel_score_scaling(self) -> None:
        """Scaling lexical or spec raw scores by 1000x does not change RRF rank order or scores."""
        base_req = FacetSearchRequest(
            namespace="prod-compute-cn",
            text="gpu h100 training",
            target_specs={"vcpu": 64, "memory_gib": 512, "nvme_gb": 3840, "net_gbps": 200, "price_per_hr": 13.0},
            top_k=4,
            lexical_score_scale=1.0,
            spec_score_scale=1.0,
        )
        scaled_lex_req = FacetSearchRequest(
            namespace="prod-compute-cn",
            text="gpu h100 training",
            target_specs={"vcpu": 64, "memory_gib": 512, "nvme_gb": 3840, "net_gbps": 200, "price_per_hr": 13.0},
            top_k=4,
            lexical_score_scale=1000.0,
            spec_score_scale=1.0,
        )
        scaled_spec_req = FacetSearchRequest(
            namespace="prod-compute-cn",
            text="gpu h100 training",
            target_specs={"vcpu": 64, "memory_gib": 512, "nvme_gb": 3840, "net_gbps": 200, "price_per_hr": 13.0},
            top_k=4,
            lexical_score_scale=1.0,
            spec_score_scale=5000.0,
        )

        r_base = self.querier.search(base_req)
        r_lex = self.querier.search(scaled_lex_req)
        r_spec = self.querier.search(scaled_spec_req)

        self.assertEqual([h.sku_key for h in r_base.hits], [h.sku_key for h in r_lex.hits])
        self.assertEqual([h.sku_key for h in r_base.hits], [h.sku_key for h in r_spec.hits])
        for h0, h1, h2 in zip(r_base.hits, r_lex.hits, r_spec.hits):
            self.assertAlmostEqual(h0.scores.rrf_score, h1.scores.rrf_score, places=10)
            self.assertAlmostEqual(h0.scores.rrf_score, h2.scores.rrf_score, places=10)

    def test_ips_exposure_debiasing_promotes_underexposed_tail_item(self) -> None:
        """IPS inverse propensity weighting lifts high-relevance tail SKU exposed at lower slot."""
        req_plain = FacetSearchRequest(
            namespace="prod-compute-cn",
            text="gpu h100 training",
            az_filter="cn-east-1a",
            target_specs={"vcpu": 96, "memory_gib": 768},
            top_k=2,
        )
        plain_resp = self.querier.search(req_plain)
        self.assertEqual(len(plain_resp.hits), 2)
        second_key = plain_resp.hits[1].sku_key
        first_key = plain_resp.hits[0].sku_key

        req_ips = FacetSearchRequest(
            namespace="prod-compute-cn",
            text="gpu h100 training",
            az_filter="cn-east-1a",
            target_specs={"vcpu": 96, "memory_gib": 768},
            top_k=2,
            exposure_positions={first_key: 1, second_key: 12},
        )
        ips_resp = self.querier.search(req_ips)
        self.assertEqual(ips_resp.hits[0].sku_key, second_key)
        self.assertGreater(ips_resp.hits[0].scores.ips_weight, ips_resp.hits[1].scores.ips_weight)

    def test_zero_hit_query_returns_safe_status_code(self) -> None:
        """Query matching zero active SKUs returns EMPTY_ACTIVE_RESULT without exception."""
        resp = self.querier.search(
            FacetSearchRequest(
                namespace="prod-compute-cn",
                text="quantum photonic",
                az_filter="cn-mars-9z",
                top_k=5,
            )
        )
        self.assertTrue(resp.empty_hit)
        self.assertEqual(resp.status_code, "EMPTY_ACTIVE_RESULT")
        self.assertEqual(resp.hits, ())

    def test_empty_positive_and_empty_retrieved_metrics_no_zero_division(self) -> None:
        """Evaluating empty positive set or empty retrieved list avoids 0/0 and returns explicit code."""
        m_empty_pos = self.querier.evaluate_query(
            retrieved_keys=["cn-east-1a::ecs.gn8v.8xlarge"],
            relevant_keys=[],
        )
        self.assertEqual(m_empty_pos.status_code, "EMPTY_POSITIVE_SET")
        self.assertEqual(m_empty_pos.ndcg_at_k, 0.0)
        self.assertEqual(m_empty_pos.map_score, 0.0)
        self.assertEqual(m_empty_pos.empty_positive_queries, 1)

        m_empty_ret = self.querier.evaluate_query(
            retrieved_keys=[],
            relevant_keys=["cn-east-1a::ecs.gn8v.8xlarge"],
        )
        self.assertEqual(m_empty_ret.status_code, "EMPTY_RETRIEVED_SET")
        self.assertEqual(m_empty_ret.f1_at_k, 0.0)
        self.assertEqual(m_empty_ret.pr_auc, 0.0)

        m_both = self.querier.evaluate_query(retrieved_keys=[], relevant_keys=[])
        self.assertEqual(m_both.status_code, "EMPTY_BOTH")
        self.assertEqual(m_both.empty_positive_queries, 1)

    def test_tombstoned_soldout_az_sku_never_returned_as_zombie(self) -> None:
        """Tombstoning all matching SKUs in an AZ excludes zombies and returns ALL_MATCHES_TOMBSTONED."""
        self.tomb.apply_signals(
            "prod-compute-cn",
            [
                SkuCapacitySignal(
                    "cn-east-1b::ecs.gn8v.8xlarge",
                    "cn-east-1b",
                    "ecs.gn8v.8xlarge",
                    stock_units=0,
                    op_type="SOLDOUT",
                )
            ],
            generation=1,
        )
        resp_az = self.querier.search(
            FacetSearchRequest(namespace="prod-compute-cn", text="gpu h100", az_filter="cn-east-1b", top_k=5)
        )
        self.assertTrue(resp_az.empty_hit)
        self.assertEqual(resp_az.status_code, "ALL_MATCHES_TOMBSTONED")
        self.assertEqual(resp_az.excluded_tombstone_count, 1)

        resp_all = self.querier.search(
            FacetSearchRequest(namespace="prod-compute-cn", text="gpu h100", top_k=5)
        )
        returned_keys = {h.sku_key for h in resp_all.hits}
        self.assertNotIn("cn-east-1b::ecs.gn8v.8xlarge", returned_keys)

    def test_ranking_metrics_on_valid_positive_hits(self) -> None:
        """Valid non-empty hits produce exact Precision, Recall, NDCG, mAP, and PR-AUC."""
        metrics = self.querier.evaluate_query(
            retrieved_keys=[
                "cn-east-1a::ecs.gn8v.8xlarge",
                "cn-north-2a::ecs.i4g.4xlarge",
                "cn-east-1a::ecs.gn8v.16xlarge",
            ],
            relevant_keys=[
                "cn-east-1a::ecs.gn8v.8xlarge",
                "cn-east-1a::ecs.gn8v.16xlarge",
            ],
        )
        self.assertEqual(metrics.status_code, "OK")
        self.assertAlmostEqual(metrics.recall_at_k, 1.0, places=6)
        self.assertAlmostEqual(metrics.precision_at_k, 2.0 / 3.0, places=6)
        self.assertGreater(metrics.ndcg_at_k, 0.85)
        self.assertGreater(metrics.pr_auc, 0.7)


if __name__ == "__main__":
    unittest.main()
