"""Public service facade for M6 spec_facet_querier."""

from __future__ import annotations

from typing import Any, Mapping, Sequence

from cloud_sku_index.az_attr_indexer.contracts import InvertedShardSnapshot
from cloud_sku_index.capacity_tombstone_gc.service import CapacityTombstoneGcService
from cloud_sku_index.shard_pointer_vault.service import ShardPointerVaultService
from cloud_sku_index.spec_facet_querier.contracts import (
    FacetSearchRequest,
    FacetSearchResponse,
    RankingEvalReport,
)
from cloud_sku_index.spec_facet_querier.rrf_executor import (
    evaluate_ranking_metrics,
    execute_facet_rrf_search,
)


class SpecFacetQuerierService:
    """Serves consistent active-pointer SKU queries with RRF fusion and tombstone exclusion."""

    def __init__(
        self,
        pointer_vault: ShardPointerVaultService,
        tombstone_gc: CapacityTombstoneGcService,
        policy: dict[str, Any],
    ) -> None:
        self.pointer_vault = pointer_vault
        self.tombstone_gc = tombstone_gc
        self.ranking_policy = dict(policy.get("ranking") or {})

    def search(self, request: FacetSearchRequest) -> FacetSearchResponse:
        """Load active shard pointer & tombstones and execute RRF facet search."""
        pointer, envelope = self.pointer_vault.load_active_snapshot(request.namespace)
        shard = InvertedShardSnapshot.from_dict(envelope.payload)
        tombstoned_keys = self.tombstone_gc.get_tombstoned_sku_keys(
            request.namespace,
            generation=pointer.active_generation,
        )
        return execute_facet_rrf_search(
            shard=shard,
            tombstoned_keys=tombstoned_keys,
            request=request,
            ranking_policy=self.ranking_policy,
        )

    def search_payload(self, payload: Mapping[str, Any]) -> FacetSearchResponse:
        """Build FacetSearchRequest from JSON dictionary and execute search."""
        req = FacetSearchRequest(
            namespace=str(payload.get("namespace") or "prod-compute-cn"),
            text=str(payload.get("text") or ""),
            az_filter=str(payload["az_filter"]) if payload.get("az_filter") else None,
            family_filter=str(payload["family_filter"]) if payload.get("family_filter") else None,
            target_specs={
                str(k): float(v)
                for k, v in (payload.get("target_specs") or {}).items()
            },
            min_vcpu=float(payload["min_vcpu"]) if payload.get("min_vcpu") is not None else None,
            min_memory_gib=(
                float(payload["min_memory_gib"]) if payload.get("min_memory_gib") is not None else None
            ),
            max_price_per_hr=(
                float(payload["max_price_per_hr"]) if payload.get("max_price_per_hr") is not None else None
            ),
            top_k=int(payload.get("top_k") or 5),
            exposure_positions={
                str(k): int(v)
                for k, v in (payload.get("exposure_positions") or {}).items()
            },
            lexical_score_scale=float(payload.get("lexical_score_scale") or 1.0),
            spec_score_scale=float(payload.get("spec_score_scale") or 1.0),
        )
        return self.search(req)

    def evaluate_query(
        self,
        retrieved_keys: Sequence[str],
        relevant_keys: Sequence[str],
        exposure_positions: Mapping[str, int] | None = None,
    ) -> RankingEvalReport:
        """Evaluate ranking quality safely on empty positive or empty retrieved sets."""
        return evaluate_ranking_metrics(
            retrieved_keys=retrieved_keys,
            relevant_keys=relevant_keys,
            exposure_positions=exposure_positions,
            ips_gamma=float(self.ranking_policy.get("ips_gamma", 0.7)),
            ips_propensity_floor=float(self.ranking_policy.get("ips_propensity_floor", 0.15)),
        )

    def evaluate_query_suite(self, suite_payload: Mapping[str, Any]) -> dict[str, Any]:
        """Run a batch of facet search queries and aggregate empty-safe evaluation diagnostics."""
        namespace = str(suite_payload.get("namespace") or "prod-compute-cn")
        items = suite_payload.get("queries") or []
        results: list[dict[str, Any]] = []
        empty_positive_total = 0
        empty_hit_total = 0

        for item in items:
            query_body = dict(item)
            query_body.setdefault("namespace", namespace)
            resp = self.search_payload(query_body)
            retrieved = [h.sku_key for h in resp.hits]
            relevant = [str(k) for k in (item.get("relevant_keys") or [])]
            metrics = self.evaluate_query(
                retrieved_keys=retrieved,
                relevant_keys=relevant,
                exposure_positions=item.get("exposure_positions"),
            )
            empty_positive_total += metrics.empty_positive_queries
            if resp.empty_hit:
                empty_hit_total += 1
            results.append(
                {
                    "query_id": str(item.get("query_id") or f"q-{len(results) + 1}"),
                    "response": resp.to_dict(),
                    "metrics": metrics.to_dict(),
                }
            )

        return {
            "namespace": namespace,
            "query_count": len(results),
            "empty_hit_queries": empty_hit_total,
            "empty_positive_queries": empty_positive_total,
            "results": results,
        }
