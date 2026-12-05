"""Explicit data contracts for M6 spec_facet_querier."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class FacetSearchRequest:
    """Query contract for multi-channel RRF search over active compute SKU shards."""

    namespace: str
    text: str = ""
    az_filter: str | None = None
    family_filter: str | None = None
    target_specs: dict[str, float] = field(default_factory=dict)
    min_vcpu: float | None = None
    min_memory_gib: float | None = None
    max_price_per_hr: float | None = None
    top_k: int = 5
    exposure_positions: dict[str, int] = field(default_factory=dict)
    lexical_score_scale: float = 1.0
    spec_score_scale: float = 1.0


@dataclass(frozen=True)
class ChannelScoreBreakdown:
    """Per-channel scores, ranks, and IPS exposure weight for a single hit."""

    lexical_raw: float
    lexical_rank: int | None
    spec_raw: float
    spec_rank: int | None
    rrf_score: float
    ips_weight: float
    debiased_utility: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "lexical_raw": round(self.lexical_raw, 6),
            "lexical_rank": self.lexical_rank,
            "spec_raw": round(self.spec_raw, 6),
            "spec_rank": self.spec_rank,
            "rrf_score": round(self.rrf_score, 8),
            "ips_weight": round(self.ips_weight, 6),
            "debiased_utility": round(self.debiased_utility, 8),
        }


@dataclass(frozen=True)
class SkuHitItem:
    """Single non-tombstoned compute SKU result served under an active shard pointer."""

    rank: int
    sku_key: str
    sku_id: str
    az_code: str
    family: str
    stock_units: int
    raw_specs: dict[str, float]
    scores: ChannelScoreBreakdown

    def to_dict(self) -> dict[str, Any]:
        return {
            "rank": self.rank,
            "sku_key": self.sku_key,
            "sku_id": self.sku_id,
            "az_code": self.az_code,
            "family": self.family,
            "stock_units": self.stock_units,
            "raw_specs": dict(self.raw_specs),
            "scores": self.scores.to_dict(),
        }


@dataclass(frozen=True)
class FacetSearchResponse:
    """Structured search response guaranteeing active-pointer consistency and empty-hit safety."""

    namespace: str
    active_generation: int
    active_shard_id: str
    status_code: str  # OK | EMPTY_ACTIVE_RESULT | ALL_MATCHES_TOMBSTONED
    empty_hit: bool
    total_indexed_docs: int
    excluded_tombstone_count: int
    candidate_count: int
    hits: tuple[SkuHitItem, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "namespace": self.namespace,
            "active_generation": self.active_generation,
            "active_shard_id": self.active_shard_id,
            "status_code": self.status_code,
            "empty_hit": self.empty_hit,
            "total_indexed_docs": self.total_indexed_docs,
            "excluded_tombstone_count": self.excluded_tombstone_count,
            "candidate_count": self.candidate_count,
            "hit_count": len(self.hits),
            "hits": [h.to_dict() for h in self.hits],
        }


@dataclass(frozen=True)
class RankingEvalReport:
    """Safe offline ranking metrics report resilient to empty positive or retrieved sets."""

    status_code: str  # OK | EMPTY_POSITIVE_SET | EMPTY_RETRIEVED_SET | EMPTY_BOTH
    precision_at_k: float
    recall_at_k: float
    f1_at_k: float
    ndcg_at_k: float
    map_score: float
    pr_auc: float
    ips_recall: float
    positive_count: int
    retrieved_count: int
    empty_positive_queries: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "status_code": self.status_code,
            "precision_at_k": round(self.precision_at_k, 6),
            "recall_at_k": round(self.recall_at_k, 6),
            "f1_at_k": round(self.f1_at_k, 6),
            "ndcg_at_k": round(self.ndcg_at_k, 6),
            "map_score": round(self.map_score, 6),
            "pr_auc": round(self.pr_auc, 6),
            "ips_recall": round(self.ips_recall, 6),
            "positive_count": self.positive_count,
            "retrieved_count": self.retrieved_count,
            "empty_positive_queries": self.empty_positive_queries,
        }
