"""Explicit data contracts for M6 spec_facet_querier."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping


@dataclass(frozen=True)
class ExposureObservation:
    """One historical exposure evidence record.

    A record asserts that ``sku_key`` was rendered at 1-based ``position`` for a
    query scope inside ``session_id`` under shard ``generation``. Repeated rows
    for the same ``(session_id, query scope, sku_key)`` are collapsed to a
    single evidence unit during adjudication so repeated query executions in
    one session can never double-weight a model.
    """

    sku_key: str
    position: int
    session_id: str = ""
    generation: int | None = None
    query_ref: str | None = None
    event_id: str | None = None
    observed_at: str | None = None
    origin: str = "inline"

    def to_dict(self) -> dict[str, Any]:
        return {
            "sku_key": self.sku_key,
            "position": self.position,
            "session_id": self.session_id,
            "generation": self.generation,
            "query_ref": self.query_ref,
            "event_id": self.event_id,
            "observed_at": self.observed_at,
            "origin": self.origin,
        }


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
    # --- Historical exposure evidence adjudication (ranking receipt) ---
    session_id: str | None = None
    # Accepts ExposureObservation instances or raw JSON mapping records.
    exposure_evidence: tuple[Any, ...] = field(default_factory=tuple)
    # Parse/rejection diagnostics carried from the JSON payload layer.
    evidence_quarantine: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    # Per-request policy overrides merged on top of config ``ranking.evidence_weighting``.
    evidence_policy_overrides: Mapping[str, Any] | None = None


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
class EvidenceWeightRow:
    """Per-SKU evidence calibration row exposed inside the ranking receipt."""

    sku_key: str
    session_units: int
    distinct_sessions: int
    positions: tuple[int, ...]
    position_median: float
    reliability_alpha: float
    raw_ips_weight: float
    shrunk_weight: float
    applied_weight: float
    generation: int | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "sku_key": self.sku_key,
            "session_units": self.session_units,
            "distinct_sessions": self.distinct_sessions,
            "positions": list(self.positions),
            "position_median": round(self.position_median, 6),
            "reliability_alpha": round(self.reliability_alpha, 6),
            "raw_ips_weight": round(self.raw_ips_weight, 6),
            "shrunk_weight": round(self.shrunk_weight, 6),
            "applied_weight": round(self.applied_weight, 6),
            "generation": self.generation,
        }


@dataclass(frozen=True)
class ReceiptRankingRow:
    """One final ranking row with the exact scores a verifier can recompute."""

    rank: int
    sku_key: str
    rrf_score: float
    lexical_rank: int | None
    spec_rank: int | None
    applied_evidence_weight: float
    final_utility: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "rank": self.rank,
            "sku_key": self.sku_key,
            "rrf_score": round(self.rrf_score, 8),
            "lexical_rank": self.lexical_rank,
            "spec_rank": self.spec_rank,
            "applied_evidence_weight": round(self.applied_evidence_weight, 6),
            "final_utility": round(self.final_utility, 8),
        }


@dataclass(frozen=True)
class RankingReceipt:
    """Verifiable ranking receipt recording the evidence-weight adjudication.

    ``receipt_sha256`` is a deterministic digest over the canonical JSON of the
    whole receipt except ``receipt_sha256`` itself and the wall-clock
    ``generated_at`` metadata. ``verify_ranking_receipt`` recomputes the digest
    and re-checks weight arithmetic, gate consistency, and ranking order.
    """

    receipt_id: str
    receipt_version: str
    scheme: str
    namespace: str
    query_text: str
    query_fingerprint: str
    active_generation: int
    active_shard_id: str
    generated_at: str
    evidence_mode: str
    correction_enabled: bool
    decision_code: str
    decision_message: str
    decision_basis: dict[str, Any]
    calibration: dict[str, Any]
    session_dedup: dict[str, Any]
    generation_scope: dict[str, Any]
    evidence_rows: tuple[EvidenceWeightRow, ...]
    ranking_rows: tuple[ReceiptRankingRow, ...]
    receipt_sha256: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "receipt_id": self.receipt_id,
            "receipt_version": self.receipt_version,
            "scheme": self.scheme,
            "namespace": self.namespace,
            "query_text": self.query_text,
            "query_fingerprint": self.query_fingerprint,
            "active_generation": self.active_generation,
            "active_shard_id": self.active_shard_id,
            "generated_at": self.generated_at,
            "evidence_mode": self.evidence_mode,
            "correction_enabled": self.correction_enabled,
            "decision_code": self.decision_code,
            "decision_message": self.decision_message,
            "decision_basis": dict(self.decision_basis),
            "calibration": dict(self.calibration),
            "session_dedup": dict(self.session_dedup),
            "generation_scope": dict(self.generation_scope),
            "evidence_rows": [row.to_dict() for row in self.evidence_rows],
            "ranking_rows": [row.to_dict() for row in self.ranking_rows],
            "receipt_sha256": self.receipt_sha256,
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
    ranking_receipt: RankingReceipt | None = None

    @property
    def receipt(self) -> RankingReceipt | None:
        """Convenience alias for the verifiable ranking receipt."""
        return self.ranking_receipt

    def to_dict(self) -> dict[str, Any]:
        receipt_dict = self.ranking_receipt.to_dict() if self.ranking_receipt is not None else None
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
            "ranking_receipt": receipt_dict,
            # Short alias for callers that refer to the receipt as ``receipt``.
            "receipt": receipt_dict,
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
