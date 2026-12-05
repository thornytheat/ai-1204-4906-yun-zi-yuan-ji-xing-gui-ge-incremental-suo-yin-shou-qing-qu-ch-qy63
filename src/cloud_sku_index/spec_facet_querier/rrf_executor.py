"""RRF rank fusion, IPS exposure debiasing, and zero-hit/empty-positive safe evaluation."""

from __future__ import annotations

import math
import re
from typing import Mapping, Sequence

from cloud_sku_index.az_attr_indexer.contracts import InvertedShardSnapshot, NormalizedSkuDoc
from cloud_sku_index.spec_facet_querier.contracts import (
    ChannelScoreBreakdown,
    FacetSearchRequest,
    FacetSearchResponse,
    RankingEvalReport,
    SkuHitItem,
)


QUERY_TOKEN_RE = re.compile(r"[^a-z0-9:_-]+")


def tokenize_query_text(text: str) -> tuple[str, ...]:
    """Tokenize free-text query string into normalized lookup tokens."""
    lowered = text.strip().lower()
    if not lowered:
        return ()
    parts: list[str] = []
    for raw in QUERY_TOKEN_RE.split(lowered):
        if raw:
            parts.append(raw)
            for sub in re.split(r"[:_-]+", raw):
                if sub and sub != raw:
                    parts.append(sub)
    return tuple(dict.fromkeys(parts))


def _matches_hard_filters(doc: NormalizedSkuDoc, req: FacetSearchRequest) -> bool:
    if req.az_filter and doc.az_code != req.az_filter:
        return False
    if req.family_filter and doc.family != req.family_filter.lower():
        return False
    if req.min_vcpu is not None and doc.raw_specs.get("vcpu", 0.0) < req.min_vcpu:
        return False
    if req.min_memory_gib is not None and doc.raw_specs.get("memory_gib", 0.0) < req.min_memory_gib:
        return False
    if req.max_price_per_hr is not None and doc.raw_specs.get("price_per_hr", 0.0) > req.max_price_per_hr:
        return False
    return True


def score_lexical_bm25(
    shard: InvertedShardSnapshot,
    candidate_keys: Sequence[str],
    query_tokens: Sequence[str],
    bm25_k1: float = 1.2,
    bm25_b: float = 0.75,
    score_scale: float = 1.0,
) -> dict[str, float]:
    """Score candidate SKUs using BM25 over shard inverted postings."""
    if not query_tokens or not candidate_keys:
        return {}
    total_docs = max(1, len(shard.documents))
    avg_dl = shard.avg_doc_len if shard.avg_doc_len > 0.0 else 1.0
    cand_set = set(candidate_keys)
    scores: dict[str, float] = {}

    for tok in query_tokens:
        posting = shard.postings.get(tok)
        if not posting:
            continue
        df = len(posting)
        idf = math.log(1.0 + (total_docs - df + 0.5) / (df + 0.5))
        for sku_key, tf in posting.items():
            if sku_key not in cand_set:
                continue
            doc = shard.documents[sku_key]
            denom = tf + bm25_k1 * (1.0 - bm25_b + bm25_b * (doc.doc_len / avg_dl))
            if denom <= 0.0:
                continue
            scores[sku_key] = scores.get(sku_key, 0.0) + idf * (tf * (bm25_k1 + 1.0) / denom)

    positive_scale = float(score_scale) if score_scale > 0.0 else 1.0
    return {k: v * positive_scale for k, v in scores.items() if v > 0.0}


def score_spec_proximity(
    shard: InvertedShardSnapshot,
    candidate_keys: Sequence[str],
    target_specs: Mapping[str, float],
    score_scale: float = 1.0,
) -> dict[str, float]:
    """Score candidate SKUs by proximity in Welford-normalized numeric spec space."""
    if not target_specs or not candidate_keys:
        return {}
    active_fields = [
        f for f in shard.feature_fields
        if f in target_specs and f in shard.welford_stats
    ]
    if not active_fields:
        return {}

    query_vec: dict[str, float] = {}
    for field in active_fields:
        stat = shard.welford_stats[field]
        if stat.is_constant or stat.count == 0:
            query_vec[field] = 0.0
        else:
            query_vec[field] = (float(target_specs[field]) - stat.mean) / stat.std_safe

    positive_scale = float(score_scale) if score_scale > 0.0 else 1.0
    scores: dict[str, float] = {}
    for sku_key in candidate_keys:
        doc = shard.documents[sku_key]
        sq_dist = 0.0
        for field in active_fields:
            diff = doc.norm_vector.get(field, 0.0) - query_vec[field]
            sq_dist += diff * diff
        proximity = 1.0 / (1.0 + math.sqrt(max(0.0, sq_dist)))
        scores[sku_key] = proximity * positive_scale
    return scores


def compute_ips_weight(
    position: int | None,
    ips_gamma: float = 0.7,
    propensity_floor: float = 0.15,
) -> float:
    """Compute clipped Inverse Propensity Scoring weight 1 / propensity(pos)."""
    if position is None or position <= 0:
        return 1.0
    raw_propensity = 1.0 / (float(position) ** max(0.0, ips_gamma))
    clipped = max(float(propensity_floor), min(1.0, raw_propensity))
    return 1.0 / clipped


def fuse_channels_rrf(
    lexical_scores: Mapping[str, float],
    spec_scores: Mapping[str, float],
    rrf_k: int = 60,
    lexical_weight: float = 1.0,
    spec_weight: float = 1.0,
    exposure_positions: Mapping[str, int] | None = None,
    ips_gamma: float = 0.7,
    ips_propensity_floor: float = 0.15,
    applied_weights: Mapping[str, float] | None = None,
) -> list[tuple[str, ChannelScoreBreakdown]]:
    """Fuse heterogeneous lexical and spec channels via scale-invariant RRF + IPS.

    Converting each channel into 1-based ordinal ranks eliminates scale dominance: scaling
    either channel by an arbitrary positive constant does not alter ranks or RRF scores.

    When ``applied_weights`` is supplied (the adjudicated historical-evidence path from
    ``exposure_evidence``), those per-SKU multipliers replace the legacy position-derived
    IPS weights; keys absent from the mapping default to neutral ``1.0``.
    """
    lex_ordered = sorted(lexical_scores.items(), key=lambda item: (-item[1], item[0]))
    spec_ordered = sorted(spec_scores.items(), key=lambda item: (-item[1], item[0]))
    lex_ranks = {key: idx for idx, (key, _) in enumerate(lex_ordered, start=1)}
    spec_ranks = {key: idx for idx, (key, _) in enumerate(spec_ordered, start=1)}

    all_keys = sorted(set(lex_ranks) | set(spec_ranks))
    positions = exposure_positions or {}
    fused: list[tuple[str, ChannelScoreBreakdown]] = []

    for sku_key in all_keys:
        l_rank = lex_ranks.get(sku_key)
        s_rank = spec_ranks.get(sku_key)
        rrf = 0.0
        if l_rank is not None:
            rrf += lexical_weight / (rrf_k + l_rank)
        if s_rank is not None:
            rrf += spec_weight / (rrf_k + s_rank)

        if applied_weights is not None:
            ips_w = float(applied_weights.get(sku_key, 1.0))
        else:
            ips_w = compute_ips_weight(
                positions.get(sku_key),
                ips_gamma=ips_gamma,
                propensity_floor=ips_propensity_floor,
            )
        debiased = rrf * ips_w
        breakdown = ChannelScoreBreakdown(
            lexical_raw=float(lexical_scores.get(sku_key, 0.0)),
            lexical_rank=l_rank,
            spec_raw=float(spec_scores.get(sku_key, 0.0)),
            spec_rank=s_rank,
            rrf_score=rrf,
            ips_weight=ips_w,
            debiased_utility=debiased,
        )
        fused.append((sku_key, breakdown))

    if applied_weights is not None:
        fused.sort(
            key=lambda item: (
                -item[1].debiased_utility,
                -item[1].rrf_score,
                item[0],
            )
        )
    else:
        use_ips = bool(positions)
        fused.sort(
            key=lambda item: (
                -(item[1].debiased_utility if use_ips else item[1].rrf_score),
                -item[1].rrf_score,
                item[0],
            )
        )
    return fused


def execute_facet_rrf_search(
    shard: InvertedShardSnapshot,
    tombstoned_keys: frozenset[str],
    request: FacetSearchRequest,
    ranking_policy: Mapping[str, float | int],
    applied_weights: Mapping[str, float] | None = None,
    exposure_positions: Mapping[str, int] | None = None,
) -> FacetSearchResponse:
    """Execute active-shard RRF search strictly excluding tombstones with empty-hit guard.

    ``applied_weights`` carries the adjudicated historical-evidence multipliers;
    ``exposure_positions`` overrides the request's legacy position map (the service
    passes an empty map when the evidence-ledger path owns weighting).
    """
    effective_positions = request.exposure_positions if exposure_positions is None else exposure_positions
    filtered_before_tombstone = [
        sku_key for sku_key, doc in sorted(shard.documents.items())
        if _matches_hard_filters(doc, request)
    ]
    active_candidates = [
        sku_key for sku_key in filtered_before_tombstone
        if sku_key not in tombstoned_keys
    ]
    excluded_count = len(filtered_before_tombstone) - len(active_candidates)

    if not active_candidates:
        status = "ALL_MATCHES_TOMBSTONED" if excluded_count > 0 else "EMPTY_ACTIVE_RESULT"
        return FacetSearchResponse(
            namespace=request.namespace,
            active_generation=shard.generation,
            active_shard_id=shard.shard_id,
            status_code=status,
            empty_hit=True,
            total_indexed_docs=len(shard.documents),
            excluded_tombstone_count=excluded_count,
            candidate_count=0,
            hits=(),
        )

    query_tokens = tokenize_query_text(request.text)
    lexical_scores = score_lexical_bm25(
        shard=shard,
        candidate_keys=active_candidates,
        query_tokens=query_tokens,
        bm25_k1=float(ranking_policy.get("bm25_k1", 1.2)),
        bm25_b=float(ranking_policy.get("bm25_b", 0.75)),
        score_scale=request.lexical_score_scale,
    )
    spec_scores = score_spec_proximity(
        shard=shard,
        candidate_keys=active_candidates,
        target_specs=request.target_specs,
        score_scale=request.spec_score_scale,
    )

    if query_tokens and not lexical_scores and not request.target_specs:
        return FacetSearchResponse(
            namespace=request.namespace,
            active_generation=shard.generation,
            active_shard_id=shard.shard_id,
            status_code="EMPTY_ACTIVE_RESULT",
            empty_hit=True,
            total_indexed_docs=len(shard.documents),
            excluded_tombstone_count=excluded_count,
            candidate_count=0,
            hits=(),
        )

    if not lexical_scores and not spec_scores:
        # Pure filter browse without text/spec query: deterministic stock-desc ranking
        spec_scores = {
            key: float(shard.documents[key].stock_units + 1)
            for key in active_candidates
        }

    fused = fuse_channels_rrf(
        lexical_scores=lexical_scores,
        spec_scores=spec_scores,
        rrf_k=int(ranking_policy.get("rrf_k", 60)),
        lexical_weight=float(ranking_policy.get("lexical_weight", 1.0)),
        spec_weight=float(ranking_policy.get("spec_weight", 1.0)),
        exposure_positions=effective_positions,
        ips_gamma=float(ranking_policy.get("ips_gamma", 0.7)),
        ips_propensity_floor=float(ranking_policy.get("ips_propensity_floor", 0.15)),
        applied_weights=applied_weights,
    )

    limit = max(1, int(request.top_k))
    hits: list[SkuHitItem] = []
    for rank_idx, (sku_key, breakdown) in enumerate(fused[:limit], start=1):
        doc = shard.documents[sku_key]
        hits.append(
            SkuHitItem(
                rank=rank_idx,
                sku_key=sku_key,
                sku_id=doc.sku_id,
                az_code=doc.az_code,
                family=doc.family,
                stock_units=doc.stock_units,
                raw_specs=dict(doc.raw_specs),
                scores=breakdown,
            )
        )

    return FacetSearchResponse(
        namespace=request.namespace,
        active_generation=shard.generation,
        active_shard_id=shard.shard_id,
        status_code="OK",
        empty_hit=False,
        total_indexed_docs=len(shard.documents),
        excluded_tombstone_count=excluded_count,
        candidate_count=len(fused),
        hits=tuple(hits),
    )


def evaluate_ranking_metrics(
    retrieved_keys: Sequence[str],
    relevant_keys: Sequence[str],
    exposure_positions: Mapping[str, int] | None = None,
    ips_gamma: float = 0.7,
    ips_propensity_floor: float = 0.15,
) -> RankingEvalReport:
    """Compute Precision/Recall/F1/NDCG/mAP/PR-AUC/IPS-Recall safely on empty sets."""
    rel_set = set(relevant_keys)
    ret_list = list(retrieved_keys)

    if not rel_set and not ret_list:
        return RankingEvalReport(
            status_code="EMPTY_BOTH",
            precision_at_k=0.0,
            recall_at_k=0.0,
            f1_at_k=0.0,
            ndcg_at_k=0.0,
            map_score=0.0,
            pr_auc=0.0,
            ips_recall=0.0,
            positive_count=0,
            retrieved_count=0,
            empty_positive_queries=1,
        )
    if not rel_set:
        return RankingEvalReport(
            status_code="EMPTY_POSITIVE_SET",
            precision_at_k=0.0,
            recall_at_k=0.0,
            f1_at_k=0.0,
            ndcg_at_k=0.0,
            map_score=0.0,
            pr_auc=0.0,
            ips_recall=0.0,
            positive_count=0,
            retrieved_count=len(ret_list),
            empty_positive_queries=1,
        )
    if not ret_list:
        return RankingEvalReport(
            status_code="EMPTY_RETRIEVED_SET",
            precision_at_k=0.0,
            recall_at_k=0.0,
            f1_at_k=0.0,
            ndcg_at_k=0.0,
            map_score=0.0,
            pr_auc=0.0,
            ips_recall=0.0,
            positive_count=len(rel_set),
            retrieved_count=0,
            empty_positive_queries=0,
        )

    hits_so_far = 0
    precisions_at_hits: list[float] = []
    dcg = 0.0
    pr_points: list[tuple[float, float]] = [(0.0, 1.0)]

    for rank_idx, key in enumerate(ret_list, start=1):
        if key in rel_set:
            hits_so_far += 1
            p_at_i = hits_so_far / rank_idx
            r_at_i = hits_so_far / len(rel_set)
            precisions_at_hits.append(p_at_i)
            pr_points.append((r_at_i, p_at_i))
            dcg += 1.0 / math.log2(rank_idx + 1.0)

    ideal_hits = min(len(rel_set), len(ret_list))
    idcg = sum(1.0 / math.log2(i + 1.0) for i in range(1, ideal_hits + 1))
    ndcg = (dcg / idcg) if idcg > 0.0 else 0.0

    precision = hits_so_far / len(ret_list)
    recall = hits_so_far / len(rel_set)
    f1 = (2.0 * precision * recall / (precision + recall)) if (precision + recall) > 0.0 else 0.0
    map_score = (sum(precisions_at_hits) / len(rel_set)) if rel_set else 0.0

    pr_auc = 0.0
    for idx in range(1, len(pr_points)):
        prev_r, _ = pr_points[idx - 1]
        cur_r, cur_p = pr_points[idx]
        pr_auc += max(0.0, cur_r - prev_r) * cur_p

    positions = exposure_positions or {}
    ips_denom = sum(
        compute_ips_weight(positions.get(k), ips_gamma=ips_gamma, propensity_floor=ips_propensity_floor)
        for k in rel_set
    )
    ips_num = sum(
        compute_ips_weight(positions.get(k), ips_gamma=ips_gamma, propensity_floor=ips_propensity_floor)
        for k in ret_list
        if k in rel_set
    )
    ips_recall = (ips_num / ips_denom) if ips_denom > 0.0 else 0.0

    return RankingEvalReport(
        status_code="OK",
        precision_at_k=precision,
        recall_at_k=recall,
        f1_at_k=f1,
        ndcg_at_k=ndcg,
        map_score=map_score,
        pr_auc=pr_auc,
        ips_recall=ips_recall,
        positive_count=len(rel_set),
        retrieved_count=len(ret_list),
        empty_positive_queries=0,
    )
