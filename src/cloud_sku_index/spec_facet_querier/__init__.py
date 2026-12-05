"""M6 spec_facet_querier: Active-pointer RRF facet search with adjudicated exposure evidence,
session-deduped generation-isolated weighting, and verifiable ranking receipts."""

from cloud_sku_index.spec_facet_querier.contracts import (
    ChannelScoreBreakdown,
    EvidenceWeightRow,
    ExposureObservation,
    FacetSearchRequest,
    FacetSearchResponse,
    RankingEvalReport,
    RankingReceipt,
    ReceiptRankingRow,
    SkuHitItem,
)
from cloud_sku_index.spec_facet_querier.exposure_evidence import (
    DEFAULT_EVIDENCE_POLICY,
    EVIDENCE_SCHEME,
    InMemoryExposureEvidenceRegistry,
    SqliteExposureEvidenceRegistry,
    build_evidence_bundle,
    build_ranking_receipt,
    merge_evidence_policy,
    query_fingerprint,
    receipt_digest,
    verify_ranking_receipt,
)
from cloud_sku_index.spec_facet_querier.service import SpecFacetQuerierService

__all__ = [
    "ChannelScoreBreakdown",
    "EvidenceWeightRow",
    "ExposureObservation",
    "FacetSearchRequest",
    "FacetSearchResponse",
    "RankingEvalReport",
    "RankingReceipt",
    "ReceiptRankingRow",
    "SkuHitItem",
    "SpecFacetQuerierService",
    "DEFAULT_EVIDENCE_POLICY",
    "EVIDENCE_SCHEME",
    "InMemoryExposureEvidenceRegistry",
    "SqliteExposureEvidenceRegistry",
    "build_evidence_bundle",
    "build_ranking_receipt",
    "merge_evidence_policy",
    "query_fingerprint",
    "receipt_digest",
    "verify_ranking_receipt",
]
