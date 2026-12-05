"""Compatibility alias module for the exposure-evidence adjudication layer.

The canonical implementation lives in
:mod:`cloud_sku_index.spec_facet_querier.exposure_evidence`; this module re-exports
its public API so callers may import it as ``...spec_facet_querier.evidence``.
"""

from cloud_sku_index.spec_facet_querier.exposure_evidence import (
    DEFAULT_EVIDENCE_POLICY,
    DIGEST_EXCLUDED_KEYS,
    EVIDENCE_SCHEME,
    MODE_HISTORICAL,
    MODE_LEGACY_POSITIONS,
    MODE_NONE,
    RECEIPT_VERSION,
    EvidenceBundle,
    EvidenceUnit,
    InMemoryExposureEvidenceRegistry,
    SkuEvidenceAggregate,
    SqliteExposureEvidenceRegistry,
    build_evidence_bundle,
    build_ranking_receipt,
    coerce_observations,
    extract_evidence_list,
    merge_evidence_policy,
    parse_observation,
    query_fingerprint,
    query_ref_matches,
    receipt_digest,
    verify_ranking_receipt,
)

__all__ = [
    "DEFAULT_EVIDENCE_POLICY",
    "DIGEST_EXCLUDED_KEYS",
    "EVIDENCE_SCHEME",
    "MODE_HISTORICAL",
    "MODE_LEGACY_POSITIONS",
    "MODE_NONE",
    "RECEIPT_VERSION",
    "EvidenceBundle",
    "EvidenceUnit",
    "InMemoryExposureEvidenceRegistry",
    "SkuEvidenceAggregate",
    "SqliteExposureEvidenceRegistry",
    "build_evidence_bundle",
    "build_ranking_receipt",
    "coerce_observations",
    "extract_evidence_list",
    "merge_evidence_policy",
    "parse_observation",
    "query_fingerprint",
    "query_ref_matches",
    "receipt_digest",
    "verify_ranking_receipt",
]
