"""Public service facade for M2 az_attr_indexer."""

from __future__ import annotations

from typing import Any, Mapping

from cloud_sku_index.az_attr_indexer.contracts import (
    DEFAULT_FEATURE_FIELDS,
    InvertedShardSnapshot,
    ShardBuildConfig,
    WelfordFeatureStat,
)
from cloud_sku_index.az_attr_indexer.inverted_builder import (
    build_inverted_shard,
    normalize_spec_vector,
)
from cloud_sku_index.core.shard_sqlite import canonical_sha256
from cloud_sku_index.flavor_stream_intake.contracts import FlavorDeltaEvent


class AzAttrIndexerService:
    """Builds per-AZ inverted attribute shards with Welford specification normalization."""

    def __init__(self, policy: dict[str, Any]) -> None:
        self.policy = policy

    def make_build_config(self, namespace: str, policy_override: dict[str, Any] | None = None) -> ShardBuildConfig:
        """Construct immutable ShardBuildConfig from active policy and optional overrides."""
        effective = dict(self.policy)
        if policy_override:
            effective.update(policy_override)
        norm_cfg = effective.get("normalization") or {}
        raw_edges = effective.get("bucket_edges") or {}
        fields = tuple(str(f) for f in norm_cfg.get("feature_fields", DEFAULT_FEATURE_FIELDS))
        edges = {
            str(k): tuple(float(x) for x in vals)
            for k, vals in raw_edges.items()
        }
        return ShardBuildConfig(
            namespace=namespace,
            code_version=str(effective.get("code_version", "cloud-sku-index-0.1.0")),
            policy_version=str(effective.get("policy_version", "2026.12.01")),
            eps=float(norm_cfg.get("eps", 1e-12)),
            feature_fields=fields,
            bucket_edges=edges,
        )

    def build_shard(
        self,
        events_by_sku: Mapping[str, FlavorDeltaEvent],
        namespace: str,
        generation: int,
        policy_override: dict[str, Any] | None = None,
    ) -> InvertedShardSnapshot:
        """Build an inverted shard snapshot for a specific namespace and generation."""
        config = self.make_build_config(namespace=namespace, policy_override=policy_override)
        return build_inverted_shard(events_by_sku=events_by_sku, generation=generation, config=config)

    def normalize_target_specs(
        self,
        target_specs: Mapping[str, float],
        welford_stats: Mapping[str, WelfordFeatureStat],
    ) -> dict[str, float]:
        """Project target query numeric specs into the shard's Welford normalized space."""
        return normalize_spec_vector(raw_specs=target_specs, stats=welford_stats)

    def compute_config_fingerprint(
        self,
        namespace: str,
        policy_override: dict[str, Any] | None = None,
    ) -> str:
        """Compute deterministic SHA-256 fingerprint for upstream indexing parameters."""
        config = self.make_build_config(namespace=namespace, policy_override=policy_override)
        return canonical_sha256(config.to_dict())

    def deserialize_shard(self, payload: dict[str, Any]) -> InvertedShardSnapshot:
        """Reconstruct InvertedShardSnapshot from persisted dictionary payload."""
        return InvertedShardSnapshot.from_dict(payload)
