"""Explicit data contracts for M2 az_attr_indexer."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


DEFAULT_FEATURE_FIELDS = ("vcpu", "memory_gib", "nvme_gb", "net_gbps", "price_per_hr")


@dataclass(frozen=True)
class ShardBuildConfig:
    """Immutable configuration controlling bucketing and Welford normalization."""

    namespace: str
    code_version: str
    policy_version: str
    eps: float = 1e-12
    feature_fields: tuple[str, ...] = DEFAULT_FEATURE_FIELDS
    bucket_edges: dict[str, tuple[float, ...]] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "namespace": self.namespace,
            "code_version": self.code_version,
            "policy_version": self.policy_version,
            "eps": self.eps,
            "feature_fields": list(self.feature_fields),
            "bucket_edges": {k: list(v) for k, v in sorted(self.bucket_edges.items())},
        }


@dataclass(frozen=True)
class WelfordFeatureStat:
    """Single-pass Welford statistical summary for one numeric specification field."""

    field_name: str
    count: int
    mean: float
    variance: float
    std_safe: float
    is_constant: bool
    eps: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "field_name": self.field_name,
            "count": self.count,
            "mean": self.mean,
            "variance": self.variance,
            "std_safe": self.std_safe,
            "is_constant": self.is_constant,
            "eps": self.eps,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "WelfordFeatureStat":
        return cls(
            field_name=str(data["field_name"]),
            count=int(data["count"]),
            mean=float(data["mean"]),
            variance=float(data["variance"]),
            std_safe=float(data["std_safe"]),
            is_constant=bool(data["is_constant"]),
            eps=float(data["eps"]),
        )


@dataclass(frozen=True)
class NormalizedSkuDoc:
    """Indexed compute SKU document containing raw specs, tokens, and normalized vector."""

    sku_key: str
    sku_id: str
    az_code: str
    family: str
    stock_units: int
    op_type: str
    az_health: str
    reserved_pool: bool
    drain_flag: bool
    raw_specs: dict[str, float]
    norm_vector: dict[str, float]
    tokens: tuple[str, ...]
    doc_len: int
    event_ts: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "sku_key": self.sku_key,
            "sku_id": self.sku_id,
            "az_code": self.az_code,
            "family": self.family,
            "stock_units": self.stock_units,
            "op_type": self.op_type,
            "az_health": self.az_health,
            "reserved_pool": self.reserved_pool,
            "drain_flag": self.drain_flag,
            "raw_specs": dict(self.raw_specs),
            "norm_vector": dict(self.norm_vector),
            "tokens": list(self.tokens),
            "doc_len": self.doc_len,
            "event_ts": self.event_ts,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "NormalizedSkuDoc":
        return cls(
            sku_key=str(data["sku_key"]),
            sku_id=str(data["sku_id"]),
            az_code=str(data["az_code"]),
            family=str(data["family"]),
            stock_units=int(data["stock_units"]),
            op_type=str(data["op_type"]),
            az_health=str(data.get("az_health", "HEALTHY")),
            reserved_pool=bool(data.get("reserved_pool", False)),
            drain_flag=bool(data.get("drain_flag", False)),
            raw_specs={k: float(v) for k, v in data["raw_specs"].items()},
            norm_vector={k: float(v) for k, v in data["norm_vector"].items()},
            tokens=tuple(str(t) for t in data["tokens"]),
            doc_len=int(data["doc_len"]),
            event_ts=int(data["event_ts"]),
        )


@dataclass(frozen=True)
class InvertedShardSnapshot:
    """Immutable inverted index shard bound to a generation and config fingerprint."""

    shard_id: str
    namespace: str
    generation: int
    config_fingerprint: str
    feature_fields: tuple[str, ...]
    welford_stats: dict[str, WelfordFeatureStat]
    documents: dict[str, NormalizedSkuDoc]
    postings: dict[str, dict[str, int]]
    az_sku_index: dict[str, tuple[str, ...]]
    family_sku_index: dict[str, tuple[str, ...]]
    avg_doc_len: float
    constant_features: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "shard_id": self.shard_id,
            "namespace": self.namespace,
            "generation": self.generation,
            "config_fingerprint": self.config_fingerprint,
            "feature_fields": list(self.feature_fields),
            "welford_stats": {k: v.to_dict() for k, v in sorted(self.welford_stats.items())},
            "documents": {k: v.to_dict() for k, v in sorted(self.documents.items())},
            "postings": {tok: dict(sorted(tf.items())) for tok, tf in sorted(self.postings.items())},
            "az_sku_index": {az: list(keys) for az, keys in sorted(self.az_sku_index.items())},
            "family_sku_index": {fam: list(keys) for fam, keys in sorted(self.family_sku_index.items())},
            "avg_doc_len": self.avg_doc_len,
            "constant_features": list(self.constant_features),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "InvertedShardSnapshot":
        return cls(
            shard_id=str(data["shard_id"]),
            namespace=str(data["namespace"]),
            generation=int(data["generation"]),
            config_fingerprint=str(data["config_fingerprint"]),
            feature_fields=tuple(str(f) for f in data["feature_fields"]),
            welford_stats={k: WelfordFeatureStat.from_dict(v) for k, v in data["welford_stats"].items()},
            documents={k: NormalizedSkuDoc.from_dict(v) for k, v in data["documents"].items()},
            postings={
                tok: {doc_k: int(cnt) for doc_k, cnt in tf_map.items()}
                for tok, tf_map in data["postings"].items()
            },
            az_sku_index={az: tuple(str(x) for x in keys) for az, keys in data["az_sku_index"].items()},
            family_sku_index={fam: tuple(str(x) for x in keys) for fam, keys in data["family_sku_index"].items()},
            avg_doc_len=float(data["avg_doc_len"]),
            constant_features=tuple(str(f) for f in data.get("constant_features", [])),
        )
