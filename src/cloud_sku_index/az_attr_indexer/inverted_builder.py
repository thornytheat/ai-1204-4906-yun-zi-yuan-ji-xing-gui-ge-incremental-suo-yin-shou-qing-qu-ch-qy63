"""Core inverted index construction and Welford stable specification normalization."""

from __future__ import annotations

import math
import re
from typing import Iterable, Mapping

from cloud_sku_index.az_attr_indexer.contracts import (
    InvertedShardSnapshot,
    NormalizedSkuDoc,
    ShardBuildConfig,
    WelfordFeatureStat,
)
from cloud_sku_index.core.shard_sqlite import canonical_sha256
from cloud_sku_index.flavor_stream_intake.contracts import FlavorDeltaEvent


TOKEN_SPLIT_RE = re.compile(r"[^a-z0-9]+")
CONSTANT_VARIANCE_THRESHOLD = 1e-18


def extract_raw_specs(event: FlavorDeltaEvent, fields: tuple[str, ...]) -> dict[str, float]:
    """Extract numeric compute specification map from a validated flavor event."""
    lookup = {
        "vcpu": float(event.vcpu),
        "memory_gib": float(event.memory_gib),
        "nvme_gb": float(event.nvme_gb),
        "net_gbps": float(event.net_gbps),
        "price_per_hr": float(event.price_per_hr),
    }
    return {field: lookup[field] for field in fields if field in lookup}


def compute_welford_stats(
    events: Iterable[FlavorDeltaEvent],
    feature_fields: tuple[str, ...],
    eps: float = 1e-12,
) -> dict[str, WelfordFeatureStat]:
    """Compute numerically stable mean/variance via single-pass Welford reduction.

    Prevents catastrophic cancellation on large-offset features (e.g. 1e6 + 1e-4) and
    places eps inside sqrt(var + eps) to eliminate zero-variance division failures.
    """
    safe_eps = max(float(eps), 1e-15)
    counts = {field: 0 for field in feature_fields}
    means = {field: 0.0 for field in feature_fields}
    m2s = {field: 0.0 for field in feature_fields}

    for ev in events:
        specs = extract_raw_specs(ev, feature_fields)
        for field in feature_fields:
            value = specs[field]
            n = counts[field] + 1
            counts[field] = n
            delta = value - means[field]
            new_mean = means[field] + delta / n
            delta2 = value - new_mean
            means[field] = new_mean
            m2s[field] += delta * delta2

    stats: dict[str, WelfordFeatureStat] = {}
    for field in feature_fields:
        n = counts[field]
        if n == 0:
            stats[field] = WelfordFeatureStat(
                field_name=field,
                count=0,
                mean=0.0,
                variance=0.0,
                std_safe=math.sqrt(safe_eps),
                is_constant=True,
                eps=safe_eps,
            )
            continue
        variance = max(0.0, m2s[field] / n)
        is_constant = variance <= CONSTANT_VARIANCE_THRESHOLD
        std_safe = math.sqrt(variance + safe_eps)
        stats[field] = WelfordFeatureStat(
            field_name=field,
            count=n,
            mean=means[field],
            variance=variance,
            std_safe=std_safe,
            is_constant=is_constant,
            eps=safe_eps,
        )
    return stats


def normalize_spec_vector(
    raw_specs: Mapping[str, float],
    stats: Mapping[str, WelfordFeatureStat],
) -> dict[str, float]:
    """Normalize a numeric specification vector using Welford stats with constant-feature guard."""
    vector: dict[str, float] = {}
    for field, stat in sorted(stats.items()):
        if field not in raw_specs or stat.count == 0 or stat.is_constant:
            vector[field] = 0.0
            continue
        z_val = (float(raw_specs[field]) - stat.mean) / stat.std_safe
        vector[field] = z_val if math.isfinite(z_val) else 0.0
    return vector


def bucket_token(field_name: str, value: float, edges: tuple[float, ...]) -> str:
    """Assign a numeric spec value into a discrete half-open bucket token."""
    if not edges:
        return f"bucket:{field_name}:all"
    for idx, edge in enumerate(edges):
        if value < edge:
            low = "min" if idx == 0 else str(edges[idx - 1])
            return f"bucket:{field_name}:{low}_{edge}"
    return f"bucket:{field_name}:{edges[-1]}_plus"


def tokenize_flavor_event(
    event: FlavorDeltaEvent,
    bucket_edges: Mapping[str, tuple[float, ...]],
) -> tuple[str, ...]:
    """Generate lexical, facet, tag, and numeric-bucket tokens for inverted indexing."""
    tokens: list[str] = []
    text_parts = [event.sku_id, event.az_code, event.family, *event.tags]
    for part in text_parts:
        lowered = part.strip().lower()
        if lowered:
            tokens.append(lowered)
            for piece in TOKEN_SPLIT_RE.split(lowered):
                if piece and piece != lowered:
                    tokens.append(piece)

    tokens.append(f"az:{event.az_code.lower()}")
    tokens.append(f"family:{event.family.lower()}")
    for tag in event.tags:
        tokens.append(f"tag:{tag.lower()}")

    numeric_map = {
        "vcpu": event.vcpu,
        "memory_gib": event.memory_gib,
        "nvme_gb": event.nvme_gb,
        "net_gbps": event.net_gbps,
    }
    for field, val in sorted(numeric_map.items()):
        edges = bucket_edges.get(field, ())
        tokens.append(bucket_token(field, val, edges))
    return tuple(tokens)


def build_inverted_shard(
    events_by_sku: Mapping[str, FlavorDeltaEvent],
    generation: int,
    config: ShardBuildConfig,
) -> InvertedShardSnapshot:
    """Build a complete AZ attribute inverted shard snapshot with Welford normalization."""
    ordered_events = [events_by_sku[k] for k in sorted(events_by_sku)]
    welford_stats = compute_welford_stats(ordered_events, config.feature_fields, eps=config.eps)
    constant_features = tuple(sorted(f for f, st in welford_stats.items() if st.is_constant))

    documents: dict[str, NormalizedSkuDoc] = {}
    postings: dict[str, dict[str, int]] = {}
    az_groups: dict[str, list[str]] = {}
    family_groups: dict[str, list[str]] = {}
    total_doc_len = 0

    for ev in ordered_events:
        raw_specs = extract_raw_specs(ev, config.feature_fields)
        norm_vec = normalize_spec_vector(raw_specs, welford_stats)
        tokens = tokenize_flavor_event(ev, config.bucket_edges)
        total_doc_len += len(tokens)
        doc = NormalizedSkuDoc(
            sku_key=ev.sku_key,
            sku_id=ev.sku_id,
            az_code=ev.az_code,
            family=ev.family,
            stock_units=ev.stock_units,
            op_type=ev.op_type,
            az_health=ev.az_health,
            reserved_pool=ev.reserved_pool,
            drain_flag=ev.drain_flag,
            raw_specs=raw_specs,
            norm_vector=norm_vec,
            tokens=tokens,
            doc_len=len(tokens),
            event_ts=ev.event_ts,
        )
        documents[ev.sku_key] = doc
        az_groups.setdefault(ev.az_code, []).append(ev.sku_key)
        family_groups.setdefault(ev.family, []).append(ev.sku_key)

        for tok in tokens:
            posting = postings.setdefault(tok, {})
            posting[ev.sku_key] = posting.get(ev.sku_key, 0) + 1

    avg_doc_len = (total_doc_len / len(documents)) if documents else 0.0
    config_fingerprint = canonical_sha256(config.to_dict())
    content_digest = canonical_sha256(
        {
            "generation": generation,
            "config_fingerprint": config_fingerprint,
            "sku_keys": sorted(documents),
            "event_ts_map": {k: documents[k].event_ts for k in sorted(documents)},
        }
    )[:12]
    shard_id = f"shard-{config.namespace}-g{generation:04d}-{content_digest}"

    return InvertedShardSnapshot(
        shard_id=shard_id,
        namespace=config.namespace,
        generation=generation,
        config_fingerprint=config_fingerprint,
        feature_fields=config.feature_fields,
        welford_stats=welford_stats,
        documents=documents,
        postings=postings,
        az_sku_index={az: tuple(sorted(keys)) for az, keys in sorted(az_groups.items())},
        family_sku_index={fam: tuple(sorted(keys)) for fam, keys in sorted(family_groups.items())},
        avg_doc_len=avg_doc_len,
        constant_features=constant_features,
    )
