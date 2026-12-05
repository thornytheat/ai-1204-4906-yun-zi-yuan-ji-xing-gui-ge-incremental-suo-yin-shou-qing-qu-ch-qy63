"""Explicit data contracts for M5 zone_rollback_guard."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class ReleaseHealthAssessment:
    """Health evaluation of an active or candidate shard release batch."""

    namespace: str
    generation: int
    indexed_sku_count: int
    tombstoned_sku_count: int
    active_sku_count: int
    soldout_ratio: float
    quarantine_ratio: float
    canary_probe_ok: bool
    should_rollback: bool
    trigger_reasons: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "namespace": self.namespace,
            "generation": self.generation,
            "indexed_sku_count": self.indexed_sku_count,
            "tombstoned_sku_count": self.tombstoned_sku_count,
            "active_sku_count": self.active_sku_count,
            "soldout_ratio": round(self.soldout_ratio, 6),
            "quarantine_ratio": round(self.quarantine_ratio, 6),
            "canary_probe_ok": self.canary_probe_ok,
            "should_rollback": self.should_rollback,
            "trigger_reasons": list(self.trigger_reasons),
        }


@dataclass(frozen=True)
class FingerprintCacheEntry:
    """Cached derived shard artifact bound to an upstream composite fingerprint."""

    namespace: str
    artifact_key: str
    composite_fingerprint: str
    generation: int
    payload: dict[str, Any]
    created_at: str


@dataclass(frozen=True)
class CacheLookupResult:
    """Structured result of fingerprint-validated cache access."""

    hit: bool
    status_code: str  # CACHE_HIT | CACHE_MISS | CACHE_STALE_INVALIDATED
    expected_fingerprint: str
    cached_fingerprint: str | None
    payload: dict[str, Any] | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "hit": self.hit,
            "status_code": self.status_code,
            "expected_fingerprint": self.expected_fingerprint,
            "cached_fingerprint": self.cached_fingerprint,
            "has_payload": self.payload is not None,
        }


@dataclass(frozen=True)
class RollbackAuditEvent:
    """Persisted SQLite WAL audit event for an executed generation rollback."""

    event_id: int
    namespace: str
    from_generation: int
    to_generation: int
    trigger_reason: str
    soldout_ratio: float
    cache_invalidated_count: int
    config_fingerprint: str
    created_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "namespace": self.namespace,
            "from_generation": self.from_generation,
            "to_generation": self.to_generation,
            "trigger_reason": self.trigger_reason,
            "soldout_ratio": round(self.soldout_ratio, 6),
            "cache_invalidated_count": self.cache_invalidated_count,
            "config_fingerprint": self.config_fingerprint,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class RollbackExecutionResult:
    """End-to-end outcome of release guard evaluation and optional atomic rollback."""

    namespace: str
    rolled_back: bool
    from_generation: int
    active_generation: int
    lock_version: int
    cache_invalidated_count: int
    assessment: ReleaseHealthAssessment
    audit_event: RollbackAuditEvent | None
    message: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "namespace": self.namespace,
            "rolled_back": self.rolled_back,
            "from_generation": self.from_generation,
            "active_generation": self.active_generation,
            "lock_version": self.lock_version,
            "cache_invalidated_count": self.cache_invalidated_count,
            "assessment": self.assessment.to_dict(),
            "audit_event": self.audit_event.to_dict() if self.audit_event else None,
            "message": self.message,
        }
