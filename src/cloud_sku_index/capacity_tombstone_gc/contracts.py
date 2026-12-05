"""Explicit data contracts for M3 capacity_tombstone_gc."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class TombstoneRule:
    """Priority-tagged eviction/protection rule for AZ SKU capacity signals."""

    rule_id: str
    name: str
    priority: int
    action: str  # TOMBSTONE | PROTECT | SOFT_THROTTLE
    condition: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "rule_id": self.rule_id,
            "name": self.name,
            "priority": self.priority,
            "action": self.action,
            "condition": self.condition,
        }


@dataclass(frozen=True)
class SkuCapacitySignal:
    """Capacity and health signal evaluated against tombstone rules for one SKU."""

    sku_key: str
    az_code: str
    sku_id: str
    stock_units: int
    op_type: str = "UPSERT"
    az_health: str = "HEALTHY"
    reserved_pool: bool = False
    drain_flag: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "sku_key": self.sku_key,
            "az_code": self.az_code,
            "sku_id": self.sku_id,
            "stock_units": self.stock_units,
            "op_type": self.op_type,
            "az_health": self.az_health,
            "reserved_pool": self.reserved_pool,
            "drain_flag": self.drain_flag,
        }


@dataclass(frozen=True)
class RuleDecisionReport:
    """Deterministic priority resolution result and conflict trace for one SKU."""

    sku_key: str
    winning_action: str
    winning_rule_id: str
    winning_priority: int
    matched_rule_ids: tuple[str, ...]
    has_conflict: bool
    conflict_actions: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "sku_key": self.sku_key,
            "winning_action": self.winning_action,
            "winning_rule_id": self.winning_rule_id,
            "winning_priority": self.winning_priority,
            "matched_rule_ids": list(self.matched_rule_ids),
            "has_conflict": self.has_conflict,
            "conflict_actions": list(self.conflict_actions),
        }


@dataclass(frozen=True)
class TombstoneRecord:
    """Persisted SQLite WAL tombstone binding a withdrawn SKU to a shard generation."""

    namespace: str
    generation: int
    sku_key: str
    az_code: str
    sku_id: str
    reason_code: str
    winning_rule_id: str
    winning_priority: int
    conflict_rules: tuple[str, ...]
    status: str
    created_at: str
    gc_at: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "namespace": self.namespace,
            "generation": self.generation,
            "sku_key": self.sku_key,
            "az_code": self.az_code,
            "sku_id": self.sku_id,
            "reason_code": self.reason_code,
            "winning_rule_id": self.winning_rule_id,
            "winning_priority": self.winning_priority,
            "conflict_rules": list(self.conflict_rules),
            "status": self.status,
            "created_at": self.created_at,
            "gc_at": self.gc_at,
        }


@dataclass(frozen=True)
class TombstoneApplyReport:
    """Outcome summary after evaluating capacity signals and persisting tombstones."""

    namespace: str
    generation: int
    evaluated_count: int
    tombstoned_keys: tuple[str, ...]
    protected_keys: tuple[str, ...]
    throttled_keys: tuple[str, ...]
    decisions: tuple[RuleDecisionReport, ...]
    tombstone_digest: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "namespace": self.namespace,
            "generation": self.generation,
            "evaluated_count": self.evaluated_count,
            "tombstoned_count": len(self.tombstoned_keys),
            "tombstoned_keys": list(self.tombstoned_keys),
            "protected_keys": list(self.protected_keys),
            "throttled_keys": list(self.throttled_keys),
            "conflict_count": sum(1 for d in self.decisions if d.has_conflict),
            "decisions": [d.to_dict() for d in self.decisions],
            "tombstone_digest": self.tombstone_digest,
        }


@dataclass(frozen=True)
class GcSweepReport:
    """Summary of historical tombstone GC reclamation."""

    namespace: str
    active_generation: int
    min_retained_generation: int
    reclaimed_count: int
    remaining_active_count: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "namespace": self.namespace,
            "active_generation": self.active_generation,
            "min_retained_generation": self.min_retained_generation,
            "reclaimed_count": self.reclaimed_count,
            "remaining_active_count": self.remaining_active_count,
        }
