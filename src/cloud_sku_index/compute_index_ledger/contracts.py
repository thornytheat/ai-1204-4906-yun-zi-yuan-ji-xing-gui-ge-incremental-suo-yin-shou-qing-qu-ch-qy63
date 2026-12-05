"""Explicit data contracts for M7 compute_index_ledger."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class IntakeConservationInput:
    """Optional upstream intake counters included in cross-module reconciliation."""

    batch_id: str
    total_input_count: int
    accepted_count: int
    future_leak_count: int
    invalid_record_count: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "total_input_count": self.total_input_count,
            "accepted_count": self.accepted_count,
            "future_leak_count": self.future_leak_count,
            "invalid_record_count": self.invalid_record_count,
        }


@dataclass(frozen=True)
class AzInventoryReconcileRow:
    """Per-AZ conservation breakdown of indexed, active, and tombstoned compute SKUs."""

    az_code: str
    indexed_count: int
    active_count: int
    tombstoned_count: int
    active_stock_units: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "az_code": self.az_code,
            "indexed_count": self.indexed_count,
            "active_count": self.active_count,
            "tombstoned_count": self.tombstoned_count,
            "active_stock_units": self.active_stock_units,
        }


@dataclass(frozen=True)
class ConservationCheckResult:
    """Boolean invariant checks proving zero zombie SKUs and exact count conservation."""

    index_equation_ok: bool
    intake_equation_ok: bool
    zero_zombie_ok: bool
    overall_ok: bool
    zombie_keys: tuple[str, ...]
    orphan_tombstone_keys: tuple[str, ...]
    violations: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "index_equation_ok": self.index_equation_ok,
            "intake_equation_ok": self.intake_equation_ok,
            "zero_zombie_ok": self.zero_zombie_ok,
            "overall_ok": self.overall_ok,
            "zombie_keys": list(self.zombie_keys),
            "orphan_tombstone_keys": list(self.orphan_tombstone_keys),
            "violations": list(self.violations),
        }


@dataclass(frozen=True)
class RollbackVerificationSheet:
    """Verifiable cross-module reconciliation sheet for active pointer and rollback audit."""

    run_id: str
    namespace: str
    active_generation: int
    lock_version: int
    active_shard_id: str
    pointer_status: str
    config_fingerprint: str
    indexed_count: int
    active_count: int
    tombstoned_count: int
    zombie_count: int
    rollback_event_count: int
    az_rows: tuple[AzInventoryReconcileRow, ...]
    conservation: ConservationCheckResult
    intake_summary: dict[str, Any] | None = None
    rollback_history: tuple[dict[str, Any], ...] = ()
    snapshot_path: str = ""
    sheet_sha256: str = ""
    created_at: str = ""
    extra_notes: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "namespace": self.namespace,
            "active_generation": self.active_generation,
            "lock_version": self.lock_version,
            "active_shard_id": self.active_shard_id,
            "pointer_status": self.pointer_status,
            "config_fingerprint": self.config_fingerprint,
            "indexed_count": self.indexed_count,
            "active_count": self.active_count,
            "tombstoned_count": self.tombstoned_count,
            "zombie_count": self.zombie_count,
            "rollback_event_count": self.rollback_event_count,
            "az_rows": [row.to_dict() for row in self.az_rows],
            "conservation": self.conservation.to_dict(),
            "intake_summary": self.intake_summary,
            "rollback_history": list(self.rollback_history),
            "snapshot_path": self.snapshot_path,
            "sheet_sha256": self.sheet_sha256,
            "created_at": self.created_at,
            "extra_notes": dict(self.extra_notes),
        }


@dataclass(frozen=True)
class LedgerRunRecord:
    """Compact summary row stored in SQLite WAL reconcile_ledger table."""

    run_id: str
    namespace: str
    generation: int
    lock_version: int
    shard_id: str
    indexed_count: int
    active_count: int
    tombstoned_count: int
    zombie_count: int
    conservation_ok: bool
    snapshot_path: str
    created_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "namespace": self.namespace,
            "generation": self.generation,
            "lock_version": self.lock_version,
            "shard_id": self.shard_id,
            "indexed_count": self.indexed_count,
            "active_count": self.active_count,
            "tombstoned_count": self.tombstoned_count,
            "zombie_count": self.zombie_count,
            "conservation_ok": self.conservation_ok,
            "snapshot_path": self.snapshot_path,
            "created_at": self.created_at,
        }
