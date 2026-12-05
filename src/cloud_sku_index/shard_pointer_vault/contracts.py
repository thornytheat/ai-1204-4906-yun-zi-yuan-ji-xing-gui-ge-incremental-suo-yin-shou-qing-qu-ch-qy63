"""Explicit data contracts for M4 shard_pointer_vault."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class ActiveShardPointer:
    """Active generation pointer persisted in SQLite WAL for a namespace."""

    namespace: str
    active_generation: int
    active_shard_id: str
    lock_version: int
    config_fingerprint: str
    previous_generation: int | None
    status: str
    updated_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "namespace": self.namespace,
            "active_generation": self.active_generation,
            "active_shard_id": self.active_shard_id,
            "lock_version": self.lock_version,
            "config_fingerprint": self.config_fingerprint,
            "previous_generation": self.previous_generation,
            "status": self.status,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True)
class PointerTransitionRecord:
    """Immutable audit log entry for every pointer advancement or rollback."""

    history_id: int
    namespace: str
    from_generation: int | None
    to_generation: int
    shard_id: str
    lock_version: int
    action: str
    reason: str
    config_fingerprint: str
    created_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "history_id": self.history_id,
            "namespace": self.namespace,
            "from_generation": self.from_generation,
            "to_generation": self.to_generation,
            "shard_id": self.shard_id,
            "lock_version": self.lock_version,
            "action": self.action,
            "reason": self.reason,
            "config_fingerprint": self.config_fingerprint,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class ShardSnapshotEnvelope:
    """Persisted shard snapshot metadata paired with its JSON dictionary payload."""

    namespace: str
    generation: int
    shard_id: str
    config_fingerprint: str
    doc_count: int
    payload: dict[str, Any]
    created_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "namespace": self.namespace,
            "generation": self.generation,
            "shard_id": self.shard_id,
            "config_fingerprint": self.config_fingerprint,
            "doc_count": self.doc_count,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class PointerCommitRequest:
    """Request to atomically persist a shard snapshot and advance active pointer."""

    namespace: str
    generation: int
    shard_id: str
    expected_version: int
    config_fingerprint: str
    shard_payload: dict[str, Any]
    doc_count: int
    reason: str = "incremental_publish"


@dataclass(frozen=True)
class PointerRevertRequest:
    """Request to atomically revert active pointer to an earlier healthy generation."""

    namespace: str
    target_generation: int
    expected_version: int
    reason: str


@dataclass(frozen=True)
class PointerCommitOutcome:
    """Structured outcome returned by non-throwing optimistic-lock operations."""

    accepted: bool
    status_code: str
    pointer: ActiveShardPointer | None
    expected_version: int
    actual_version: int
    message: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "accepted": self.accepted,
            "status_code": self.status_code,
            "pointer": self.pointer.to_dict() if self.pointer else None,
            "expected_version": self.expected_version,
            "actual_version": self.actual_version,
            "message": self.message,
        }
