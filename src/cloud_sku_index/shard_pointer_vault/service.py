"""Public service facade for M4 shard_pointer_vault."""

from __future__ import annotations

from cloud_sku_index.core.shard_sqlite import (
    ShardNotFoundError,
    ShardSqliteStore,
    StalePointerVersionError,
)
from cloud_sku_index.shard_pointer_vault.contracts import (
    ActiveShardPointer,
    PointerCommitOutcome,
    PointerCommitRequest,
    PointerRevertRequest,
    PointerTransitionRecord,
    ShardSnapshotEnvelope,
)
from cloud_sku_index.shard_pointer_vault.pointer_store import PointerVaultRepository


class ShardPointerVaultService:
    """Manages active shard generation pointers with SQLite WAL optimistic locking."""

    def __init__(self, store: ShardSqliteStore) -> None:
        self.repo = PointerVaultRepository(store)

    def get_active_pointer(self, namespace: str) -> ActiveShardPointer | None:
        """Retrieve current active generation pointer for a namespace, or None if uninitialized."""
        return self.repo.fetch_active_pointer(namespace)

    def next_generation_and_version(self, namespace: str) -> tuple[int, int]:
        """Compute next monotonic generation number and current optimistic lock version."""
        current = self.repo.fetch_active_pointer(namespace)
        existing_gens = self.repo.fetch_generations(namespace)
        next_gen = (max(existing_gens) + 1) if existing_gens else 1
        lock_ver = current.lock_version if current is not None else 0
        return next_gen, lock_ver

    def commit_generation(self, request: PointerCommitRequest) -> ActiveShardPointer:
        """Commit shard snapshot and advance active pointer, raising on stale version."""
        return self.repo.commit_with_optimistic_lock(request)

    def try_commit_generation(self, request: PointerCommitRequest) -> PointerCommitOutcome:
        """Attempt optimistic-lock commit and return structured outcome on conflict."""
        try:
            pointer = self.repo.commit_with_optimistic_lock(request)
            return PointerCommitOutcome(
                accepted=True,
                status_code="COMMITTED",
                pointer=pointer,
                expected_version=request.expected_version,
                actual_version=pointer.lock_version,
                message=f"committed generation {pointer.active_generation}",
            )
        except StalePointerVersionError as exc:
            current = self.repo.fetch_active_pointer(request.namespace)
            return PointerCommitOutcome(
                accepted=False,
                status_code=exc.code,
                pointer=current,
                expected_version=exc.expected_version,
                actual_version=exc.actual_version,
                message=exc.message,
            )

    def revert_generation(self, request: PointerRevertRequest) -> ActiveShardPointer:
        """Revert active pointer atomically to a target historical generation."""
        return self.repo.revert_with_optimistic_lock(request)

    def load_snapshot(self, namespace: str, generation: int) -> ShardSnapshotEnvelope:
        """Load persisted shard snapshot for a specific namespace and generation."""
        return self.repo.fetch_snapshot(namespace, generation)

    def load_active_snapshot(self, namespace: str) -> tuple[ActiveShardPointer, ShardSnapshotEnvelope]:
        """Atomically read active pointer and its corresponding shard snapshot."""
        pointer = self.repo.fetch_active_pointer(namespace)
        if pointer is None:
            raise ShardNotFoundError(namespace)
        snapshot = self.repo.fetch_snapshot(namespace, pointer.active_generation)
        return pointer, snapshot

    def list_history(self, namespace: str, limit: int = 50) -> tuple[PointerTransitionRecord, ...]:
        """List chronological pointer transition history for audit and rollback planning."""
        return tuple(self.repo.fetch_history(namespace, limit=limit))

    def list_generations(self, namespace: str) -> tuple[int, ...]:
        """Return sorted persisted generation numbers for a namespace."""
        return tuple(self.repo.fetch_generations(namespace))
