"""SQLite WAL pointer table store implementing optimistic-lock generation control."""

from __future__ import annotations

import json
import sqlite3

from cloud_sku_index.core.shard_sqlite import (
    ShardNotFoundError,
    ShardSqliteStore,
    StalePointerVersionError,
    utc_now_iso,
)
from cloud_sku_index.shard_pointer_vault.contracts import (
    ActiveShardPointer,
    PointerCommitRequest,
    PointerRevertRequest,
    PointerTransitionRecord,
    ShardSnapshotEnvelope,
)


def _row_to_pointer(row: sqlite3.Row) -> ActiveShardPointer:
    return ActiveShardPointer(
        namespace=str(row["namespace"]),
        active_generation=int(row["active_generation"]),
        active_shard_id=str(row["active_shard_id"]),
        lock_version=int(row["lock_version"]),
        config_fingerprint=str(row["config_fingerprint"]),
        previous_generation=(
            int(row["previous_generation"]) if row["previous_generation"] is not None else None
        ),
        status=str(row["status"]),
        updated_at=str(row["updated_at"]),
    )


def _row_to_history(row: sqlite3.Row) -> PointerTransitionRecord:
    return PointerTransitionRecord(
        history_id=int(row["history_id"]),
        namespace=str(row["namespace"]),
        from_generation=int(row["from_generation"]) if row["from_generation"] is not None else None,
        to_generation=int(row["to_generation"]),
        shard_id=str(row["shard_id"]),
        lock_version=int(row["lock_version"]),
        action=str(row["action"]),
        reason=str(row["reason"]),
        config_fingerprint=str(row["config_fingerprint"]),
        created_at=str(row["created_at"]),
    )


class PointerVaultRepository:
    """Encapsulates transactional SQLite WAL pointer updates and snapshot lookups."""

    def __init__(self, store: ShardSqliteStore) -> None:
        self.store = store

    def fetch_active_pointer(self, namespace: str) -> ActiveShardPointer | None:
        with self.store.read_conn() as conn:
            row = conn.execute(
                "SELECT * FROM shard_pointers WHERE namespace = ?",
                (namespace,),
            ).fetchone()
            return _row_to_pointer(row) if row is not None else None

    def commit_with_optimistic_lock(self, req: PointerCommitRequest) -> ActiveShardPointer:
        """Persist shard snapshot and advance active pointer under optimistic lock."""
        now = utc_now_iso()
        serialized = json.dumps(req.shard_payload, ensure_ascii=False, sort_keys=True)

        with self.store.transaction(immediate=True) as conn:
            current = conn.execute(
                "SELECT * FROM shard_pointers WHERE namespace = ?",
                (req.namespace,),
            ).fetchone()

            if current is None:
                if req.expected_version != 0:
                    raise StalePointerVersionError(
                        namespace=req.namespace,
                        expected_version=req.expected_version,
                        actual_version=0,
                    )
                new_version = 1
                prev_gen = None
                conn.execute(
                    """
                    INSERT INTO shard_snapshots (
                        namespace, generation, shard_id, config_fingerprint,
                        payload_json, doc_count, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(namespace, generation) DO UPDATE SET
                        shard_id=excluded.shard_id,
                        config_fingerprint=excluded.config_fingerprint,
                        payload_json=excluded.payload_json,
                        doc_count=excluded.doc_count,
                        created_at=excluded.created_at
                    """,
                    (
                        req.namespace,
                        req.generation,
                        req.shard_id,
                        req.config_fingerprint,
                        serialized,
                        req.doc_count,
                        now,
                    ),
                )
                conn.execute(
                    """
                    INSERT INTO shard_pointers (
                        namespace, active_generation, active_shard_id, lock_version,
                        config_fingerprint, previous_generation, status, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        req.namespace,
                        req.generation,
                        req.shard_id,
                        new_version,
                        req.config_fingerprint,
                        prev_gen,
                        "ACTIVE",
                        now,
                    ),
                )
                action = "INIT_PUBLISH"
            else:
                actual_version = int(current["lock_version"])
                if req.expected_version != actual_version:
                    raise StalePointerVersionError(
                        namespace=req.namespace,
                        expected_version=req.expected_version,
                        actual_version=actual_version,
                    )
                prev_gen = int(current["active_generation"])
                new_version = actual_version + 1
                conn.execute(
                    """
                    INSERT INTO shard_snapshots (
                        namespace, generation, shard_id, config_fingerprint,
                        payload_json, doc_count, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(namespace, generation) DO UPDATE SET
                        shard_id=excluded.shard_id,
                        config_fingerprint=excluded.config_fingerprint,
                        payload_json=excluded.payload_json,
                        doc_count=excluded.doc_count,
                        created_at=excluded.created_at
                    """,
                    (
                        req.namespace,
                        req.generation,
                        req.shard_id,
                        req.config_fingerprint,
                        serialized,
                        req.doc_count,
                        now,
                    ),
                )
                cursor = conn.execute(
                    """
                    UPDATE shard_pointers
                    SET active_generation = ?,
                        active_shard_id = ?,
                        lock_version = lock_version + 1,
                        config_fingerprint = ?,
                        previous_generation = ?,
                        status = 'ACTIVE',
                        updated_at = ?
                    WHERE namespace = ? AND lock_version = ?
                    """,
                    (
                        req.generation,
                        req.shard_id,
                        req.config_fingerprint,
                        prev_gen,
                        now,
                        req.namespace,
                        req.expected_version,
                    ),
                )
                if cursor.rowcount == 0:
                    raise StalePointerVersionError(
                        namespace=req.namespace,
                        expected_version=req.expected_version,
                        actual_version=actual_version,
                    )
                action = "INCREMENTAL_PUBLISH"

            conn.execute(
                """
                INSERT INTO shard_pointer_history (
                    namespace, from_generation, to_generation, shard_id,
                    lock_version, action, reason, config_fingerprint, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    req.namespace,
                    prev_gen,
                    req.generation,
                    req.shard_id,
                    new_version,
                    action,
                    req.reason,
                    req.config_fingerprint,
                    now,
                ),
            )
            updated = conn.execute(
                "SELECT * FROM shard_pointers WHERE namespace = ?",
                (req.namespace,),
            ).fetchone()
            return _row_to_pointer(updated)

    def revert_with_optimistic_lock(self, req: PointerRevertRequest) -> ActiveShardPointer:
        """Atomically revert active pointer to a target generation snapshot under optimistic lock."""
        now = utc_now_iso()
        with self.store.transaction(immediate=True) as conn:
            current = conn.execute(
                "SELECT * FROM shard_pointers WHERE namespace = ?",
                (req.namespace,),
            ).fetchone()
            if current is None:
                raise ShardNotFoundError(req.namespace)
            actual_version = int(current["lock_version"])
            if req.expected_version != actual_version:
                raise StalePointerVersionError(
                    namespace=req.namespace,
                    expected_version=req.expected_version,
                    actual_version=actual_version,
                )

            target_snap = conn.execute(
                "SELECT * FROM shard_snapshots WHERE namespace = ? AND generation = ?",
                (req.namespace, req.target_generation),
            ).fetchone()
            if target_snap is None:
                raise ShardNotFoundError(req.namespace, req.target_generation)

            from_gen = int(current["active_generation"])
            new_version = actual_version + 1
            target_shard_id = str(target_snap["shard_id"])
            target_fp = str(target_snap["config_fingerprint"])

            cursor = conn.execute(
                """
                UPDATE shard_pointers
                SET active_generation = ?,
                    active_shard_id = ?,
                    lock_version = lock_version + 1,
                    config_fingerprint = ?,
                    previous_generation = ?,
                    status = 'ROLLED_BACK',
                    updated_at = ?
                WHERE namespace = ? AND lock_version = ?
                """,
                (
                    req.target_generation,
                    target_shard_id,
                    target_fp,
                    from_gen,
                    now,
                    req.namespace,
                    req.expected_version,
                ),
            )
            if cursor.rowcount == 0:
                raise StalePointerVersionError(
                    namespace=req.namespace,
                    expected_version=req.expected_version,
                    actual_version=actual_version,
                )

            conn.execute(
                """
                INSERT INTO shard_pointer_history (
                    namespace, from_generation, to_generation, shard_id,
                    lock_version, action, reason, config_fingerprint, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    req.namespace,
                    from_gen,
                    req.target_generation,
                    target_shard_id,
                    new_version,
                    "ROLLBACK",
                    req.reason,
                    target_fp,
                    now,
                ),
            )
            updated = conn.execute(
                "SELECT * FROM shard_pointers WHERE namespace = ?",
                (req.namespace,),
            ).fetchone()
            return _row_to_pointer(updated)

    def fetch_snapshot(self, namespace: str, generation: int) -> ShardSnapshotEnvelope:
        with self.store.read_conn() as conn:
            row = conn.execute(
                "SELECT * FROM shard_snapshots WHERE namespace = ? AND generation = ?",
                (namespace, generation),
            ).fetchone()
            if row is None:
                raise ShardNotFoundError(namespace, generation)
            return ShardSnapshotEnvelope(
                namespace=str(row["namespace"]),
                generation=int(row["generation"]),
                shard_id=str(row["shard_id"]),
                config_fingerprint=str(row["config_fingerprint"]),
                doc_count=int(row["doc_count"]),
                payload=json.loads(str(row["payload_json"])),
                created_at=str(row["created_at"]),
            )

    def fetch_history(self, namespace: str, limit: int = 50) -> list[PointerTransitionRecord]:
        with self.store.read_conn() as conn:
            rows = conn.execute(
                """
                SELECT * FROM shard_pointer_history
                WHERE namespace = ?
                ORDER BY history_id ASC
                LIMIT ?
                """,
                (namespace, limit),
            ).fetchall()
            return [_row_to_history(row) for row in rows]

    def fetch_generations(self, namespace: str) -> list[int]:
        with self.store.read_conn() as conn:
            rows = conn.execute(
                "SELECT generation FROM shard_snapshots WHERE namespace = ? ORDER BY generation ASC",
                (namespace,),
            ).fetchall()
            return [int(row["generation"]) for row in rows]
