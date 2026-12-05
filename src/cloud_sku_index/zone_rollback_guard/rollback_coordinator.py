"""Rollback health assessment, DAG cycle guard, and fingerprint-keyed cache store."""

from __future__ import annotations

import sqlite3
from typing import Any, Mapping, Sequence

from cloud_sku_index.core.shard_sqlite import (
    ConfigCycleError,
    ShardSqliteStore,
    canonical_sha256,
    utc_now_iso,
)
from cloud_sku_index.zone_rollback_guard.contracts import (
    CacheLookupResult,
    FingerprintCacheEntry,
    ReleaseHealthAssessment,
    RollbackAuditEvent,
)


def validate_stage_dag(stage_deps: Mapping[str, Sequence[str]]) -> tuple[str, ...]:
    """Validate stage dependency graph for cycles and return topological order.

    stage_deps maps each stage to the list of upstream stages it depends on.
    Raises ConfigCycleError with explicit cycle path if any cycle or self-loop exists.
    """
    nodes = sorted(set(stage_deps.keys()) | {dep for deps in stage_deps.values() for dep in deps})
    state: dict[str, int] = {node: 0 for node in nodes}
    stack: list[str] = []
    order: list[str] = []

    def dfs(node: str) -> None:
        state[node] = 1
        stack.append(node)
        for upstream in sorted(stage_deps.get(node, ())):
            st = state.get(upstream, 0)
            if st == 1:
                idx = stack.index(upstream)
                cycle = stack[idx:] + [upstream]
                raise ConfigCycleError(cycle)
            if st == 0:
                dfs(upstream)
        stack.pop()
        state[node] = 2
        order.append(node)

    for node in nodes:
        if state[node] == 0:
            dfs(node)
    return tuple(order)


def build_composite_fingerprint(
    code_version: str,
    upstream_config: Mapping[str, Any],
    generation: int,
    tombstone_digest: str,
) -> str:
    """Derive deterministic composite cache key from code, config, generation, and tombstones."""
    return canonical_sha256(
        {
            "code_version": code_version,
            "upstream_config": upstream_config,
            "generation": generation,
            "tombstone_digest": tombstone_digest,
        }
    )


class FingerprintArtifactCache:
    """In-memory artifact cache that strictly invalidates entries on upstream fingerprint drift."""

    def __init__(self) -> None:
        self._entries: dict[tuple[str, str], FingerprintCacheEntry] = {}

    def put(
        self,
        namespace: str,
        artifact_key: str,
        composite_fingerprint: str,
        generation: int,
        payload: dict[str, Any],
    ) -> FingerprintCacheEntry:
        entry = FingerprintCacheEntry(
            namespace=namespace,
            artifact_key=artifact_key,
            composite_fingerprint=composite_fingerprint,
            generation=generation,
            payload=dict(payload),
            created_at=utc_now_iso(),
        )
        self._entries[(namespace, artifact_key)] = entry
        return entry

    def get_if_fresh(
        self,
        namespace: str,
        artifact_key: str,
        expected_fingerprint: str,
    ) -> CacheLookupResult:
        """Return cached artifact only if composite fingerprint matches; otherwise evict stale entry."""
        key = (namespace, artifact_key)
        entry = self._entries.get(key)
        if entry is None:
            return CacheLookupResult(
                hit=False,
                status_code="CACHE_MISS",
                expected_fingerprint=expected_fingerprint,
                cached_fingerprint=None,
                payload=None,
            )
        if entry.composite_fingerprint != expected_fingerprint:
            del self._entries[key]
            return CacheLookupResult(
                hit=False,
                status_code="CACHE_STALE_INVALIDATED",
                expected_fingerprint=expected_fingerprint,
                cached_fingerprint=entry.composite_fingerprint,
                payload=None,
            )
        return CacheLookupResult(
            hit=True,
            status_code="CACHE_HIT",
            expected_fingerprint=expected_fingerprint,
            cached_fingerprint=entry.composite_fingerprint,
            payload=dict(entry.payload),
        )

    def invalidate_namespace(self, namespace: str) -> int:
        """Evict all cached artifacts bound to a rolled-back namespace."""
        stale_keys = [key for key in self._entries if key[0] == namespace]
        for key in stale_keys:
            del self._entries[key]
        return len(stale_keys)

    def size(self, namespace: str | None = None) -> int:
        if namespace is None:
            return len(self._entries)
        return sum(1 for ns, _ in self._entries if ns == namespace)


def evaluate_release_health(
    namespace: str,
    generation: int,
    indexed_sku_count: int,
    tombstoned_sku_count: int,
    quarantine_ratio: float,
    canary_probe_ok: bool,
    max_soldout_ratio: float,
    min_active_skus: int,
    max_quarantine_ratio: float,
) -> ReleaseHealthAssessment:
    """Assess whether an active generation breaches rollback guard thresholds."""
    active_count = max(0, indexed_sku_count - tombstoned_sku_count)
    soldout_ratio = (tombstoned_sku_count / indexed_sku_count) if indexed_sku_count > 0 else 1.0
    reasons: list[str] = []

    if not canary_probe_ok:
        reasons.append("CANARY_PROBE_FAILED")
    if soldout_ratio > max_soldout_ratio:
        reasons.append(f"SOLDOUT_RATIO_EXCEEDED:{soldout_ratio:.3f}>{max_soldout_ratio:.3f}")
    if active_count < min_active_skus:
        reasons.append(f"ACTIVE_SKUS_BELOW_FLOOR:{active_count}<{min_active_skus}")
    if quarantine_ratio > max_quarantine_ratio:
        reasons.append(f"QUARANTINE_RATIO_EXCEEDED:{quarantine_ratio:.3f}>{max_quarantine_ratio:.3f}")

    return ReleaseHealthAssessment(
        namespace=namespace,
        generation=generation,
        indexed_sku_count=indexed_sku_count,
        tombstoned_sku_count=tombstoned_sku_count,
        active_sku_count=active_count,
        soldout_ratio=soldout_ratio,
        quarantine_ratio=quarantine_ratio,
        canary_probe_ok=canary_probe_ok,
        should_rollback=bool(reasons),
        trigger_reasons=tuple(reasons),
    )


def _row_to_rollback_event(row: sqlite3.Row) -> RollbackAuditEvent:
    return RollbackAuditEvent(
        event_id=int(row["event_id"]),
        namespace=str(row["namespace"]),
        from_generation=int(row["from_generation"]),
        to_generation=int(row["to_generation"]),
        trigger_reason=str(row["trigger_reason"]),
        soldout_ratio=float(row["soldout_ratio"]),
        cache_invalidated_count=int(row["cache_invalidated_count"]),
        config_fingerprint=str(row["config_fingerprint"]),
        created_at=str(row["created_at"]),
    )


class RollbackEventRepository:
    """SQLite WAL repository for persisted rollback audit events."""

    def __init__(self, store: ShardSqliteStore) -> None:
        self.store = store

    def record_event(
        self,
        namespace: str,
        from_generation: int,
        to_generation: int,
        trigger_reason: str,
        soldout_ratio: float,
        cache_invalidated_count: int,
        config_fingerprint: str,
    ) -> RollbackAuditEvent:
        now = utc_now_iso()
        with self.store.transaction(immediate=True) as conn:
            cursor = conn.execute(
                """
                INSERT INTO rollback_events (
                    namespace, from_generation, to_generation, trigger_reason,
                    soldout_ratio, cache_invalidated_count, config_fingerprint, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    namespace,
                    from_generation,
                    to_generation,
                    trigger_reason,
                    soldout_ratio,
                    cache_invalidated_count,
                    config_fingerprint,
                    now,
                ),
            )
            event_id = int(cursor.lastrowid)
            row = conn.execute(
                "SELECT * FROM rollback_events WHERE event_id = ?",
                (event_id,),
            ).fetchone()
            return _row_to_rollback_event(row)

    def list_events(self, namespace: str, limit: int = 50) -> list[RollbackAuditEvent]:
        with self.store.read_conn() as conn:
            rows = conn.execute(
                """
                SELECT * FROM rollback_events
                WHERE namespace = ?
                ORDER BY event_id ASC
                LIMIT ?
                """,
                (namespace, limit),
            ).fetchall()
            return [_row_to_rollback_event(row) for row in rows]
