"""Public service facade for M5 zone_rollback_guard."""

from __future__ import annotations

from typing import Any, Callable, Mapping, Sequence

from cloud_sku_index.capacity_tombstone_gc.service import CapacityTombstoneGcService
from cloud_sku_index.core.shard_sqlite import ShardNotFoundError, ShardSqliteStore
from cloud_sku_index.shard_pointer_vault.contracts import PointerRevertRequest
from cloud_sku_index.shard_pointer_vault.service import ShardPointerVaultService
from cloud_sku_index.zone_rollback_guard.contracts import (
    CacheLookupResult,
    RollbackAuditEvent,
    RollbackExecutionResult,
)
from cloud_sku_index.zone_rollback_guard.rollback_coordinator import (
    FingerprintArtifactCache,
    RollbackEventRepository,
    build_composite_fingerprint,
    evaluate_release_health,
    validate_stage_dag,
)


DEFAULT_PIPELINE_STAGE_DAG: dict[str, tuple[str, ...]] = {
    "intake_stream": (),
    "welford_attr_index": ("intake_stream",),
    "pointer_commit": ("welford_attr_index",),
    "tombstone_arbitration": ("pointer_commit",),
    "rrf_facet_query": ("pointer_commit", "tombstone_arbitration"),
    "conservation_ledger": ("pointer_commit", "tombstone_arbitration"),
}


class ZoneRollbackGuardService:
    """Evaluates release anomalies, performs atomic pointer rollbacks, and enforces cache freshness."""

    def __init__(
        self,
        store: ShardSqliteStore,
        pointer_vault: ShardPointerVaultService,
        tombstone_gc: CapacityTombstoneGcService,
        policy: dict[str, Any],
    ) -> None:
        self.pointer_vault = pointer_vault
        self.tombstone_gc = tombstone_gc
        self.policy = policy
        self.cache = FingerprintArtifactCache()
        self.events_repo = RollbackEventRepository(store)

    def verify_stage_dag(self, stage_deps: Mapping[str, Sequence[str]] | None = None) -> tuple[str, ...]:
        """Validate pipeline DAG acyclicity and return topological execution order."""
        dag = stage_deps if stage_deps is not None else DEFAULT_PIPELINE_STAGE_DAG
        return validate_stage_dag(dag)

    def compute_artifact_fingerprint(
        self,
        namespace: str,
        generation: int,
        upstream_config: Mapping[str, Any] | None = None,
    ) -> str:
        """Compute composite fingerprint combining code, upstream policy, generation, and tombstones."""
        cfg = dict(upstream_config) if upstream_config is not None else dict(self.policy)
        code_ver = str(cfg.get("code_version", "cloud-sku-index-0.1.0"))
        tombstone_digest = self.tombstone_gc.get_tombstone_digest(namespace, generation)
        return build_composite_fingerprint(
            code_version=code_ver,
            upstream_config=cfg,
            generation=generation,
            tombstone_digest=tombstone_digest,
        )

    def get_or_compute_cached_artifact(
        self,
        namespace: str,
        artifact_key: str,
        compute_fn: Callable[[], dict[str, Any]],
        upstream_config: Mapping[str, Any] | None = None,
        stage_deps: Mapping[str, Sequence[str]] | None = None,
    ) -> tuple[dict[str, Any], CacheLookupResult]:
        """Check DAG and upstream fingerprint cache; recompute automatically on config/state drift."""
        self.verify_stage_dag(stage_deps)
        pointer = self.pointer_vault.get_active_pointer(namespace)
        if pointer is None:
            raise ShardNotFoundError(namespace)
        expected_fp = self.compute_artifact_fingerprint(
            namespace=namespace,
            generation=pointer.active_generation,
            upstream_config=upstream_config,
        )
        lookup = self.cache.get_if_fresh(namespace, artifact_key, expected_fp)
        if lookup.hit and lookup.payload is not None:
            return lookup.payload, lookup
        fresh_payload = compute_fn()
        self.cache.put(
            namespace=namespace,
            artifact_key=artifact_key,
            composite_fingerprint=expected_fp,
            generation=pointer.active_generation,
            payload=fresh_payload,
        )
        return fresh_payload, lookup

    def evaluate_and_rollback_if_needed(
        self,
        namespace: str,
        quarantine_ratio: float = 0.0,
        canary_probe_ok: bool = True,
        force_rollback: bool = False,
        target_generation: int | None = None,
        operator_reason: str = "",
    ) -> RollbackExecutionResult:
        """Assess active release health and atomically revert generation pointer if thresholds breach."""
        pointer, snapshot = self.pointer_vault.load_active_snapshot(namespace)
        tombstones = self.tombstone_gc.get_tombstoned_sku_keys(namespace, pointer.active_generation)
        docs = snapshot.payload.get("documents") or {}
        indexed_count = len(docs)
        tombstoned_in_shard = len(set(docs.keys()) & set(tombstones))

        guard_cfg = self.policy.get("rollback_guard") or {}
        assessment = evaluate_release_health(
            namespace=namespace,
            generation=pointer.active_generation,
            indexed_sku_count=indexed_count,
            tombstoned_sku_count=tombstoned_in_shard,
            quarantine_ratio=quarantine_ratio,
            canary_probe_ok=canary_probe_ok,
            max_soldout_ratio=float(guard_cfg.get("max_soldout_ratio", 0.45)),
            min_active_skus=int(guard_cfg.get("min_active_skus", 2)),
            max_quarantine_ratio=float(guard_cfg.get("max_quarantine_ratio", 0.40)),
        )

        if not assessment.should_rollback and not force_rollback:
            return RollbackExecutionResult(
                namespace=namespace,
                rolled_back=False,
                from_generation=pointer.active_generation,
                active_generation=pointer.active_generation,
                lock_version=pointer.lock_version,
                cache_invalidated_count=0,
                assessment=assessment,
                audit_event=None,
                message="release health within guard thresholds; no rollback required",
            )

        revert_to = target_generation if target_generation is not None else pointer.previous_generation
        if revert_to is None or revert_to == pointer.active_generation:
            candidates = [g for g in self.pointer_vault.list_generations(namespace) if g < pointer.active_generation]
            revert_to = max(candidates) if candidates else None

        if revert_to is None:
            return RollbackExecutionResult(
                namespace=namespace,
                rolled_back=False,
                from_generation=pointer.active_generation,
                active_generation=pointer.active_generation,
                lock_version=pointer.lock_version,
                cache_invalidated_count=0,
                assessment=assessment,
                audit_event=None,
                message="rollback triggered but no earlier generation snapshot is available",
            )

        reason = operator_reason.strip() or ";".join(assessment.trigger_reasons) or "MANUAL_ROLLBACK"
        reverted_pointer = self.pointer_vault.revert_generation(
            PointerRevertRequest(
                namespace=namespace,
                target_generation=revert_to,
                expected_version=pointer.lock_version,
                reason=reason,
            )
        )
        invalidated = self.cache.invalidate_namespace(namespace)
        audit = self.events_repo.record_event(
            namespace=namespace,
            from_generation=pointer.active_generation,
            to_generation=reverted_pointer.active_generation,
            trigger_reason=reason,
            soldout_ratio=assessment.soldout_ratio,
            cache_invalidated_count=invalidated,
            config_fingerprint=reverted_pointer.config_fingerprint,
        )
        return RollbackExecutionResult(
            namespace=namespace,
            rolled_back=True,
            from_generation=pointer.active_generation,
            active_generation=reverted_pointer.active_generation,
            lock_version=reverted_pointer.lock_version,
            cache_invalidated_count=invalidated,
            assessment=assessment,
            audit_event=audit,
            message=f"rolled back namespace={namespace} from gen {pointer.active_generation} to gen {revert_to}",
        )

    def list_rollback_events(self, namespace: str, limit: int = 50) -> tuple[RollbackAuditEvent, ...]:
        """Return historical rollback audit events persisted in SQLite WAL."""
        return tuple(self.events_repo.list_events(namespace, limit=limit))
