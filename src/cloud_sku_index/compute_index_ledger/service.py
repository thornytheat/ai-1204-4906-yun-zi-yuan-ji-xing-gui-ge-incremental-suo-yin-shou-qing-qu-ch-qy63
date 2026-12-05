"""Public service facade for M7 compute_index_ledger."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Sequence

from cloud_sku_index.capacity_tombstone_gc.service import CapacityTombstoneGcService
from cloud_sku_index.compute_index_ledger.contracts import (
    IntakeConservationInput,
    LedgerRunRecord,
    RollbackVerificationSheet,
)
from cloud_sku_index.compute_index_ledger.reconcile_auditor import (
    ReconcileLedgerRepository,
    assemble_verification_sheet,
)
from cloud_sku_index.core.shard_sqlite import ShardSqliteStore, canonical_sha256
from cloud_sku_index.shard_pointer_vault.service import ShardPointerVaultService
from cloud_sku_index.zone_rollback_guard.contracts import RollbackAuditEvent


class ComputeIndexLedgerService:
    """Reconciles cross-module SKU publish/tombstone/rollback invariants and writes atomic snapshots."""

    def __init__(
        self,
        store: ShardSqliteStore,
        pointer_vault: ShardPointerVaultService,
        tombstone_gc: CapacityTombstoneGcService,
    ) -> None:
        self.repo = ReconcileLedgerRepository(store)
        self.pointer_vault = pointer_vault
        self.tombstone_gc = tombstone_gc

    def reconcile_namespace(
        self,
        namespace: str,
        rollback_events: Sequence[RollbackAuditEvent] = (),
        observed_served_keys: Sequence[str] | None = None,
        intake_input: IntakeConservationInput | None = None,
        export_path: str | Path | None = None,
        run_id_override: str | None = None,
    ) -> RollbackVerificationSheet:
        """Audit active generation pointer, shard docs, and tombstones; persist ledger + JSON."""
        pointer, snapshot = self.pointer_vault.load_active_snapshot(namespace)
        documents = snapshot.payload.get("documents") or {}
        tombstoned_keys = self.tombstone_gc.get_tombstoned_sku_keys(
            namespace=namespace,
            generation=pointer.active_generation,
        )
        sheet = assemble_verification_sheet(
            pointer=pointer,
            documents=documents,
            tombstoned_keys=tombstoned_keys,
            rollback_events=rollback_events,
            observed_served_keys=observed_served_keys,
            intake_input=intake_input,
            run_id_override=run_id_override,
        )
        return self.repo.save_sheet(sheet, export_path=export_path)

    def verify_exported_snapshot(self, snapshot_path: str | Path) -> dict[str, Any]:
        """Load an exported JSON verification sheet and validate its SHA-256 digest and conservation."""
        raw = json.loads(Path(snapshot_path).read_text(encoding="utf-8"))
        expected_body = {
            "namespace": raw["namespace"],
            "active_generation": raw["active_generation"],
            "lock_version": raw["lock_version"],
            "active_shard_id": raw["active_shard_id"],
            "config_fingerprint": raw["config_fingerprint"],
            "indexed_count": raw["indexed_count"],
            "active_count": raw["active_count"],
            "tombstoned_count": raw["tombstoned_count"],
            "zombie_count": raw["zombie_count"],
            "az_rows": raw["az_rows"],
            "conservation": raw["conservation"],
            "rollback_event_count": raw["rollback_event_count"],
        }
        recomputed = canonical_sha256(expected_body)
        stored_hash = str(raw.get("sheet_sha256") or "")
        return {
            "path": str(snapshot_path),
            "digest_valid": recomputed == stored_hash,
            "stored_sha256": stored_hash,
            "recomputed_sha256": recomputed,
            "conservation_ok": bool((raw.get("conservation") or {}).get("overall_ok")),
            "zombie_count": int(raw.get("zombie_count", -1)),
        }

    def list_runs(self, namespace: str, limit: int = 50) -> tuple[LedgerRunRecord, ...]:
        """List historical conservation reconciliation records from SQLite WAL."""
        return tuple(self.repo.list_runs(namespace, limit=limit))

    def get_run_report(self, run_id: str) -> dict[str, Any] | None:
        """Retrieve complete persisted JSON verification sheet by run_id."""
        return self.repo.fetch_report_json(run_id)
