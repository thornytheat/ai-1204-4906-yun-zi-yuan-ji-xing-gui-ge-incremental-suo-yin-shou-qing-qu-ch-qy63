"""Cross-module conservation auditor, SQLite WAL ledger persistence, and atomic JSON export."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any, Mapping, Sequence

from cloud_sku_index.compute_index_ledger.contracts import (
    AzInventoryReconcileRow,
    ConservationCheckResult,
    IntakeConservationInput,
    LedgerRunRecord,
    RollbackVerificationSheet,
)
from cloud_sku_index.core.shard_sqlite import (
    ShardSqliteStore,
    atomic_write_json,
    canonical_sha256,
    utc_now_iso,
)
from cloud_sku_index.shard_pointer_vault.contracts import ActiveShardPointer
from cloud_sku_index.zone_rollback_guard.contracts import RollbackAuditEvent


def compute_conservation_audit(
    documents: Mapping[str, Mapping[str, Any]],
    tombstoned_keys: frozenset[str],
    observed_served_keys: Sequence[str] | None = None,
    intake_input: IntakeConservationInput | None = None,
) -> tuple[list[AzInventoryReconcileRow], ConservationCheckResult, int, int, int]:
    """Audit index/active/tombstone conservation and verify zero zombie SKU exposure."""
    indexed_keys = set(documents.keys())
    in_shard_tombstones = indexed_keys & set(tombstoned_keys)
    orphan_tombstones = sorted(set(tombstoned_keys) - indexed_keys)
    active_keys = indexed_keys - in_shard_tombstones

    served_set = set(observed_served_keys) if observed_served_keys is not None else active_keys
    zombie_keys = sorted(served_set & set(tombstoned_keys))

    violations: list[str] = []
    index_eq_ok = len(indexed_keys) == (len(active_keys) + len(in_shard_tombstones))
    if not index_eq_ok:
        violations.append(
            f"INDEX_CONSERVATION_MISMATCH:indexed={len(indexed_keys)},"
            f"active={len(active_keys)},tombstoned={len(in_shard_tombstones)}"
        )

    zero_zombie_ok = len(zombie_keys) == 0
    if not zero_zombie_ok:
        violations.append(f"ZOMBIE_SKUS_EXPOSED:{','.join(zombie_keys)}")

    intake_eq_ok = True
    if intake_input is not None:
        summed = (
            intake_input.accepted_count
            + intake_input.future_leak_count
            + intake_input.invalid_record_count
        )
        intake_eq_ok = summed == intake_input.total_input_count
        if not intake_eq_ok:
            violations.append(
                f"INTAKE_CONSERVATION_MISMATCH:total={intake_input.total_input_count},sum={summed}"
            )

    az_map: dict[str, dict[str, int]] = {}
    for sku_key, doc in sorted(documents.items()):
        az = str(doc.get("az_code") or "unknown")
        bucket = az_map.setdefault(
            az,
            {"indexed": 0, "active": 0, "tombstoned": 0, "active_stock": 0},
        )
        bucket["indexed"] += 1
        if sku_key in in_shard_tombstones:
            bucket["tombstoned"] += 1
        else:
            bucket["active"] += 1
            bucket["active_stock"] += int(doc.get("stock_units", 0))

    az_rows = [
        AzInventoryReconcileRow(
            az_code=az,
            indexed_count=counts["indexed"],
            active_count=counts["active"],
            tombstoned_count=counts["tombstoned"],
            active_stock_units=counts["active_stock"],
        )
        for az, counts in sorted(az_map.items())
    ]

    check = ConservationCheckResult(
        index_equation_ok=index_eq_ok,
        intake_equation_ok=intake_eq_ok,
        zero_zombie_ok=zero_zombie_ok,
        overall_ok=(index_eq_ok and intake_eq_ok and zero_zombie_ok),
        zombie_keys=tuple(zombie_keys),
        orphan_tombstone_keys=tuple(orphan_tombstones),
        violations=tuple(violations),
    )
    return az_rows, check, len(indexed_keys), len(active_keys), len(in_shard_tombstones)


def assemble_verification_sheet(
    pointer: ActiveShardPointer,
    documents: Mapping[str, Mapping[str, Any]],
    tombstoned_keys: frozenset[str],
    rollback_events: Sequence[RollbackAuditEvent],
    observed_served_keys: Sequence[str] | None = None,
    intake_input: IntakeConservationInput | None = None,
    snapshot_path: str = "",
    run_id_override: str | None = None,
) -> RollbackVerificationSheet:
    """Assemble a signed RollbackVerificationSheet from live pointer, shard, and tombstones."""
    az_rows, check, indexed_n, active_n, tomb_n = compute_conservation_audit(
        documents=documents,
        tombstoned_keys=tombstoned_keys,
        observed_served_keys=observed_served_keys,
        intake_input=intake_input,
    )
    now = utc_now_iso()
    rb_dicts = tuple(ev.to_dict() for ev in rollback_events)
    body_for_hash = {
        "namespace": pointer.namespace,
        "active_generation": pointer.active_generation,
        "lock_version": pointer.lock_version,
        "active_shard_id": pointer.active_shard_id,
        "config_fingerprint": pointer.config_fingerprint,
        "indexed_count": indexed_n,
        "active_count": active_n,
        "tombstoned_count": tomb_n,
        "zombie_count": len(check.zombie_keys),
        "az_rows": [r.to_dict() for r in az_rows],
        "conservation": check.to_dict(),
        "rollback_event_count": len(rb_dicts),
    }
    sheet_hash = canonical_sha256(body_for_hash)
    run_id = run_id_override or f"ledger-{pointer.namespace}-g{pointer.active_generation}-v{pointer.lock_version}-{sheet_hash[:8]}"

    return RollbackVerificationSheet(
        run_id=run_id,
        namespace=pointer.namespace,
        active_generation=pointer.active_generation,
        lock_version=pointer.lock_version,
        active_shard_id=pointer.active_shard_id,
        pointer_status=pointer.status,
        config_fingerprint=pointer.config_fingerprint,
        indexed_count=indexed_n,
        active_count=active_n,
        tombstoned_count=tomb_n,
        zombie_count=len(check.zombie_keys),
        rollback_event_count=len(rb_dicts),
        az_rows=tuple(az_rows),
        conservation=check,
        intake_summary=intake_input.to_dict() if intake_input else None,
        rollback_history=rb_dicts,
        snapshot_path=snapshot_path,
        sheet_sha256=sheet_hash,
        created_at=now,
    )


def _row_to_ledger_record(row: sqlite3.Row) -> LedgerRunRecord:
    return LedgerRunRecord(
        run_id=str(row["run_id"]),
        namespace=str(row["namespace"]),
        generation=int(row["generation"]),
        lock_version=int(row["lock_version"]),
        shard_id=str(row["shard_id"]),
        indexed_count=int(row["indexed_count"]),
        active_count=int(row["active_count"]),
        tombstoned_count=int(row["tombstoned_count"]),
        zombie_count=int(row["zombie_count"]),
        conservation_ok=bool(int(row["conservation_ok"])),
        snapshot_path=str(row["snapshot_path"]),
        created_at=str(row["created_at"]),
    )


class ReconcileLedgerRepository:
    """SQLite WAL and atomic JSON persistence for conservation reconciliation runs."""

    def __init__(self, store: ShardSqliteStore) -> None:
        self.store = store

    def save_sheet(
        self,
        sheet: RollbackVerificationSheet,
        export_path: str | Path | None = None,
    ) -> RollbackVerificationSheet:
        """Persist reconciliation sheet to SQLite WAL and optionally export atomically to JSON."""
        final_path = ""
        final_sheet = sheet
        if export_path is not None:
            resolved = atomic_write_json(export_path, sheet.to_dict())
            final_path = str(resolved)
            final_sheet = RollbackVerificationSheet(
                run_id=sheet.run_id,
                namespace=sheet.namespace,
                active_generation=sheet.active_generation,
                lock_version=sheet.lock_version,
                active_shard_id=sheet.active_shard_id,
                pointer_status=sheet.pointer_status,
                config_fingerprint=sheet.config_fingerprint,
                indexed_count=sheet.indexed_count,
                active_count=sheet.active_count,
                tombstoned_count=sheet.tombstoned_count,
                zombie_count=sheet.zombie_count,
                rollback_event_count=sheet.rollback_event_count,
                az_rows=sheet.az_rows,
                conservation=sheet.conservation,
                intake_summary=sheet.intake_summary,
                rollback_history=sheet.rollback_history,
                snapshot_path=final_path,
                sheet_sha256=sheet.sheet_sha256,
                created_at=sheet.created_at,
                extra_notes=sheet.extra_notes,
            )
            atomic_write_json(export_path, final_sheet.to_dict())

        report_json = json.dumps(final_sheet.to_dict(), ensure_ascii=False, sort_keys=True)
        with self.store.transaction(immediate=True) as conn:
            conn.execute(
                """
                INSERT INTO reconcile_ledger (
                    run_id, namespace, generation, lock_version, shard_id,
                    indexed_count, active_count, tombstoned_count, zombie_count,
                    conservation_ok, snapshot_path, report_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(run_id) DO UPDATE SET
                    indexed_count=excluded.indexed_count,
                    active_count=excluded.active_count,
                    tombstoned_count=excluded.tombstoned_count,
                    zombie_count=excluded.zombie_count,
                    conservation_ok=excluded.conservation_ok,
                    snapshot_path=excluded.snapshot_path,
                    report_json=excluded.report_json,
                    created_at=excluded.created_at
                """,
                (
                    final_sheet.run_id,
                    final_sheet.namespace,
                    final_sheet.active_generation,
                    final_sheet.lock_version,
                    final_sheet.active_shard_id,
                    final_sheet.indexed_count,
                    final_sheet.active_count,
                    final_sheet.tombstoned_count,
                    final_sheet.zombie_count,
                    1 if final_sheet.conservation.overall_ok else 0,
                    final_path,
                    report_json,
                    final_sheet.created_at,
                ),
            )
        return final_sheet

    def list_runs(self, namespace: str, limit: int = 50) -> list[LedgerRunRecord]:
        with self.store.read_conn() as conn:
            rows = conn.execute(
                """
                SELECT * FROM reconcile_ledger
                WHERE namespace = ?
                ORDER BY created_at ASC, run_id ASC
                LIMIT ?
                """,
                (namespace, limit),
            ).fetchall()
            return [_row_to_ledger_record(row) for row in rows]

    def fetch_report_json(self, run_id: str) -> dict[str, Any] | None:
        with self.store.read_conn() as conn:
            row = conn.execute(
                "SELECT report_json FROM reconcile_ledger WHERE run_id = ?",
                (run_id,),
            ).fetchone()
            return json.loads(str(row["report_json"])) if row is not None else None
