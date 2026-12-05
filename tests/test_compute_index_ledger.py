"""Unit tests for M7 compute_index_ledger."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from cloud_sku_index.capacity_tombstone_gc import (
    CapacityTombstoneGcService,
    SkuCapacitySignal,
)
from cloud_sku_index.compute_index_ledger import (
    ComputeIndexLedgerService,
    IntakeConservationInput,
)
from cloud_sku_index.core.shard_sqlite import ShardSqliteStore, load_shard_policy
from cloud_sku_index.shard_pointer_vault import (
    PointerCommitRequest,
    ShardPointerVaultService,
)
from cloud_sku_index.zone_rollback_guard import RollbackAuditEvent


class TestComputeIndexLedger(unittest.TestCase):
    """Verify M7 cross-module conservation auditing, zombie detection, and atomic JSON export."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.store = ShardSqliteStore(Path(self.tmp.name) / "ledger.db")
        self.policy = load_shard_policy()
        self.vault = ShardPointerVaultService(self.store)
        self.tomb = CapacityTombstoneGcService(self.store, self.vault, self.policy)
        self.ledger = ComputeIndexLedgerService(self.store, self.vault, self.tomb)

        docs = {
            "cn-east-1a::sku-1": {"sku_key": "cn-east-1a::sku-1", "az_code": "cn-east-1a", "stock_units": 20},
            "cn-east-1a::sku-2": {"sku_key": "cn-east-1a::sku-2", "az_code": "cn-east-1a", "stock_units": 15},
            "cn-east-1b::sku-3": {"sku_key": "cn-east-1b::sku-3", "az_code": "cn-east-1b", "stock_units": 0},
        }
        self.vault.commit_generation(
            PointerCommitRequest("prod-compute-cn", 1, "shard-g1", 0, "fp-1", {"documents": docs}, len(docs))
        )
        self.tomb.apply_signals(
            "prod-compute-cn",
            [SkuCapacitySignal("cn-east-1b::sku-3", "cn-east-1b", "sku-3", stock_units=0, op_type="SOLDOUT")],
            generation=1,
        )

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_conservation_equation_indexed_equals_active_plus_tombstoned(self) -> None:
        """indexed_count == active_count + tombstoned_count with zero zombies."""
        sheet = self.ledger.reconcile_namespace("prod-compute-cn")
        self.assertEqual(sheet.indexed_count, 3)
        self.assertEqual(sheet.active_count, 2)
        self.assertEqual(sheet.tombstoned_count, 1)
        self.assertEqual(sheet.zombie_count, 0)
        self.assertTrue(sheet.conservation.overall_ok)
        self.assertTrue(sheet.conservation.zero_zombie_ok)

    def test_zombie_exposure_flagged_when_served_keys_contain_tombstone(self) -> None:
        """If observed served keys contain a tombstoned SKU, ledger flags ZOMBIE_SKUS_EXPOSED."""
        sheet = self.ledger.reconcile_namespace(
            "prod-compute-cn",
            observed_served_keys=["cn-east-1a::sku-1", "cn-east-1b::sku-3"],
        )
        self.assertEqual(sheet.zombie_count, 1)
        self.assertFalse(sheet.conservation.zero_zombie_ok)
        self.assertFalse(sheet.conservation.overall_ok)
        self.assertEqual(sheet.conservation.zombie_keys, ("cn-east-1b::sku-3",))

    def test_intake_conservation_check_detects_dropped_records(self) -> None:
        """Intake counter mismatch triggers INTAKE_CONSERVATION_MISMATCH violation."""
        bad_intake = IntakeConservationInput(
            batch_id="b-broken",
            total_input_count=10,
            accepted_count=6,
            future_leak_count=2,
            invalid_record_count=1,
        )
        sheet = self.ledger.reconcile_namespace("prod-compute-cn", intake_input=bad_intake)
        self.assertFalse(sheet.conservation.intake_equation_ok)
        self.assertFalse(sheet.conservation.overall_ok)

    def test_atomic_json_snapshot_export_and_sha256_verification(self) -> None:
        """Atomic JSON export writes valid signed sheet and detects tampering."""
        export_file = Path(self.tmp.name) / "snapshots" / "sheet_g1.json"
        sheet = self.ledger.reconcile_namespace("prod-compute-cn", export_path=export_file)
        self.assertTrue(export_file.is_file())
        self.assertEqual(sheet.snapshot_path, str(export_file))

        check_ok = self.ledger.verify_exported_snapshot(export_file)
        self.assertTrue(check_ok["digest_valid"])
        self.assertTrue(check_ok["conservation_ok"])
        self.assertEqual(check_ok["zombie_count"], 0)

        tampered = json.loads(export_file.read_text(encoding="utf-8"))
        tampered["active_count"] = 999
        export_file.write_text(json.dumps(tampered), encoding="utf-8")
        check_bad = self.ledger.verify_exported_snapshot(export_file)
        self.assertFalse(check_bad["digest_valid"])

    def test_ledger_persists_runs_and_retrieves_full_report_from_sqlite_wal(self) -> None:
        """Reconcile runs are persisted in SQLite WAL and retrievable by run_id."""
        rb_event = RollbackAuditEvent(
            event_id=1,
            namespace="prod-compute-cn",
            from_generation=2,
            to_generation=1,
            trigger_reason="CANARY_PROBE_FAILED",
            soldout_ratio=0.6,
            cache_invalidated_count=2,
            config_fingerprint="fp-1",
            created_at="2026-12-04T10:00:00Z",
        )
        sheet = self.ledger.reconcile_namespace(
            "prod-compute-cn",
            rollback_events=[rb_event],
            run_id_override="run-audit-001",
        )
        runs = self.ledger.list_runs("prod-compute-cn")
        self.assertEqual(len(runs), 1)
        self.assertEqual(runs[0].run_id, "run-audit-001")
        self.assertTrue(runs[0].conservation_ok)

        fetched = self.ledger.get_run_report("run-audit-001")
        assert fetched is not None
        self.assertEqual(fetched["sheet_sha256"], sheet.sheet_sha256)
        self.assertEqual(fetched["rollback_event_count"], 1)

    def test_az_inventory_breakdown_sums_match_totals(self) -> None:
        """Per-AZ indexed/active/tombstoned rows sum exactly to top-level totals."""
        sheet = self.ledger.reconcile_namespace("prod-compute-cn")
        self.assertEqual(len(sheet.az_rows), 2)
        self.assertEqual(sum(r.indexed_count for r in sheet.az_rows), sheet.indexed_count)
        self.assertEqual(sum(r.active_count for r in sheet.az_rows), sheet.active_count)
        self.assertEqual(sum(r.tombstoned_count for r in sheet.az_rows), sheet.tombstoned_count)
        self.assertEqual(sum(r.active_stock_units for r in sheet.az_rows), 35)


if __name__ == "__main__":
    unittest.main()
