"""Unit tests for M4 shard_pointer_vault (covers )."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from cloud_sku_index.core.shard_sqlite import (
    ShardNotFoundError,
    ShardSqliteStore,
    StalePointerVersionError,
)
from cloud_sku_index.shard_pointer_vault import (
    PointerCommitRequest,
    PointerRevertRequest,
    ShardPointerVaultService,
)


class TestShardPointerVault(unittest.TestCase):
    """Verify M4 SQLite WAL generation pointers and optimistic locking."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.store = ShardSqliteStore(Path(self.tmp.name) / "vault.db")
        self.vault = ShardPointerVaultService(self.store)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_initial_commit_and_monotonic_version_increment(self) -> None:
        """First commit starts at expected_version=0 and advances lock_version monotonically."""
        p1 = self.vault.commit_generation(
            PointerCommitRequest(
                namespace="prod-compute-cn",
                generation=1,
                shard_id="shard-g0001",
                expected_version=0,
                config_fingerprint="fp-1",
                shard_payload={"documents": {"a::1": {"sku_id": "1"}}},
                doc_count=1,
            )
        )
        self.assertEqual(p1.active_generation, 1)
        self.assertEqual(p1.lock_version, 1)
        self.assertEqual(p1.status, "ACTIVE")
        self.assertEqual(self.store.journal_mode(), "wal")

        p2 = self.vault.commit_generation(
            PointerCommitRequest(
                namespace="prod-compute-cn",
                generation=2,
                shard_id="shard-g0002",
                expected_version=1,
                config_fingerprint="fp-2",
                shard_payload={"documents": {"a::1": {"sku_id": "1"}, "a::2": {"sku_id": "2"}}},
                doc_count=2,
            )
        )
        self.assertEqual(p2.active_generation, 2)
        self.assertEqual(p2.previous_generation, 1)
        self.assertEqual(p2.lock_version, 2)

    def test_stale_version_commit_rejected(self) -> None:
        """Stale optimistic-lock version is rejected and leaves active generation untouched."""
        self.vault.commit_generation(
            PointerCommitRequest("prod-compute-cn", 1, "shard-g1", 0, "fp-1", {"documents": {}}, 0)
        )
        self.vault.commit_generation(
            PointerCommitRequest("prod-compute-cn", 2, "shard-g2", 1, "fp-2", {"documents": {}}, 0)
        )

        with self.assertRaises(StalePointerVersionError) as ctx:
            self.vault.commit_generation(
                PointerCommitRequest("prod-compute-cn", 3, "shard-stale", 1, "fp-stale", {"documents": {}}, 0)
            )
        self.assertEqual(ctx.exception.expected_version, 1)
        self.assertEqual(ctx.exception.actual_version, 2)

        active = self.vault.get_active_pointer("prod-compute-cn")
        assert active is not None
        self.assertEqual(active.active_generation, 2)
        self.assertEqual(active.active_shard_id, "shard-g2")
        self.assertEqual(active.lock_version, 2)

    def test_try_commit_returns_structured_conflict_outcome(self) -> None:
        """Non-throwing try_commit_generation reports STALE_VERSION_CONFLICT cleanly."""
        self.vault.commit_generation(
            PointerCommitRequest("prod-compute-cn", 1, "shard-g1", 0, "fp-1", {"documents": {}}, 0)
        )
        outcome = self.vault.try_commit_generation(
            PointerCommitRequest("prod-compute-cn", 2, "shard-bad", 0, "fp-bad", {"documents": {}}, 0)
        )
        self.assertFalse(outcome.accepted)
        self.assertEqual(outcome.status_code, "STALE_VERSION_CONFLICT")
        self.assertEqual(outcome.expected_version, 0)
        self.assertEqual(outcome.actual_version, 1)
        assert outcome.pointer is not None
        self.assertEqual(outcome.pointer.active_generation, 1)

    def test_atomic_revert_updates_pointer_and_rejects_stale_revert(self) -> None:
        """Revert requires current lock_version and switches active generation atomically."""
        self.vault.commit_generation(
            PointerCommitRequest("prod-compute-cn", 1, "shard-g1", 0, "fp-1", {"documents": {"k1": {}}}, 1)
        )
        self.vault.commit_generation(
            PointerCommitRequest("prod-compute-cn", 2, "shard-g2", 1, "fp-2", {"documents": {"k2": {}}}, 1)
        )

        with self.assertRaises(StalePointerVersionError):
            self.vault.revert_generation(
                PointerRevertRequest("prod-compute-cn", target_generation=1, expected_version=1, reason="stale")
            )

        reverted = self.vault.revert_generation(
            PointerRevertRequest("prod-compute-cn", target_generation=1, expected_version=2, reason="canary_fail")
        )
        self.assertEqual(reverted.active_generation, 1)
        self.assertEqual(reverted.active_shard_id, "shard-g1")
        self.assertEqual(reverted.lock_version, 3)
        self.assertEqual(reverted.status, "ROLLED_BACK")

    def test_load_active_snapshot_returns_matching_payload(self) -> None:
        """Active snapshot always matches active_generation persisted in shard_pointers."""
        self.vault.commit_generation(
            PointerCommitRequest("prod-compute-cn", 1, "shard-g1", 0, "fp-1", {"documents": {"a": {"v": 1}}}, 1)
        )
        ptr, snap = self.vault.load_active_snapshot("prod-compute-cn")
        self.assertEqual(ptr.active_generation, snap.generation)
        self.assertEqual(snap.payload["documents"]["a"]["v"], 1)

    def test_history_and_missing_namespace_handling(self) -> None:
        """Pointer transition history preserves chronological order and raises ShardNotFoundError if absent."""
        with self.assertRaises(ShardNotFoundError):
            self.vault.load_active_snapshot("missing-ns")

        self.vault.commit_generation(
            PointerCommitRequest("prod-compute-cn", 1, "shard-g1", 0, "fp-1", {"documents": {}}, 0)
        )
        self.vault.commit_generation(
            PointerCommitRequest("prod-compute-cn", 2, "shard-g2", 1, "fp-2", {"documents": {}}, 0)
        )
        history = self.vault.list_history("prod-compute-cn")
        self.assertEqual([h.action for h in history], ["INIT_PUBLISH", "INCREMENTAL_PUBLISH"])
        self.assertEqual(self.vault.list_generations("prod-compute-cn"), (1, 2))


if __name__ == "__main__":
    unittest.main()
