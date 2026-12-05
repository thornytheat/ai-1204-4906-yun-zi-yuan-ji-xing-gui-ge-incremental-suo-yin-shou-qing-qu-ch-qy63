"""End-to-end tests covering full 7-module pipeline, CLI demo/degraded, and HTTP API dispatch."""

from __future__ import annotations

import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from cloud_sku_index.api import dispatch
from cloud_sku_index.cli import (
    CloudSkuRuntime,
    main as cli_main,
    repo_root,
    run_degraded_scenario,
    run_demo_scenario,
)


class TestE2eCloudSkuIndex(unittest.TestCase):
    """End-to-end verification of cross-module state propagation, CLI commands, and HTTP dispatch."""

    def test_cli_demo_emits_valid_json_with_zero_zombies(self) -> None:
        """CLI demo runs full baseline -> delta -> tombstone -> query -> ledger pipeline cleanly."""
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = cli_main(["demo"])
        self.assertEqual(code, 0)
        data = json.loads(buf.getvalue())
        self.assertEqual(data["scenario"], "demo")
        self.assertEqual(data["journal_mode"], "wal")
        self.assertEqual(data["incremental_publish"]["active_generation"], 2)
        self.assertIn("cn-east-1b::ecs.gn8v.8xlarge", data["incremental_publish"]["tombstoned_keys"])
        self.assertTrue(data["verification_sheet"]["conservation"]["overall_ok"])
        self.assertEqual(data["verification_sheet"]["zombie_count"], 0)
        self.assertTrue(data["snapshot_integrity"]["digest_valid"])

    def test_cli_degraded_exercises_faults_and_recovers_via_rollback(self) -> None:
        """CLI degraded validates stale lock rejection, future leak quarantine, Welford, cache drift, and rollback."""
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = cli_main(["degraded"])
        self.assertEqual(code, 0)
        data = json.loads(buf.getvalue())
        self.assertEqual(data["scenario"], "degraded")
        self.assertFalse(data["stale_version_rejection"]["accepted"])
        self.assertEqual(data["stale_version_rejection"]["status_code"], "STALE_VERSION_CONFLICT")
        self.assertEqual(data["future_ts_quarantined_count"], 1)
        self.assertEqual(data["cache_drift_guard"]["after_config_change_status"], "CACHE_STALE_INVALIDATED")
        self.assertTrue(data["rollback_execution"]["rolled_back"])
        self.assertEqual(data["rollback_execution"]["active_generation"], 2)
        self.assertEqual(data["empty_hit_query"]["status_code"], "EMPTY_ACTIVE_RESULT")
        self.assertEqual(data["empty_positive_eval"]["status_code"], "EMPTY_BOTH")
        self.assertTrue(data["verification_sheet"]["conservation"]["overall_ok"])
        self.assertEqual(data["verification_sheet"]["zombie_count"], 0)

    def test_http_dispatch_healthz_routes_and_full_api_lifecycle(self) -> None:
        """HTTP dispatch serves /healthz, /routes, publish, tombstone, query, rollback, and reconcile."""
        samples = repo_root() / "sample_data"
        base_payload = json.loads((samples / "baseline_az_flavors.json").read_text(encoding="utf-8"))
        inc_payload = json.loads((samples / "incremental_release_deltas.json").read_text(encoding="utf-8"))
        rb_payload = json.loads((samples / "rollback_trigger_batch.json").read_text(encoding="utf-8"))

        with tempfile.TemporaryDirectory() as tmp:
            runtime = CloudSkuRuntime(db_path=Path(tmp) / "api_e2e.db")

            st, health = dispatch("GET", "/healthz", runtime=runtime)
            self.assertEqual(st, 200)
            self.assertEqual(health["status"], "ok")
            self.assertEqual(health["journal_mode"], "wal")

            st, routes = dispatch("GET", "/routes", runtime=runtime)
            self.assertEqual(st, 200)
            self.assertGreaterEqual(routes["count"], 8)

            st, pub1 = dispatch("POST", "/api/v1/shards/publish", payload=base_payload, runtime=runtime)
            self.assertEqual(st, 200)
            self.assertEqual(pub1["commit"]["pointer"]["active_generation"], 1)

            st, pub2 = dispatch("POST", "/api/v1/shards/publish", payload=inc_payload, runtime=runtime)
            self.assertEqual(st, 200)
            self.assertEqual(pub2["commit"]["pointer"]["active_generation"], 2)

            # Stale optimistic version over HTTP returns 409 CONFLICT
            stale_req = dict(inc_payload)
            stale_req["expected_version"] = 0
            st, conflict = dispatch("POST", "/api/v1/shards/publish", payload=stale_req, runtime=runtime)
            self.assertEqual(st, 409)
            self.assertEqual(conflict["commit"]["status_code"], "STALE_VERSION_CONFLICT")

            # Query active shard excludes sold-out cn-east-1b::ecs.gn8v.8xlarge
            st, q_res = dispatch(
                "POST",
                "/api/v1/query/facets",
                payload={"namespace": "prod-compute-cn", "text": "gpu h100", "top_k": 5},
                runtime=runtime,
            )
            self.assertEqual(st, 200)
            hit_keys = [h["sku_key"] for h in q_res["hits"]]
            self.assertNotIn("cn-east-1b::ecs.gn8v.8xlarge", hit_keys)
            self.assertIn("cn-east-1a::ecs.gn8v.8xlarge", hit_keys)

            # Publish abnormal batch then evaluate rollback via HTTP API
            st, pub3 = dispatch("POST", "/api/v1/shards/publish", payload=rb_payload, runtime=runtime)
            self.assertEqual(st, 200)
            self.assertEqual(pub3["commit"]["pointer"]["active_generation"], 3)

            st, rb_res = dispatch(
                "POST",
                "/api/v1/rollback/evaluate",
                payload={"namespace": "prod-compute-cn", "canary_probe_ok": False},
                runtime=runtime,
            )
            self.assertEqual(st, 200)
            self.assertTrue(rb_res["rolled_back"])
            self.assertEqual(rb_res["active_generation"], 2)

            st, rec = dispatch("GET", "/api/v1/ledger/reconcile?namespace=prod-compute-cn", runtime=runtime)
            self.assertEqual(st, 200)
            self.assertTrue(rec["conservation"]["overall_ok"])
            self.assertEqual(rec["zombie_count"], 0)

    def test_cli_subcommands_publish_tombstone_query_rollback(self) -> None:
        """Individual CLI subcommands persist shared WAL state across invocations."""
        samples = repo_root() / "sample_data"
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "cli_sub.db")

            def _run(argv: list[str]) -> tuple[int, dict]:
                buf = io.StringIO()
                with redirect_stdout(buf):
                    rc = cli_main(["--db-path", db, *argv])
                return rc, json.loads(buf.getvalue())

            rc1, out1 = _run(["publish", "--input", str(samples / "baseline_az_flavors.json")])
            self.assertEqual(rc1, 0)
            self.assertEqual(out1["commit"]["pointer"]["active_generation"], 1)

            rc2, out2 = _run(["publish", "--input", str(samples / "incremental_release_deltas.json")])
            self.assertEqual(rc2, 0)
            self.assertEqual(out2["commit"]["pointer"]["active_generation"], 2)

            rc3, out3 = _run(["tombstone", "--az", "cn-east-1a", "--sku", "ecs.g8i.2xlarge", "--stock", "0", "--gc"])
            self.assertEqual(rc3, 0)
            self.assertIn("cn-east-1a::ecs.g8i.2xlarge", out3["tombstone_apply"]["tombstoned_keys"])

            rc4, out4 = _run(["query", "--text", "gpu h100", "--az", "cn-east-1a", "--top-k", "3"])
            self.assertEqual(rc4, 0)
            self.assertEqual(out4["status_code"], "OK")

            rc5, out5 = _run(["rollback", "--force", "--target-generation", "1", "--reason", "drill"])
            self.assertEqual(rc5, 0)
            self.assertTrue(out5["rolled_back"])
            self.assertEqual(out5["active_generation"], 1)

    def test_demo_and_degraded_helpers_repeatable_deterministic(self) -> None:
        """Repeated demo and degraded runs produce deterministic generation counts and invariants."""
        d1 = run_demo_scenario()
        d2 = run_demo_scenario()
        self.assertEqual(d1["incremental_publish"]["shard_id"], d2["incremental_publish"]["shard_id"])
        self.assertEqual(d1["verification_sheet"]["sheet_sha256"], d2["verification_sheet"]["sheet_sha256"])

        deg = run_degraded_scenario()
        self.assertEqual(deg["rollback_execution"]["active_generation"], 2)
        self.assertTrue(deg["verification_sheet"]["conservation"]["overall_ok"])


if __name__ == "__main__":
    unittest.main()
