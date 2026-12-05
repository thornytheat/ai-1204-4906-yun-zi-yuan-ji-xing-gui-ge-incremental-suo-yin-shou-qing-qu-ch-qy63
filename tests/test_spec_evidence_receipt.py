"""Tests for M6 historical-exposure evidence adjudication and verifiable ranking receipts.

Covers the four mandated invariants:
1. The search response carries a self-verifying ranking receipt (digest + recomputable math).
2. Raw occurrence counts are never used as quality weights; position-IPS is reliability-shrunk
   and gated on sample sufficiency.
3. Repeated query executions in one session collapse the same model to one evidence unit.
4. Evidence from a foreign generation is quarantined when the active generation switch fails
   (stale optimistic-lock rejection); the two generations are never blended.
"""

from __future__ import annotations

import contextlib
import copy
import io
import json
import tempfile
import unittest
from pathlib import Path

from cloud_sku_index.api import dispatch
from cloud_sku_index.az_attr_indexer import AzAttrIndexerService
from cloud_sku_index.capacity_tombstone_gc import CapacityTombstoneGcService
from cloud_sku_index.cli import CloudSkuRuntime, main as cli_main, repo_root
from cloud_sku_index.core.shard_sqlite import ShardSqliteStore, load_shard_policy
from cloud_sku_index.flavor_stream_intake import FlavorDeltaEvent, ReservationWindow
from cloud_sku_index.shard_pointer_vault import (
    PointerCommitRequest,
    ShardPointerVaultService,
)
from cloud_sku_index.spec_facet_querier import (
    FacetSearchRequest,
    SpecFacetQuerierService,
    verify_ranking_receipt,
)

NS = "prod-compute-cn"
AZ = "cn-east-1a"
QUERY = "gpu h100 training"
TARGETS = {"vcpu": 96, "memory_gib": 768}
SKU_A = "cn-east-1a::ecs.gn8v.8xlarge"   # plain RRF tail under QUERY/TARGETS
SKU_B = "cn-east-1a::ecs.gn8v.16xlarge"  # plain RRF head under QUERY/TARGETS


def _ev(sku_id: str, az: str, family: str, vcpu: float, mem: float, nvme: float,
        net: float, price: float, tags: tuple[str, ...]) -> FlavorDeltaEvent:
    return FlavorDeltaEvent(
        event_id=f"e-{az}-{sku_id}",
        sku_id=sku_id,
        az_code=az,
        sku_key=f"{az}::{sku_id}",
        family=family,
        vcpu=vcpu,
        memory_gib=mem,
        nvme_gb=nvme,
        net_gbps=net,
        price_per_hr=price,
        stock_units=12,
        op_type="UPSERT",
        event_ts=1764840100,
        window=ReservationWindow(1764840000, 1764840300),
        tags=tags,
    )


def _fixture_events() -> dict[str, FlavorDeltaEvent]:
    return {
        SKU_A: _ev("ecs.gn8v.8xlarge", "cn-east-1a", "gpu-gn8v", 64, 512, 3840, 200, 12.8,
                   ("gpu", "h100", "training", "rdma")),
        SKU_B: _ev("ecs.gn8v.16xlarge", "cn-east-1a", "gpu-gn8v", 128, 1024, 7680, 400, 24.5,
                   ("gpu", "h100", "nvlink", "training")),
        "cn-east-1b::ecs.gn8v.8xlarge": _ev("ecs.gn8v.8xlarge", "cn-east-1b", "gpu-gn8v",
                                            64, 512, 3840, 200, 12.6, ("gpu", "h100", "inference")),
        "cn-north-2a::ecs.i4g.4xlarge": _ev("ecs.i4g.4xlarge", "cn-north-2a", "storage-i4g",
                                            16, 128, 7680, 40, 1.35, ("nvme", "olap", "arm")),
    }


def _base_evidence() -> list[dict]:
    """Four sessions: plain-head B always at top slots; plain-tail A at deep slots."""
    rows: list[dict] = []
    for i, pos_a in enumerate((12, 11, 10, 13)):
        rows.append({"session_id": f"s{i}", "sku_key": SKU_A, "position": pos_a,
                     "generation": 1, "query_text": QUERY})
    for i, pos_b in enumerate((1, 1, 2, 1)):
        rows.append({"session_id": f"s{i}", "sku_key": SKU_B, "position": pos_b,
                     "generation": 1, "query_text": QUERY})
    return rows


class TestSpecEvidenceReceipt(unittest.TestCase):
    """Verify evidence adjudication semantics and receipt verifiability."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.store = ShardSqliteStore(Path(self.tmp.name) / "query.db")
        self.policy = load_shard_policy()
        self.indexer = AzAttrIndexerService(self.policy)
        self.vault = ShardPointerVaultService(self.store)
        self.tomb = CapacityTombstoneGcService(self.store, self.vault, self.policy)
        self.querier = SpecFacetQuerierService(self.vault, self.tomb, self.policy)
        self.events = _fixture_events()
        shard = self.indexer.build_shard(self.events, namespace=NS, generation=1)
        self.shard_gen1 = shard
        self.vault.commit_generation(
            PointerCommitRequest(
                namespace=NS, generation=1, shard_id=shard.shard_id, expected_version=0,
                config_fingerprint=shard.config_fingerprint, shard_payload=shard.to_dict(),
                doc_count=len(shard.documents),
            )
        )

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _request(self, evidence=(), overrides=None, session_id=None, positions=None) -> FacetSearchRequest:
        return FacetSearchRequest(
            namespace=NS, text=QUERY, az_filter=AZ, target_specs=dict(TARGETS), top_k=2,
            session_id=session_id, exposure_evidence=tuple(evidence),
            evidence_policy_overrides=overrides, exposure_positions=positions or {},
        )

    def _receipt_dict(self, resp) -> dict:
        return resp.to_dict()["ranking_receipt"]

    # ------------------------------------------------------------- receipt basics

    def test_plain_query_emits_verifiable_none_receipt(self) -> None:
        resp = self.querier.search(self._request())
        self.assertEqual(resp.status_code, "OK")
        receipt = self._receipt_dict(resp)
        self.assertEqual(receipt["evidence_mode"], "NONE")
        self.assertFalse(receipt["correction_enabled"])
        self.assertEqual(receipt["decision_code"], "NO_EXPOSURE_EVIDENCE")
        self.assertEqual(receipt["active_generation"], 1)
        self.assertTrue(receipt["receipt_sha256"].startswith(""))
        report = verify_ranking_receipt(receipt)
        self.assertTrue(report["valid"], report["errors"])
        # The response exposes both canonical and alias keys with the same digest.
        self.assertEqual(resp.to_dict()["receipt"]["receipt_sha256"], receipt["receipt_sha256"])
        self.assertIs(resp.receipt, resp.ranking_receipt)
        # JSON transport round-trip preserves verifiability.
        round_tripped = json.loads(json.dumps(resp.to_dict()))["ranking_receipt"]
        self.assertTrue(verify_ranking_receipt(round_tripped)["valid"])

    def test_sufficient_evidence_enables_correction_and_receipt_verifies(self) -> None:
        resp = self.querier.search(self._request(_base_evidence()))
        receipt = self._receipt_dict(resp)
        self.assertEqual(receipt["evidence_mode"], "HISTORICAL_EXPOSURE_LEDGER")
        self.assertTrue(receipt["correction_enabled"])
        self.assertEqual(receipt["decision_code"], "EVIDENCE_SUFFICIENT")
        report = verify_ranking_receipt(receipt)
        self.assertTrue(report["valid"], report["errors"])
        self.assertTrue(report["checks"]["digest_match"])
        self.assertTrue(report["checks"]["evidence_weight_arithmetic"])
        self.assertTrue(report["checks"]["sufficiency_gate_consistent"])

        rows = {row["sku_key"]: row for row in receipt["evidence_rows"]}
        # B sat at top slots in every session: median position 1 -> neutral IPS,
        # no matter how many session units accumulate.
        self.assertEqual(rows[SKU_B]["session_units"], 4)
        self.assertAlmostEqual(rows[SKU_B]["position_median"], 1.0, places=6)
        self.assertAlmostEqual(rows[SKU_B]["raw_ips_weight"], 1.0, places=6)
        self.assertAlmostEqual(rows[SKU_B]["applied_weight"], 1.0, places=6)
        # A was repeatedly exposed at deep slots: shrunk IPS lifts it.
        self.assertEqual(rows[SKU_A]["session_units"], 4)
        self.assertAlmostEqual(rows[SKU_A]["position_median"], 11.5, places=6)
        self.assertGreater(rows[SKU_A]["raw_ips_weight"], 5.0)
        self.assertGreater(rows[SKU_A]["applied_weight"], 3.5)
        self.assertLess(rows[SKU_A]["applied_weight"], rows[SKU_A]["raw_ips_weight"])

        # The deep-slot tail (plain RRF rank 2) is promoted above the top-slot head.
        self.assertEqual([h.sku_key for h in resp.hits], [SKU_A, SKU_B])
        self.assertGreater(resp.hits[0].scores.ips_weight, resp.hits[1].scores.ips_weight)

        # The calibration explicitly adjudicates against count accumulation and
        # unshrunk position-only IPS.
        cal = receipt["calibration"]
        self.assertEqual(cal["count_accumulation_weighting"], "REJECTED")
        self.assertEqual(cal["unshrunk_position_only_ips"], "REJECTED")
        self.assertIn("session_dedup", cal["noise_mitigation"])

    def test_receipt_digest_detects_tampering(self) -> None:
        receipt = self._receipt_dict(self.querier.search(self._request(_base_evidence())))
        tampered_rank = copy.deepcopy(receipt)
        tampered_rank["ranking_rows"][0]["final_utility"] += 0.25
        report = verify_ranking_receipt(tampered_rank)
        self.assertFalse(report["valid"])
        self.assertIn("RECEIPT_DIGEST_MISMATCH", report["errors"])

        tampered_weight = copy.deepcopy(receipt)
        tampered_weight["evidence_rows"][0]["applied_weight"] = 99.0
        report_w = verify_ranking_receipt(tampered_weight)
        self.assertFalse(report_w["valid"])
        self.assertIn("RECEIPT_DIGEST_MISMATCH", report_w["errors"])

        self.assertFalse(verify_ranking_receipt({"not": "a receipt"})["valid"])

    # ------------------------------------------------- small-sample safeguard

    def test_insufficient_samples_disable_correction_with_basis(self) -> None:
        tiny = [
            {"session_id": "x1", "sku_key": SKU_A, "position": 12, "generation": 1},
            {"session_id": "x2", "sku_key": SKU_B, "position": 1, "generation": 1},
        ]
        plain = self.querier.search(self._request())
        thin = self.querier.search(self._request(tiny))
        receipt = self._receipt_dict(thin)
        self.assertFalse(receipt["correction_enabled"])
        self.assertEqual(receipt["decision_code"], "INSUFFICIENT_EVIDENCE")
        basis = receipt["decision_basis"]
        self.assertEqual(basis["effective_session_units"], 2)
        self.assertEqual(basis["required_min_total_units"], 4)
        self.assertEqual(basis["covered_skus"], 2)
        self.assertEqual(basis["required_min_covered_skus"], 2)
        self.assertFalse(basis["sufficiency_gate_passed"])
        self.assertTrue(verify_ranking_receipt(receipt)["valid"])
        # Disabled correction means neutral weights and the unchanged RRF order.
        self.assertEqual([h.sku_key for h in thin.hits], [h.sku_key for h in plain.hits])
        for hit in thin.hits:
            self.assertEqual(hit.scores.ips_weight, 1.0)

    def test_single_noisy_observation_is_shrunk_when_gate_relaxed(self) -> None:
        one = [{"session_id": "only", "sku_key": SKU_A, "position": 12, "generation": 1}]
        req = self._request(one, overrides={"min_total_units": 1, "min_covered_skus": 1})
        resp = self.querier.search(req)
        receipt = self._receipt_dict(resp)
        self.assertTrue(receipt["correction_enabled"])
        self.assertEqual(receipt["decision_code"], "EVIDENCE_SUFFICIENT")
        row = receipt["evidence_rows"][0]
        self.assertEqual(row["sku_key"], SKU_A)
        # alpha = n/(n+kappa) = 1/(1+2) = 1/3: the extreme slot-12 IPS multiplier
        # is pulled hard toward neutral instead of being amplified.
        self.assertAlmostEqual(row["reliability_alpha"], 1.0 / 3.0, places=5)
        self.assertAlmostEqual(row["raw_ips_weight"], 1.0 / (12.0 ** -0.7), places=4)
        self.assertLess(row["applied_weight"], row["raw_ips_weight"])
        self.assertLess(row["applied_weight"], 1.0 / 0.15)
        expected_shrunk = 1.0 + (1.0 / 3.0) * (row["raw_ips_weight"] - 1.0)
        self.assertAlmostEqual(row["applied_weight"], expected_shrunk, places=5)
        self.assertTrue(verify_ranking_receipt(receipt)["valid"])

    # ------------------------------------------------------- session dedup

    def test_duplicate_session_rows_never_double_weight_a_model(self) -> None:
        base = _base_evidence()
        duplicated = list(base) + [dict(row) for row in base]  # exact repeat executions

        resp_base = self.querier.search(self._request(base))
        resp_dup = self.querier.search(self._request(duplicated))
        r_base = self._receipt_dict(resp_base)
        r_dup = self._receipt_dict(resp_dup)

        self.assertEqual(r_base["session_dedup"]["raw_records"], 8)
        self.assertEqual(r_dup["session_dedup"]["raw_records"], 16)
        self.assertEqual(r_dup["session_dedup"]["duplicate_records_suppressed"], 8)
        self.assertEqual(r_base["session_dedup"]["duplicate_records_suppressed"], 0)
        # Same effective units and identical calibration despite doubled raw rows.
        self.assertEqual(r_dup["decision_basis"]["effective_session_units"], 8)
        self.assertEqual(
            {r["sku_key"]: r["session_units"] for r in r_dup["evidence_rows"]},
            {r["sku_key"]: r["session_units"] for r in r_base["evidence_rows"]},
        )
        for rb, rd in zip(sorted(r_base["evidence_rows"], key=lambda r: r["sku_key"]),
                          sorted(r_dup["evidence_rows"], key=lambda r: r["sku_key"])):
            self.assertAlmostEqual(rb["applied_weight"], rd["applied_weight"], places=8)
        # Ranking and per-hit weights are byte-for-byte equivalent in value.
        self.assertEqual([h.sku_key for h in resp_dup.hits], [h.sku_key for h in resp_base.hits])
        for hb, hd in zip(resp_base.hits, resp_dup.hits):
            self.assertAlmostEqual(hb.scores.rrf_score, hd.scores.rrf_score, places=12)
            self.assertAlmostEqual(hb.scores.ips_weight, hd.scores.ips_weight, places=12)
        self.assertTrue(verify_ranking_receipt(r_dup)["valid"])

    def test_stateful_registry_dedups_repeated_query_in_same_session(self) -> None:
        batch = _base_evidence()
        report1 = self.querier.record_exposure_evidence(NS, batch)
        report2 = self.querier.record_exposure_evidence(NS, batch)  # same sessions re-run query
        self.assertEqual(report1["accepted_records"], 8)
        self.assertEqual(report2["accepted_records"], 8)
        self.assertEqual(report2["ledger_total_records"], 16)

        resp = self.querier.search(self._request())  # evidence comes from the ledger
        receipt = self._receipt_dict(resp)
        self.assertEqual(receipt["evidence_mode"], "HISTORICAL_EXPOSURE_LEDGER")
        self.assertEqual(receipt["session_dedup"]["raw_records"], 16)
        self.assertEqual(receipt["session_dedup"]["duplicate_records_suppressed"], 8)
        self.assertEqual(receipt["decision_basis"]["effective_session_units"], 8)
        units = {r["sku_key"]: r["session_units"] for r in receipt["evidence_rows"]}
        self.assertEqual(units, {SKU_A: 4, SKU_B: 4})
        self.assertTrue(verify_ranking_receipt(receipt)["valid"])

    def test_ledger_evidence_for_other_query_does_not_hijack_this_query(self) -> None:
        other_query = "local-nvme olap arm"
        storage_rows = [
            {"session_id": f"st{i}", "sku_key": "cn-north-2a::ecs.i4g.4xlarge",
             "position": pos, "generation": 1, "query_text": other_query}
            for i, pos in enumerate((1, 2, 1, 3))
        ]
        self.querier.record_exposure_evidence(NS, storage_rows)

        gpu_resp = self.querier.search(self._request())
        gpu_receipt = self._receipt_dict(gpu_resp)
        self.assertEqual(gpu_receipt["evidence_mode"], "NONE")
        self.assertEqual(gpu_receipt["decision_code"], "NO_EXPOSURE_EVIDENCE")
        self.assertTrue(verify_ranking_receipt(gpu_receipt)["valid"])

        storage_resp = self.querier.search(FacetSearchRequest(namespace=NS, text=other_query, top_k=3))
        storage_receipt = self._receipt_dict(storage_resp)
        self.assertEqual(storage_receipt["evidence_mode"], "HISTORICAL_EXPOSURE_LEDGER")
        # Only one covered SKU (< min_covered_skus=2): gate disables correction, receipt still verifies.
        self.assertFalse(storage_receipt["correction_enabled"])
        self.assertEqual(storage_receipt["decision_code"], "INSUFFICIENT_EVIDENCE")
        self.assertTrue(verify_ranking_receipt(storage_receipt)["valid"])

    def test_recorded_served_response_loop_dedups_within_session(self) -> None:
        plain = self.querier.search(self._request())
        self.querier.record_response_exposures("loop-session", plain, query_text=QUERY)
        second = self.querier.search(self._request())
        # Same session re-executes the query and reports the same served ranks again.
        self.querier.record_response_exposures("loop-session", second, query_text=QUERY)
        third = self.querier.search(self._request())
        receipt = self._receipt_dict(third)
        self.assertEqual(receipt["session_dedup"]["raw_records"], 4)
        self.assertEqual(receipt["session_dedup"]["duplicate_records_suppressed"], 2)
        self.assertEqual(receipt["decision_basis"]["effective_session_units"], 2)
        # Thin base -> correction gated off, but dedup accounting is still auditable.
        self.assertFalse(receipt["correction_enabled"])
        self.assertEqual(receipt["decision_code"], "INSUFFICIENT_EVIDENCE")
        self.assertTrue(verify_ranking_receipt(receipt)["valid"])

    # ------------------------------------------------------- generation isolation

    def test_failed_generation_switch_quarantines_foreign_evidence(self) -> None:
        # Simulate the generation switch failing with an optimistic-lock conflict:
        # gen 1 is active (lock_version=1); a stale gen-2 commit carrying version 0 is rejected.
        gen2_shard = self.indexer.build_shard(self.events, namespace=NS, generation=2)
        outcome = self.vault.try_commit_generation(
            PointerCommitRequest(
                namespace=NS, generation=2, shard_id=gen2_shard.shard_id, expected_version=0,
                config_fingerprint=gen2_shard.config_fingerprint, shard_payload=gen2_shard.to_dict(),
                doc_count=len(gen2_shard.documents), reason="failed_switch_probe",
            )
        )
        self.assertFalse(outcome.accepted)
        self.assertEqual(outcome.status_code, "STALE_VERSION_CONFLICT")
        self.assertEqual(self.vault.get_active_pointer(NS).active_generation, 1)

        gen1_rows = _base_evidence()
        # A competing gen-2 evidence block that would invert the calibration if blended.
        foreign_rows = [
            {"session_id": "g2-a1", "sku_key": SKU_A, "position": 1, "generation": 2, "query_text": QUERY},
            {"session_id": "g2-a2", "sku_key": SKU_A, "position": 1, "generation": 2, "query_text": QUERY},
            {"session_id": "g2-b1", "sku_key": SKU_B, "position": 12, "generation": 2, "query_text": QUERY},
            {"session_id": "g2-b2", "sku_key": SKU_B, "position": 12, "generation": 2, "query_text": QUERY},
        ]
        mixed = self.querier.search(self._request(gen1_rows + foreign_rows))
        gen1_only = self.querier.search(self._request(gen1_rows))
        receipt = self._receipt_dict(mixed)

        self.assertEqual(receipt["active_generation"], 1)
        scope = receipt["generation_scope"]
        self.assertEqual(scope["cross_generation_records_excluded"], 4)
        self.assertEqual(scope["excluded_generations"], [2])
        self.assertEqual(
            {q["reason"] for q in scope["quarantine"]},
            {"CROSS_GENERATION_EVIDENCE"},
        )
        self.assertTrue(all(row["generation"] == 1 for row in receipt["evidence_rows"]))
        rows = {r["sku_key"]: r for r in receipt["evidence_rows"]}
        self.assertEqual(rows[SKU_A]["session_units"], 4)
        self.assertAlmostEqual(rows[SKU_A]["position_median"], 11.5, places=6)
        self.assertAlmostEqual(rows[SKU_A]["applied_weight"], 4.017992, places=3)
        # End-to-end ranking is identical to using gen-1 evidence alone.
        self.assertEqual([h.sku_key for h in mixed.hits], [h.sku_key for h in gen1_only.hits])
        self.assertTrue(verify_ranking_receipt(receipt)["valid"])

    def test_successful_generation_switch_scopes_evidence_to_new_generation(self) -> None:
        gen2_shard = self.indexer.build_shard(self.events, namespace=NS, generation=2)
        committed = self.vault.commit_generation(
            PointerCommitRequest(
                namespace=NS, generation=2, shard_id=gen2_shard.shard_id, expected_version=1,
                config_fingerprint=gen2_shard.config_fingerprint, shard_payload=gen2_shard.to_dict(),
                doc_count=len(gen2_shard.documents),
            )
        )
        self.assertEqual(committed.active_generation, 2)

        gen1_rows = [dict(row, generation=1) for row in _base_evidence()]
        gen2_rows = [dict(row, generation=2) for row in _base_evidence()]
        resp = self.querier.search(self._request(gen1_rows + gen2_rows))
        receipt = self._receipt_dict(resp)
        self.assertEqual(receipt["active_generation"], 2)
        scope = receipt["generation_scope"]
        self.assertEqual(scope["cross_generation_records_excluded"], 8)
        self.assertEqual(scope["excluded_generations"], [1])
        self.assertTrue(all(row["generation"] == 2 for row in receipt["evidence_rows"]))
        self.assertEqual(receipt["decision_basis"]["effective_session_units"], 8)
        self.assertTrue(verify_ranking_receipt(receipt)["valid"])

    # ------------------------------------------------------------- legacy compat

    def test_legacy_position_map_still_works_and_yields_verifiable_receipt(self) -> None:
        plain = self.querier.search(self._request())
        first_key = plain.hits[0].sku_key
        second_key = plain.hits[1].sku_key
        resp = self.querier.search(self._request(positions={first_key: 1, second_key: 12}))
        receipt = self._receipt_dict(resp)
        self.assertEqual(receipt["evidence_mode"], "LEGACY_POSITION_MAP")
        self.assertTrue(receipt["correction_enabled"])
        self.assertEqual(receipt["decision_code"], "LEGACY_POSITION_IPS_APPLIED")
        self.assertEqual(resp.hits[0].sku_key, second_key)
        self.assertGreater(resp.hits[0].scores.ips_weight, resp.hits[1].scores.ips_weight)
        self.assertTrue(verify_ranking_receipt(receipt)["valid"])


class TestEvidenceReceiptHttpAndCli(unittest.TestCase):
    """End-to-end HTTP dispatch and CLI evidence-file coverage."""

    def test_http_ingest_query_verify_lifecycle_with_sqlite_ledger(self) -> None:
        samples = repo_root() / "sample_data"
        base_payload = json.loads((samples / "baseline_az_flavors.json").read_text(encoding="utf-8"))
        with tempfile.TemporaryDirectory() as tmp:
            runtime = CloudSkuRuntime(db_path=Path(tmp) / "evidence_http.db")
            status, pub = dispatch("POST", "/api/v1/shards/publish", payload=base_payload, runtime=runtime)
            self.assertEqual(status, 200)
            self.assertEqual(pub["commit"]["pointer"]["active_generation"], 1)

            status, routes = dispatch("GET", "/routes", runtime=runtime)
            self.assertEqual(status, 200)
            paths = {route["path"] for route in routes["routes"]}
            self.assertIn("/api/v1/query/exposure-evidence", paths)
            self.assertIn("/api/v1/query/receipt/verify", paths)

            key_a = "cn-east-1a::ecs.gn8v.8xlarge"
            key_b = "cn-east-1b::ecs.gn8v.8xlarge"
            evidence = []
            for i, pos in enumerate((12, 11, 10, 13)):
                evidence.append({"session_id": f"hot-{i}", "sku_key": key_a, "position": pos,
                                 "generation": 1, "query_text": "gpu h100"})
            for i in range(4):
                evidence.append({"session_id": f"top-{i}", "sku_key": key_b, "position": 1,
                                 "generation": 1, "query_text": "gpu h100"})

            status, ingested = dispatch(
                "POST", "/api/v1/query/exposure-evidence",
                payload={"namespace": NS, "exposure_evidence": evidence}, runtime=runtime,
            )
            self.assertEqual(status, 200)
            self.assertEqual(ingested["accepted_records"], 8)
            self.assertEqual(ingested["status_code"], "EVIDENCE_INGESTED")

            status, query_res = dispatch(
                "POST", "/api/v1/query/facets",
                payload={"namespace": NS, "text": "gpu h100", "top_k": 5}, runtime=runtime,
            )
            self.assertEqual(status, 200)
            receipt = query_res["ranking_receipt"]
            self.assertEqual(receipt["evidence_mode"], "HISTORICAL_EXPOSURE_LEDGER")
            self.assertTrue(receipt["correction_enabled"])
            self.assertEqual(receipt["active_generation"], 1)

            status, verification = dispatch(
                "POST", "/api/v1/query/receipt/verify",
                payload={"receipt": receipt}, runtime=runtime,
            )
            self.assertEqual(status, 200)
            self.assertTrue(verification["valid"], verification.get("errors"))

            # The verify endpoint also accepts a bare receipt body.
            status, verification_bare = dispatch(
                "POST", "/api/v1/query/receipt/verify", payload=receipt, runtime=runtime,
            )
            self.assertEqual(status, 200)
            self.assertTrue(verification_bare["valid"])

    def test_cli_query_with_evidence_file_emits_verifiable_receipt(self) -> None:
        samples = repo_root() / "sample_data"
        base = samples / "baseline_az_flavors.json"
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "cli_evidence.db")
            evidence_file = Path(tmp) / "evidence.json"
            evidence_file.write_text(
                json.dumps(
                    {
                        "namespace": NS,
                        "exposure_evidence": [
                            {"session_id": f"c{i}", "sku_key": "cn-east-1a::ecs.gn8v.8xlarge",
                             "position": pos, "generation": 1, "query_text": "gpu h100"}
                            for i, pos in enumerate((12, 11, 10, 13))
                        ]
                        + [
                            {"session_id": f"d{i}", "sku_key": "cn-east-1a::ecs.gn8v.16xlarge",
                             "position": 1, "generation": 1, "query_text": "gpu h100"}
                            for i in range(4)
                        ],
                    }
                ),
                encoding="utf-8",
            )

            def _run(argv: list[str]) -> dict:
                buf = io.StringIO()
                with contextlib.redirect_stdout(buf):
                    code = cli_main(["--db-path", db, *argv])
                self.assertEqual(code, 0)
                return json.loads(buf.getvalue())

            _run(["publish", "--input", str(base)])
            out = _run([
                "query", "--text", "gpu h100", "--az", "cn-east-1a", "--top-k", "3",
                "--session", "cli-session", "--evidence-file", str(evidence_file),
            ])
            receipt = out["ranking_receipt"]
            self.assertIsNotNone(receipt)
            self.assertEqual(receipt["evidence_mode"], "HISTORICAL_EXPOSURE_LEDGER")
            self.assertTrue(receipt["correction_enabled"])
            self.assertTrue(verify_ranking_receipt(receipt)["valid"])


if __name__ == "__main__":
    unittest.main()
