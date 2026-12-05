"""Command-line interface and pipeline runner for cloud_sku_index."""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from pathlib import Path
from typing import Any

from cloud_sku_index.az_attr_indexer import AzAttrIndexerService, InvertedShardSnapshot
from cloud_sku_index.capacity_tombstone_gc import (
    CapacityTombstoneGcService,
    SkuCapacitySignal,
)
from cloud_sku_index.compute_index_ledger import (
    ComputeIndexLedgerService,
    IntakeConservationInput,
)
from cloud_sku_index.core.shard_sqlite import (
    CloudSkuIndexError,
    ShardSqliteStore,
    load_shard_policy,
)
from cloud_sku_index.flavor_stream_intake import (
    FlavorDeltaEvent,
    FlavorStreamIntakeService,
    ReservationWindow,
)
from cloud_sku_index.shard_pointer_vault import (
    PointerCommitRequest,
    ShardPointerVaultService,
)
from cloud_sku_index.spec_facet_querier import (
    FacetSearchRequest,
    SpecFacetQuerierService,
)
from cloud_sku_index.spec_facet_querier.exposure_evidence import (
    SqliteExposureEvidenceRegistry,
)
from cloud_sku_index.zone_rollback_guard import ZoneRollbackGuardService


def repo_root() -> Path:
    """Resolve repository root directory from package location."""
    return Path(__file__).resolve().parents[2]


def _doc_dict_to_event(doc: dict[str, Any]) -> FlavorDeltaEvent:
    raw_specs = doc.get("raw_specs") or {}
    tokens = doc.get("tokens") or []
    tags = tuple(sorted({t[4:] for t in tokens if isinstance(t, str) and t.startswith("tag:")}))
    ev_ts = int(doc.get("event_ts", 0))
    return FlavorDeltaEvent(
        event_id=f"restored-{doc['sku_key']}",
        sku_id=str(doc["sku_id"]),
        az_code=str(doc["az_code"]),
        sku_key=str(doc["sku_key"]),
        family=str(doc["family"]),
        vcpu=float(raw_specs.get("vcpu", 1.0)),
        memory_gib=float(raw_specs.get("memory_gib", 1.0)),
        nvme_gb=float(raw_specs.get("nvme_gb", 0.0)),
        net_gbps=float(raw_specs.get("net_gbps", 0.0)),
        price_per_hr=float(raw_specs.get("price_per_hr", 0.1)),
        stock_units=int(doc.get("stock_units", 0)),
        op_type=str(doc.get("op_type", "UPSERT")),
        event_ts=ev_ts,
        window=ReservationWindow(start_ts=ev_ts, end_ts=ev_ts + 300),
        tags=tags,
        az_health=str(doc.get("az_health", "HEALTHY")),
        reserved_pool=bool(doc.get("reserved_pool", False)),
        drain_flag=bool(doc.get("drain_flag", False)),
    )


class CloudSkuRuntime:
    """Wires all 7 independent domain services over one SQLite WAL store and policy."""

    def __init__(self, db_path: str | Path, policy_path: str | Path | None = None) -> None:
        self.db_path = Path(db_path)
        self.policy = load_shard_policy(policy_path)
        self.store = ShardSqliteStore(self.db_path)
        self.intake = FlavorStreamIntakeService(
            default_window_seconds=int(self.policy.get("window_seconds", 300))
        )
        self.indexer = AzAttrIndexerService(self.policy)
        self.pointer_vault = ShardPointerVaultService(self.store)
        self.tombstone_gc = CapacityTombstoneGcService(self.store, self.pointer_vault, self.policy)
        self.rollback_guard = ZoneRollbackGuardService(
            self.store, self.pointer_vault, self.tombstone_gc, self.policy
        )
        self.evidence_registry = SqliteExposureEvidenceRegistry(self.store)
        self.querier = SpecFacetQuerierService(
            self.pointer_vault,
            self.tombstone_gc,
            self.policy,
            evidence_registry=self.evidence_registry,
        )
        self.ledger = ComputeIndexLedgerService(self.store, self.pointer_vault, self.tombstone_gc)

    def publish_batch_payload(
        self,
        payload: dict[str, Any],
        override_cutoff_ts: int | None = None,
        expected_version_override: int | None = None,
        reason: str = "cli_publish",
    ) -> dict[str, Any]:
        """Execute M1 -> M2 -> M4 -> M3 -> M7 incremental publish workflow."""
        intake_summary = self.intake.ingest_payload(payload, override_cutoff_ts=override_cutoff_ts)
        namespace = intake_summary.namespace

        baseline_events: dict[str, FlavorDeltaEvent] = {}
        active_ptr = self.pointer_vault.get_active_pointer(namespace)
        if active_ptr is not None:
            prev_snap = self.pointer_vault.load_snapshot(namespace, active_ptr.active_generation)
            for sku_key, doc_dict in (prev_snap.payload.get("documents") or {}).items():
                baseline_events[sku_key] = _doc_dict_to_event(doc_dict)

        merged_events = self.intake.merge_catalog_state(baseline_events, intake_summary.accepted_events)
        next_gen, current_ver = self.pointer_vault.next_generation_and_version(namespace)
        expected_ver = expected_version_override if expected_version_override is not None else current_ver

        shard: InvertedShardSnapshot = self.indexer.build_shard(
            events_by_sku=merged_events,
            namespace=namespace,
            generation=next_gen,
        )
        commit_outcome = self.pointer_vault.try_commit_generation(
            PointerCommitRequest(
                namespace=namespace,
                generation=next_gen,
                shard_id=shard.shard_id,
                expected_version=expected_ver,
                config_fingerprint=shard.config_fingerprint,
                shard_payload=shard.to_dict(),
                doc_count=len(shard.documents),
                reason=reason,
            )
        )
        if not commit_outcome.accepted:
            return {
                "status": "REJECTED",
                "intake": intake_summary.to_dict(),
                "commit": commit_outcome.to_dict(),
            }

        signals = [
            SkuCapacitySignal(
                sku_key=ev.sku_key,
                az_code=ev.az_code,
                sku_id=ev.sku_id,
                stock_units=ev.stock_units,
                op_type=ev.op_type,
                az_health=ev.az_health,
                reserved_pool=ev.reserved_pool,
                drain_flag=ev.drain_flag,
            )
            for ev in merged_events.values()
        ]
        tombstone_report = self.tombstone_gc.apply_signals(
            namespace=namespace,
            signals=signals,
            generation=next_gen,
        )
        intake_conservation = IntakeConservationInput(
            batch_id=intake_summary.batch_id,
            total_input_count=intake_summary.total_input_count,
            accepted_count=len(intake_summary.accepted_events),
            future_leak_count=intake_summary.future_leak_count,
            invalid_record_count=intake_summary.invalid_record_count,
        )
        sheet = self.ledger.reconcile_namespace(
            namespace=namespace,
            rollback_events=self.rollback_guard.list_rollback_events(namespace),
            intake_input=intake_conservation,
        )
        return {
            "status": "PUBLISHED",
            "intake": intake_summary.to_dict(),
            "shard_id": shard.shard_id,
            "constant_features": list(shard.constant_features),
            "commit": commit_outcome.to_dict(),
            "tombstones": tombstone_report.to_dict(),
            "ledger": sheet.to_dict(),
        }


def run_demo_scenario(db_path: str | Path | None = None, policy_path: str | Path | None = None) -> dict[str, Any]:
    """Run healthy end-to-end baseline -> incremental -> tombstone -> query -> ledger scenario."""
    samples = repo_root() / "sample_data"
    with tempfile.TemporaryDirectory(prefix="cloud_sku_demo_") as tmp_dir:
        resolved_db = Path(db_path) if db_path else Path(tmp_dir) / "demo.db"
        export_json = Path(tmp_dir) / "demo_verification_sheet.json"
        runtime = CloudSkuRuntime(db_path=resolved_db, policy_path=policy_path)

        base_payload = json.loads((samples / "baseline_az_flavors.json").read_text(encoding="utf-8"))
        inc_payload = json.loads((samples / "incremental_release_deltas.json").read_text(encoding="utf-8"))
        query_suite = json.loads((samples / "facet_search_queries.json").read_text(encoding="utf-8"))

        stage_order = runtime.rollback_guard.verify_stage_dag()
        step1 = runtime.publish_batch_payload(base_payload, reason="baseline_publish")
        step2 = runtime.publish_batch_payload(inc_payload, reason="incremental_publish")

        namespace = base_payload["namespace"]
        query_eval = runtime.querier.evaluate_query_suite(query_suite)
        served_keys = [
            hit["sku_key"]
            for q in query_eval["results"]
            for hit in q["response"]["hits"]
        ]
        sheet = runtime.ledger.reconcile_namespace(
            namespace=namespace,
            rollback_events=runtime.rollback_guard.list_rollback_events(namespace),
            observed_served_keys=served_keys,
            export_path=export_json,
        )
        export_check = runtime.ledger.verify_exported_snapshot(export_json)

        return {
            "scenario": "demo",
            "journal_mode": runtime.store.journal_mode(),
            "stage_dag_order": list(stage_order),
            "baseline_publish": {
                "status": step1["status"],
                "shard_id": step1["shard_id"],
                "active_generation": step1["commit"]["pointer"]["active_generation"],
                "lock_version": step1["commit"]["pointer"]["lock_version"],
            },
            "incremental_publish": {
                "status": step2["status"],
                "shard_id": step2["shard_id"],
                "active_generation": step2["commit"]["pointer"]["active_generation"],
                "lock_version": step2["commit"]["pointer"]["lock_version"],
                "tombstoned_keys": step2["tombstones"]["tombstoned_keys"],
            },
            "query_suite": query_eval,
            "verification_sheet": sheet.to_dict(),
            "snapshot_integrity": export_check,
        }


def run_degraded_scenario(db_path: str | Path | None = None, policy_path: str | Path | None = None) -> dict[str, Any]:
    """Run degraded fault injection verifying /23/26/32/42/43/50/54 end-to-end."""
    samples = repo_root() / "sample_data"
    with tempfile.TemporaryDirectory(prefix="cloud_sku_degraded_") as tmp_dir:
        resolved_db = Path(db_path) if db_path else Path(tmp_dir) / "degraded.db"
        export_json = Path(tmp_dir) / "degraded_verification_sheet.json"
        runtime = CloudSkuRuntime(db_path=resolved_db, policy_path=policy_path)

        base_payload = json.loads((samples / "baseline_az_flavors.json").read_text(encoding="utf-8"))
        inc_payload = json.loads((samples / "incremental_release_deltas.json").read_text(encoding="utf-8"))
        deg_payload = json.loads((samples / "degraded_fault_batch.json").read_text(encoding="utf-8"))
        rb_payload = json.loads((samples / "rollback_trigger_batch.json").read_text(encoding="utf-8"))
        namespace = base_payload["namespace"]

        runtime.publish_batch_payload(base_payload, reason="baseline_publish")
        runtime.publish_batch_payload(inc_payload, reason="healthy_incremental")

        # 1. Stale optimistic-lock version rejected + Future TS leak quarantined
        stale_attempt = runtime.publish_batch_payload(
            deg_payload,
            expected_version_override=int(deg_payload.get("stale_expected_version", 0)),
            reason="stale_version_probe",
        )

        # 2. Constant-variance + large offset Welford build
        const_only = [
            rec for rec in deg_payload["records"]
            if rec["event_id"].startswith("evt-deg-const-")
        ]
        const_intake = runtime.intake.ingest_payload(
            {
                "batch_id": "const-welford-check",
                "namespace": namespace,
                "cutoff_ts": deg_payload["cutoff_ts"],
                "records": const_only,
            }
        )
        const_shard = runtime.indexer.build_shard(
            events_by_sku=const_intake.latest_by_sku,
            namespace=namespace,
            generation=99,
        )

        # 3. Prime fingerprint cache, mutate upstream config -> observe auto-invalidation
        _, first_lookup = runtime.rollback_guard.get_or_compute_cached_artifact(
            namespace=namespace,
            artifact_key="facet_stats",
            compute_fn=lambda: {"tag": "v1"},
            upstream_config={"policy_version": "2026.12.01", "rrf_k": 60},
        )
        _, stale_lookup = runtime.rollback_guard.get_or_compute_cached_artifact(
            namespace=namespace,
            artifact_key="facet_stats",
            compute_fn=lambda: {"tag": "v2"},
            upstream_config={"policy_version": "2026.12.01", "rrf_k": 30},
        )

        # 4. Publish abnormal mass-soldout batch -> trigger automatic atomic rollback to gen 2
        bad_publish = runtime.publish_batch_payload(rb_payload, reason="abnormal_outage_batch")
        rb_result = runtime.rollback_guard.evaluate_and_rollback_if_needed(
            namespace=namespace,
            canary_probe_ok=bool(rb_payload.get("canary_probe_ok", False)),
        )

        # 5. Empty-hit search & empty-positive evaluation after rollback
        empty_resp = runtime.querier.search(
            FacetSearchRequest(
                namespace=namespace,
                text="nonexistent quantum photonic",
                az_filter="cn-mars-9z",
                top_k=5,
            )
        )
        empty_eval = runtime.querier.evaluate_query(
            retrieved_keys=[h.sku_key for h in empty_resp.hits],
            relevant_keys=[],
        )

        # 6. Post-rollback conservation verification sheet
        sheet = runtime.ledger.reconcile_namespace(
            namespace=namespace,
            rollback_events=runtime.rollback_guard.list_rollback_events(namespace),
            export_path=export_json,
        )
        gc_report = runtime.tombstone_gc.run_gc_sweep(namespace=namespace, retain_generations=1)

        return {
            "scenario": "degraded",
            "stale_version_rejection": stale_attempt["commit"],
            "future_ts_quarantined_count": stale_attempt["intake"]["future_leak_count"],
            "welford_constant_features": list(const_shard.constant_features),
            "welford_nvme_variance": const_shard.welford_stats["nvme_gb"].variance,
            "cache_drift_guard": {
                "initial_status": first_lookup.status_code,
                "after_config_change_status": stale_lookup.status_code,
            },
            "abnormal_publish_gen": bad_publish["commit"]["pointer"]["active_generation"],
            "rollback_execution": rb_result.to_dict(),
            "empty_hit_query": empty_resp.to_dict(),
            "empty_positive_eval": empty_eval.to_dict(),
            "gc_sweep": gc_report.to_dict(),
            "verification_sheet": sheet.to_dict(),
        }


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="cloud_sku_index.cli",
        description="Cloud compute SKU incremental shard index and sold-out rollback CLI",
    )
    parser.add_argument(
        "--db-path",
        default=os.environ.get("CLOUD_SKU_DB_PATH", "data/cloud_sku_index.db"),
        help="SQLite WAL database path",
    )
    parser.add_argument(
        "--policy-path",
        default=os.environ.get("CLOUD_SKU_POLICY_PATH"),
        help="Path to sku_shard_policy.json",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("demo", help="Run healthy baseline + incremental + tombstone + query + ledger demo")
    sub.add_parser("degraded", help="Run degraded fault-injection scenario covering all guardrails")

    p_pub = sub.add_parser("publish", help="Ingest a flavor delta JSON file and publish active shard")
    p_pub.add_argument("--input", required=True, help="Path to flavor delta batch JSON file")
    p_pub.add_argument("--cutoff-ts", type=int, default=None, help="Override causal cutoff timestamp")
    p_pub.add_argument("--expected-version", type=int, default=None, help="Optimistic lock version")

    p_tomb = sub.add_parser("tombstone", help="Apply a sold-out/outage tombstone signal and optional GC")
    p_tomb.add_argument("--namespace", default="prod-compute-cn")
    p_tomb.add_argument("--az", required=True, help="Availability zone code")
    p_tomb.add_argument("--sku", required=True, help="Compute SKU identifier")
    p_tomb.add_argument("--stock", type=int, default=0)
    p_tomb.add_argument("--az-health", default="HEALTHY", choices=["HEALTHY", "DEGRADED", "OUTAGE"])
    p_tomb.add_argument("--reserved-pool", action="store_true")
    p_tomb.add_argument("--drain", action="store_true")
    p_tomb.add_argument("--gc", action="store_true", help="Run tombstone GC sweep after applying")

    p_rb = sub.add_parser("rollback", help="Evaluate release health or force atomic generation rollback")
    p_rb.add_argument("--namespace", default="prod-compute-cn")
    p_rb.add_argument("--target-generation", type=int, default=None)
    p_rb.add_argument("--force", action="store_true")
    p_rb.add_argument("--canary-failed", action="store_true")
    p_rb.add_argument("--reason", default="")

    p_q = sub.add_parser("query", help="Run RRF facet search under active shard pointer")
    p_q.add_argument("--namespace", default="prod-compute-cn")
    p_q.add_argument("--text", default="")
    p_q.add_argument("--az", default=None)
    p_q.add_argument("--family", default=None)
    p_q.add_argument("--top-k", type=int, default=5)
    p_q.add_argument("--vcpu", type=float, default=None)
    p_q.add_argument("--memory-gib", type=float, default=None)
    p_q.add_argument(
        "--session",
        default=None,
        help="Session id used for same-session exposure dedup of historical evidence",
    )
    p_q.add_argument(
        "--evidence-file",
        default=None,
        help="JSON file with historical exposure records (a list or {exposure_evidence: [...]}); "
        "the response includes a verifiable ranking receipt",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    try:
        if args.command == "demo":
            result = run_demo_scenario(policy_path=args.policy_path)
        elif args.command == "degraded":
            result = run_degraded_scenario(policy_path=args.policy_path)
        else:
            runtime = CloudSkuRuntime(db_path=args.db_path, policy_path=args.policy_path)
            if args.command == "publish":
                payload = json.loads(Path(args.input).read_text(encoding="utf-8"))
                result = runtime.publish_batch_payload(
                    payload,
                    override_cutoff_ts=args.cutoff_ts,
                    expected_version_override=args.expected_version,
                )
            elif args.command == "tombstone":
                sku_key = f"{args.az}::{args.sku}"
                signal = SkuCapacitySignal(
                    sku_key=sku_key,
                    az_code=args.az,
                    sku_id=args.sku,
                    stock_units=args.stock,
                    op_type="SOLDOUT" if args.stock <= 0 else "UPSERT",
                    az_health=args.az_health,
                    reserved_pool=args.reserved_pool,
                    drain_flag=args.drain,
                )
                report = runtime.tombstone_gc.apply_signals(args.namespace, [signal])
                result = {"tombstone_apply": report.to_dict()}
                if args.gc:
                    result["gc_sweep"] = runtime.tombstone_gc.run_gc_sweep(args.namespace).to_dict()
            elif args.command == "rollback":
                rb = runtime.rollback_guard.evaluate_and_rollback_if_needed(
                    namespace=args.namespace,
                    canary_probe_ok=not args.canary_failed,
                    force_rollback=args.force,
                    target_generation=args.target_generation,
                    operator_reason=args.reason,
                )
                result = rb.to_dict()
            elif args.command == "query":
                target_specs: dict[str, float] = {}
                if args.vcpu is not None:
                    target_specs["vcpu"] = args.vcpu
                if args.memory_gib is not None:
                    target_specs["memory_gib"] = args.memory_gib
                evidence_records: list[dict[str, Any]] = []
                if args.evidence_file:
                    evidence_payload = json.loads(Path(args.evidence_file).read_text(encoding="utf-8"))
                    if isinstance(evidence_payload, list):
                        evidence_records = [item for item in evidence_payload if isinstance(item, dict)]
                    elif isinstance(evidence_payload, dict):
                        for evidence_key in (
                            "exposure_evidence",
                            "exposure_events",
                            "exposure_records",
                            "evidence",
                            "records",
                            "exposures",
                        ):
                            candidate = evidence_payload.get(evidence_key)
                            if isinstance(candidate, list):
                                evidence_records = [item for item in candidate if isinstance(item, dict)]
                                break
                        else:
                            evidence_records = [evidence_payload]
                resp = runtime.querier.search(
                    FacetSearchRequest(
                        namespace=args.namespace,
                        text=args.text,
                        az_filter=args.az,
                        family_filter=args.family,
                        target_specs=target_specs,
                        top_k=args.top_k,
                        session_id=args.session,
                        exposure_evidence=tuple(evidence_records),
                    )
                )
                result = resp.to_dict()
            else:
                result = {"error": f"unknown command {args.command}"}
                print(json.dumps(result, ensure_ascii=False, indent=2))
                return 2
    except CloudSkuIndexError as exc:
        print(json.dumps({"error": exc.to_dict()}, ensure_ascii=False, indent=2))
        return 1

    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
