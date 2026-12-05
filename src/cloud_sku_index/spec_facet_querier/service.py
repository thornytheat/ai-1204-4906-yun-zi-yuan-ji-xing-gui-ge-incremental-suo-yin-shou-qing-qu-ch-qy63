"""Public service facade for M6 spec_facet_querier."""

from __future__ import annotations

from dataclasses import replace
from typing import Any, Mapping, Sequence

from cloud_sku_index.az_attr_indexer.contracts import InvertedShardSnapshot
from cloud_sku_index.capacity_tombstone_gc.service import CapacityTombstoneGcService
from cloud_sku_index.shard_pointer_vault.service import ShardPointerVaultService
from cloud_sku_index.spec_facet_querier.contracts import (
    ExposureObservation,
    FacetSearchRequest,
    FacetSearchResponse,
    RankingEvalReport,
)
from cloud_sku_index.spec_facet_querier.exposure_evidence import (
    MODE_HISTORICAL,
    MODE_LEGACY_POSITIONS,
    MODE_NONE,
    InMemoryExposureEvidenceRegistry,
    EvidenceBundle,
    build_evidence_bundle,
    build_ranking_receipt,
    coerce_observations,
    extract_evidence_list,
    parse_observation,
    verify_ranking_receipt,
)
from cloud_sku_index.spec_facet_querier.rrf_executor import (
    evaluate_ranking_metrics,
    execute_facet_rrf_search,
)


class SpecFacetQuerierService:
    """Serves consistent active-pointer SKU queries with RRF fusion, tombstone exclusion,
    adjudicated historical-exposure evidence weighting, and verifiable ranking receipts."""

    def __init__(
        self,
        pointer_vault: ShardPointerVaultService,
        tombstone_gc: CapacityTombstoneGcService,
        policy: dict[str, Any],
        evidence_registry: Any | None = None,
    ) -> None:
        self.pointer_vault = pointer_vault
        self.tombstone_gc = tombstone_gc
        self.policy = dict(policy or {})
        self.ranking_policy = dict(self.policy.get("ranking") or {})
        # Defaults to an in-process ledger; CloudSkuRuntime wires the SQLite WAL ledger.
        self.evidence_registry = evidence_registry or InMemoryExposureEvidenceRegistry()

    # ------------------------------------------------------------------ search

    def search(self, request: FacetSearchRequest) -> FacetSearchResponse:
        """Load active shard pointer & tombstones and execute RRF facet search with receipt."""
        pointer, envelope = self.pointer_vault.load_active_snapshot(request.namespace)
        shard = InvertedShardSnapshot.from_dict(envelope.payload)
        tombstoned_keys = self.tombstone_gc.get_tombstoned_sku_keys(
            request.namespace,
            generation=pointer.active_generation,
        )

        inline_records, inline_quarantine = coerce_observations(
            request.exposure_evidence,
            default_session_id=str(request.session_id or ""),
            origin="inline",
        )
        registry_records = self.evidence_registry.list_observations(request.namespace)

        bundle = build_evidence_bundle(
            query_text=request.text,
            inline_records=inline_records,
            registry_records=registry_records,
            parse_quarantine=request.evidence_quarantine + inline_quarantine,
            active_generation=pointer.active_generation,
            ranking_policy=self.ranking_policy,
            policy_overrides=request.evidence_policy_overrides,
        )

        if bundle.scope_matched_count > 0:
            # Evidence in this query's scope owns weighting (including the case where the
            # generation gate/sufficiency gate disables correction). The legacy position map
            # is intentionally not applied a second time.
            mode = MODE_HISTORICAL
            response = execute_facet_rrf_search(
                shard=shard,
                tombstoned_keys=tombstoned_keys,
                request=request,
                ranking_policy=self.ranking_policy,
                applied_weights=bundle.applied_weights,
                exposure_positions={},
            )
        elif request.exposure_positions:
            # No evidence matches this query scope: fall back to the operator-supplied
            # legacy position map (unchanged direct clipped IPS calibration).
            mode = MODE_LEGACY_POSITIONS
            response = execute_facet_rrf_search(
                shard=shard,
                tombstoned_keys=tombstoned_keys,
                request=request,
                ranking_policy=self.ranking_policy,
            )
        else:
            mode = MODE_NONE
            response = execute_facet_rrf_search(
                shard=shard,
                tombstoned_keys=tombstoned_keys,
                request=request,
                ranking_policy=self.ranking_policy,
            )

        receipt = build_ranking_receipt(
            request=request,
            response=response,
            mode=mode,
            bundle=bundle if mode == MODE_HISTORICAL else None,
            legacy_positions=request.exposure_positions if mode == MODE_LEGACY_POSITIONS else None,
            ranking_policy=self.ranking_policy,
        )
        return replace(response, ranking_receipt=receipt)

    def search_payload(self, payload: Mapping[str, Any]) -> FacetSearchResponse:
        """Build FacetSearchRequest from JSON dictionary and execute search."""
        session_id = payload.get("session_id") or payload.get("session") or payload.get("sessionId") or payload.get("sid")
        raw_evidence = extract_evidence_list(payload)
        evidence_records: list[ExposureObservation] = []
        evidence_quarantine: list[dict[str, Any]] = []
        for seq, item in enumerate(raw_evidence):
            obs, rejected = parse_observation(
                item,
                default_session_id=str(session_id or ""),
                origin="inline",
                seq=seq,
            )
            if obs is not None:
                evidence_records.append(obs)
            elif rejected is not None:
                evidence_quarantine.append(rejected)

        overrides = payload.get("evidence_policy") or payload.get("evidence_weighting_overrides")
        req = FacetSearchRequest(
            namespace=str(payload.get("namespace") or "prod-compute-cn"),
            text=str(payload.get("text") or ""),
            az_filter=str(payload["az_filter"]) if payload.get("az_filter") else None,
            family_filter=str(payload["family_filter"]) if payload.get("family_filter") else None,
            target_specs={
                str(k): float(v)
                for k, v in (payload.get("target_specs") or {}).items()
            },
            min_vcpu=float(payload["min_vcpu"]) if payload.get("min_vcpu") is not None else None,
            min_memory_gib=(
                float(payload["min_memory_gib"]) if payload.get("min_memory_gib") is not None else None
            ),
            max_price_per_hr=(
                float(payload["max_price_per_hr"]) if payload.get("max_price_per_hr") is not None else None
            ),
            top_k=int(payload.get("top_k") or 5),
            exposure_positions={
                str(k): int(v)
                for k, v in (payload.get("exposure_positions") or {}).items()
            },
            lexical_score_scale=float(payload.get("lexical_score_scale") or 1.0),
            spec_score_scale=float(payload.get("spec_score_scale") or 1.0),
            session_id=str(session_id) if session_id else None,
            exposure_evidence=tuple(evidence_records),
            evidence_quarantine=tuple(evidence_quarantine),
            evidence_policy_overrides=dict(overrides) if isinstance(overrides, Mapping) else None,
        )
        return self.search(req)

    # ------------------------------------------------------- evidence ledger

    def record_exposure_evidence(
        self,
        namespace: str,
        records: Sequence[Any],
        *,
        session_id: str | None = None,
        origin: str = "ingest",
    ) -> dict[str, Any]:
        """Validate and append historical exposure records to the evidence ledger.

        Records missing an explicit generation are stamped with the namespace's
        current active generation at ingestion time when a pointer exists, so the
        generation-isolation gate can always bind them to a concrete generation.
        """
        observations, quarantine = coerce_observations(
            records,
            default_session_id=str(session_id or ""),
            origin=origin,
        )
        active_pointer = self.pointer_vault.get_active_pointer(namespace)
        active_generation = active_pointer.active_generation if active_pointer is not None else None
        stamped: list[ExposureObservation] = []
        for obs in observations:
            if obs.generation is None and active_generation is not None:
                stamped.append(replace(obs, generation=active_generation))
            else:
                stamped.append(obs)
        accepted = self.evidence_registry.add_many(namespace, stamped)
        return {
            "namespace": namespace,
            "accepted_records": accepted,
            "rejected_records": len(quarantine),
            "quarantine": list(quarantine),
            "active_generation": active_generation,
            "ledger_total_records": self.evidence_registry.count(namespace),
        }

    def ingest_exposure_evidence(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        """JSON payload entry point for ``POST /api/v1/query/exposure-evidence``."""
        namespace = str(payload.get("namespace") or "prod-compute-cn")
        session_id = payload.get("session_id") or payload.get("session")
        records = extract_evidence_list(payload)
        if not records and isinstance(payload.get("records"), list):
            records = [item for item in payload["records"] if isinstance(item, Mapping)]
        report = self.record_exposure_evidence(
            namespace,
            records,
            session_id=str(session_id) if session_id else None,
            origin=str(payload.get("origin") or "api_ingest"),
        )
        report["status_code"] = "EVIDENCE_INGESTED" if report["accepted_records"] > 0 else (
            "EVIDENCE_ALL_REJECTED" if report["rejected_records"] else "EVIDENCE_EMPTY_BATCH"
        )
        return report

    def record_response_exposures(
        self,
        session_id: str,
        response: FacetSearchResponse,
        *,
        query_text: str | None = None,
    ) -> dict[str, Any]:
        """Record a served response's ranks as exposure evidence for one session.

        This closes the session loop: repeated queries in the same session append
        rows that the adjudication collapses to one unit per model.
        """
        records = [
            ExposureObservation(
                sku_key=hit.sku_key,
                position=hit.rank,
                session_id=str(session_id),
                generation=response.active_generation,
                query_ref=query_text if query_text is not None else None,
                origin="served_response",
            )
            for hit in response.hits
        ]
        return self.record_exposure_evidence(
            response.namespace,
            records,
            session_id=str(session_id),
            origin="served_response",
        )

    def verify_receipt(self, receipt: Mapping[str, Any]) -> dict[str, Any]:
        """Verify a ranking receipt's digest and recomputable ranking/weight logic."""
        return verify_ranking_receipt(receipt)

    # ------------------------------------------------------- name aliases

    def record_exposures(
        self,
        namespace: str,
        records: Sequence[Any],
        *,
        session_id: str | None = None,
        origin: str = "ingest",
    ) -> dict[str, Any]:
        """Alias for :meth:`record_exposure_evidence`."""
        return self.record_exposure_evidence(
            namespace, records, session_id=session_id, origin=origin
        )

    def add_exposure_evidence(
        self,
        namespace: str,
        records: Sequence[Any],
        *,
        session_id: str | None = None,
        origin: str = "ingest",
    ) -> dict[str, Any]:
        """Alias for :meth:`record_exposure_evidence`."""
        return self.record_exposure_evidence(
            namespace, records, session_id=session_id, origin=origin
        )

    def submit_exposure_evidence(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        """Alias for :meth:`ingest_exposure_evidence`."""
        return self.ingest_exposure_evidence(payload)

    # ------------------------------------------------------------- evaluation

    def evaluate_query(
        self,
        retrieved_keys: Sequence[str],
        relevant_keys: Sequence[str],
        exposure_positions: Mapping[str, int] | None = None,
    ) -> RankingEvalReport:
        """Evaluate ranking quality safely on empty positive or empty retrieved sets."""
        return evaluate_ranking_metrics(
            retrieved_keys=retrieved_keys,
            relevant_keys=relevant_keys,
            exposure_positions=exposure_positions,
            ips_gamma=float(self.ranking_policy.get("ips_gamma", 0.7)),
            ips_propensity_floor=float(self.ranking_policy.get("ips_propensity_floor", 0.15)),
        )

    def evaluate_query_suite(self, suite_payload: Mapping[str, Any]) -> dict[str, Any]:
        """Run a batch of facet search queries and aggregate empty-safe evaluation diagnostics."""
        namespace = str(suite_payload.get("namespace") or "prod-compute-cn")
        items = suite_payload.get("queries") or []
        results: list[dict[str, Any]] = []
        empty_positive_total = 0
        empty_hit_total = 0

        for item in items:
            query_body = dict(item)
            query_body.setdefault("namespace", namespace)
            resp = self.search_payload(query_body)
            retrieved = [h.sku_key for h in resp.hits]
            relevant = [str(k) for k in (item.get("relevant_keys") or [])]
            metrics = self.evaluate_query(
                retrieved_keys=retrieved,
                relevant_keys=relevant,
                exposure_positions=item.get("exposure_positions"),
            )
            empty_positive_total += metrics.empty_positive_queries
            if resp.empty_hit:
                empty_hit_total += 1
            results.append(
                {
                    "query_id": str(item.get("query_id") or f"q-{len(results) + 1}"),
                    "response": resp.to_dict(),
                    "metrics": metrics.to_dict(),
                }
            )

        return {
            "namespace": namespace,
            "query_count": len(results),
            "empty_hit_queries": empty_hit_total,
            "empty_positive_queries": empty_positive_total,
            "results": results,
        }
