"""Historical exposure evidence adjudication for M6 spec_facet_querier.

This module settles the evidence-weighting calibration for the spec search
interface and produces a *verifiable ranking receipt*:

* **Count accumulation is rejected as a quality signal.** Raw appearance counts
  conflate a candidate's historical slot advantage with relevance (a model that
  used to sit at position 1 is re-exposed on every hot-word query and accumulates
  counts). Counts are used only as reliability units for shrinkage and as the
  sufficiency gate -- never as an additive score or weight.
* **Unshrunk position-only IPS is rejected for small samples.** A single noisy
  position (e.g. slot 12) would otherwise produce a near-cap multiplier and
  amplify sampling noise. Position evidence is aggregated over session-unique
  units (median slot), then the IPS multiplier is shrunk toward neutral 1.0
  with an empirical-Bayes style reliability factor ``alpha = n / (n + kappa)``.
* **Session dedup.** Repeated executions of the same query inside one session
  must not re-weight the same model: evidence rows collapse by
  ``(session_id, query_fingerprint, sku_key)`` to one unit.
* **Generation isolation.** Evidence is bound to the active shard generation.
  Records carrying an explicit foreign generation are quarantined and never
  merged into the active generation's weights -- a failed generation switch
  therefore cannot blend two generations' evidence.
* **Sufficiency gate.** When the deduped evidence base is too thin, correction
  is disabled and the receipt records the decision code and the exact basis
  (actual vs required units/covered SKUs, quarantined records).

The receipt carries a SHA-256 digest over its canonical verifiable core and
:func:`verify_ranking_receipt` recomputes the digest, the weight arithmetic,
the gate consistency, and the final ranking order.

Standard library only.
"""

from __future__ import annotations

import statistics
import threading
from dataclasses import dataclass, replace
from typing import Any, Mapping, Sequence

from cloud_sku_index.core.shard_sqlite import (
    ShardSqliteStore,
    canonical_sha256,
    utc_now_iso,
)
from cloud_sku_index.spec_facet_querier.contracts import (
    EvidenceWeightRow,
    ExposureObservation,
    ReceiptRankingRow,
    RankingReceipt,
)
from cloud_sku_index.spec_facet_querier.rrf_executor import compute_ips_weight

RECEIPT_VERSION = "ranking-receipt-v1"
EVIDENCE_SCHEME = "position_ips_session_dedup_shrunk_v1"

# Evidence modes
MODE_HISTORICAL = "HISTORICAL_EXPOSURE_LEDGER"
MODE_LEGACY_POSITIONS = "LEGACY_POSITION_MAP"
MODE_NONE = "NONE"

# Decision codes
DECISION_SUFFICIENT = "EVIDENCE_SUFFICIENT"
DECISION_INSUFFICIENT = "INSUFFICIENT_EVIDENCE"
DECISION_NO_EVIDENCE = "NO_EXPOSURE_EVIDENCE"
DECISION_POLICY_DISABLED = "EVIDENCE_CORRECTION_DISABLED"
DECISION_LEGACY_IPS = "LEGACY_POSITION_IPS_APPLIED"

DIGEST_EXCLUDED_KEYS = ("receipt_sha256", "generated_at", "receipt_id")

DEFAULT_EVIDENCE_POLICY: dict[str, Any] = {
    "scheme": EVIDENCE_SCHEME,
    "ips_gamma": 0.7,
    "propensity_floor": 0.15,
    # Prior strength kappa: n session-units vs kappa pseudo-units of neutral
    # prior. n=1 -> alpha=1/3 (strong shrinkage), n=kappa -> alpha=1/2.
    "reliability_prior_strength": 2.0,
    # Global sufficiency gate on deduped session units and covered SKUs.
    "min_total_units": 4,
    "min_covered_skus": 2,
    "session_dedup": True,
    "generation_scope": "active_only",
    "enable_correction": True,
    "digest_algorithm": "sha256",
}

# Payload aliases accepted by the JSON/HTTP layer.
EVIDENCE_LIST_KEYS = (
    "exposure_evidence",
    "exposure_events",
    "exposure_records",
    "exposure_log",
    "exposures",
    "evidence",
)
_SESSION_KEYS = ("session_id", "session", "sessionId", "sid")
_SKU_KEYS = ("sku_key", "skuKey", "sku")
_POSITION_KEYS = ("position", "pos", "rank", "slot", "exposure_position")
_GENERATION_KEYS = ("generation", "shard_generation", "gen")
_QUERY_KEYS = ("query_text", "query", "text", "q", "query_key", "queryKey")
_EVENT_ID_KEYS = ("event_id", "evidence_id", "id")
_OBSERVED_AT_KEYS = ("observed_at", "timestamp", "ts", "occurred_at")


# ---------------------------------------------------------------------------
# Policy and query scoping
# ---------------------------------------------------------------------------


def merge_evidence_policy(
    ranking_policy: Mapping[str, Any] | None,
    overrides: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Merge defaults <- config ``ranking.evidence_weighting`` <- request overrides."""
    policy = dict(DEFAULT_EVIDENCE_POLICY)
    section: Mapping[str, Any] | dict[str, Any] = {}
    if isinstance(ranking_policy, Mapping):
        section = ranking_policy.get("evidence_weighting") or ranking_policy.get("evidence") or {}
    if isinstance(section, Mapping):
        for key, value in section.items():
            if value is not None:
                policy[key] = value
    if isinstance(overrides, Mapping):
        for key, value in overrides.items():
            if value is not None:
                policy[key] = value

    policy["ips_gamma"] = max(0.0, float(policy["ips_gamma"]))
    policy["propensity_floor"] = min(1.0, max(1e-6, float(policy["propensity_floor"])))
    policy["reliability_prior_strength"] = max(0.0, float(policy["reliability_prior_strength"]))
    policy["min_total_units"] = max(0, int(policy["min_total_units"]))
    policy["min_covered_skus"] = max(0, int(policy["min_covered_skus"]))
    policy["session_dedup"] = bool(policy["session_dedup"])
    policy["enable_correction"] = bool(policy["enable_correction"])
    policy["scheme"] = str(policy.get("scheme") or EVIDENCE_SCHEME)
    return policy


def query_fingerprint(text: str | None) -> str:
    """Stable content fingerprint for a query string (token-canonicalized)."""
    from cloud_sku_index.spec_facet_querier.rrf_executor import tokenize_query_text

    tokens = list(tokenize_query_text(str(text or "")))
    return "qfp:" + canonical_sha256(tokens)


def query_ref_matches(record_query_ref: str | None, request_text: str | None) -> bool:
    """Match an evidence record's query scope against the executing query.

    Records without any query reference are query-agnostic and apply to every
    query. Explicit refs match by canonical token fingerprint, raw canonical
    text, or an already-computed ``qfp:``/``sha256:`` fingerprint.
    """
    if record_query_ref is None or str(record_query_ref).strip() == "":
        return True
    ref = str(record_query_ref).strip()
    target_fp = query_fingerprint(request_text)
    if ref == target_fp:
        return True
    if ref.startswith(("qfp:", "sha256:")):
        return ref == target_fp or ref.removeprefix("qfp:") == target_fp.removeprefix("qfp:")
    return query_fingerprint(ref) == target_fp


# ---------------------------------------------------------------------------
# Record parsing / coercion
# ---------------------------------------------------------------------------


def _first_present(raw: Mapping[str, Any], keys: Sequence[str]) -> Any:
    for key in keys:
        if key in raw and raw[key] is not None and str(raw[key]).strip() != "":
            return raw[key]
    return None


def _parse_int(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value) if value.is_integer() else None
    if isinstance(value, str):
        text = value.strip()
        try:
            return int(text)
        except ValueError:
            try:
                number = float(text)
            except ValueError:
                return None
            return int(number) if number.is_integer() else None
    return None


def parse_observation(
    raw: Mapping[str, Any],
    *,
    default_session_id: str = "",
    origin: str = "inline",
    seq: int = 0,
) -> tuple[ExposureObservation | None, dict[str, Any] | None]:
    """Parse one raw evidence mapping; return ``(observation, quarantine_entry)``."""
    if not isinstance(raw, Mapping):
        return None, {"reason": "INVALID_RECORD", "seq": seq, "detail": "record is not an object"}

    sku_key = _first_present(raw, _SKU_KEYS)
    if sku_key is None:
        return None, {"reason": "MISSING_SKU_KEY", "seq": seq, "raw": _safe_raw(raw)}
    sku_key = str(sku_key).strip()
    if not sku_key:
        return None, {"reason": "MISSING_SKU_KEY", "seq": seq, "raw": _safe_raw(raw)}

    position_raw = _first_present(raw, _POSITION_KEYS)
    position = _parse_int(position_raw) if position_raw is not None else None
    if position is None or position < 1:
        return None, {
            "reason": "INVALID_POSITION",
            "seq": seq,
            "sku_key": sku_key,
            "position": position_raw,
        }

    generation_raw = _first_present(raw, _GENERATION_KEYS)
    generation: int | None = None
    if generation_raw is not None:
        generation = _parse_int(generation_raw)
        if generation is None or generation < 1:
            return None, {
                "reason": "INVALID_GENERATION",
                "seq": seq,
                "sku_key": sku_key,
                "generation": generation_raw,
            }

    session_raw = _first_present(raw, _SESSION_KEYS)
    session_id = str(session_raw).strip() if session_raw is not None else str(default_session_id or "")

    query_ref = _first_present(raw, _QUERY_KEYS)
    event_id = _first_present(raw, _EVENT_ID_KEYS)
    observed_at = _first_present(raw, _OBSERVED_AT_KEYS)

    observation = ExposureObservation(
        sku_key=sku_key,
        position=position,
        session_id=session_id,
        generation=generation,
        query_ref=str(query_ref).strip() if query_ref is not None else None,
        event_id=str(event_id).strip() if event_id is not None else None,
        observed_at=str(observed_at).strip() if observed_at is not None else None,
        origin=str(raw.get("origin") or origin),
    )
    return observation, None


def _safe_raw(raw: Mapping[str, Any]) -> dict[str, Any]:
    try:
        return {str(k): v for k, v in raw.items() if isinstance(v, (str, int, float, bool, type(None)))}
    except Exception:  # pragma: no cover - defensive
        return {}


def coerce_observations(
    items: Sequence[Any] | None,
    *,
    default_session_id: str = "",
    origin: str = "inline",
) -> tuple[tuple[ExposureObservation, ...], tuple[dict[str, Any], ...]]:
    """Coerce a mixed sequence of observations/raw mappings into validated records."""
    observations: list[ExposureObservation] = []
    quarantine: list[dict[str, Any]] = []
    for seq, item in enumerate(items or ()):
        if isinstance(item, ExposureObservation):
            if default_session_id and not item.session_id:
                observations.append(replace(item, session_id=str(default_session_id)))
            else:
                observations.append(item)
            continue
        if isinstance(item, Mapping):
            obs, rejected = parse_observation(
                item,
                default_session_id=default_session_id,
                origin=origin,
                seq=seq,
            )
            if obs is not None:
                observations.append(obs)
            elif rejected is not None:
                quarantine.append(rejected)
            continue
        quarantine.append({"reason": "INVALID_RECORD", "seq": seq, "detail": repr(item)[:200]})
    return tuple(observations), tuple(quarantine)


def extract_evidence_list(payload: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    """Extract the evidence record list from a request/ingest JSON payload."""
    for key in EVIDENCE_LIST_KEYS:
        value = payload.get(key)
        if isinstance(value, list):
            return [item for item in value if isinstance(item, Mapping)]
    return []


# ---------------------------------------------------------------------------
# Aggregation and adjudication
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class EvidenceUnit:
    """One session-unique, generation-bound evidence unit for a SKU."""

    sku_key: str
    session_id: str
    position: int
    generation: int
    seq: int


@dataclass(frozen=True)
class SkuEvidenceAggregate:
    """Adjudicated per-SKU evidence calibration."""

    sku_key: str
    units: tuple[EvidenceUnit, ...]
    positions: tuple[int, ...]
    session_units: int
    distinct_sessions: int
    position_median: float
    reliability_alpha: float
    raw_ips_weight: float
    shrunk_weight: float
    applied_weight: float


@dataclass(frozen=True)
class EvidenceBundle:
    """Result of the evidence adjudication for one query execution."""

    policy: dict[str, Any]
    active_generation: int
    query_fingerprint: str
    raw_record_count: int
    scope_matched_count: int
    scope_excluded_count: int
    generation_eligible_count: int
    generation_implicit_bound: int
    cross_generation_excluded: int
    cross_generation_generations: tuple[int, ...]
    duplicate_records_suppressed: int
    anonymous_units: int
    quarantine: tuple[dict[str, Any], ...]
    units: tuple[EvidenceUnit, ...]
    aggregates: dict[str, SkuEvidenceAggregate]
    correction_enabled: bool
    decision_code: str
    decision_message: str
    decision_basis: dict[str, Any]
    applied_weights: dict[str, float]

    @property
    def has_records(self) -> bool:
        return self.raw_record_count > 0


def _aggregate_sku(sku_key: str, units: Sequence[EvidenceUnit], policy: Mapping[str, Any]) -> SkuEvidenceAggregate:
    positions = tuple(unit.position for unit in units)
    median_position = float(statistics.median(positions))
    unit_count = len(units)
    kappa = float(policy["reliability_prior_strength"])
    alpha = (unit_count / (unit_count + kappa)) if kappa > 0.0 else 1.0
    raw_ips = float(
        compute_ips_weight(
            median_position,
            ips_gamma=float(policy["ips_gamma"]),
            propensity_floor=float(policy["propensity_floor"]),
        )
    )
    shrunk = 1.0 + alpha * (raw_ips - 1.0)
    return SkuEvidenceAggregate(
        sku_key=sku_key,
        units=tuple(units),
        positions=positions,
        session_units=unit_count,
        distinct_sessions=len({u.session_id for u in units if u.session_id})
        + sum(1 for u in units if not u.session_id),
        position_median=median_position,
        reliability_alpha=alpha,
        raw_ips_weight=raw_ips,
        shrunk_weight=shrunk,
        applied_weight=shrunk,
    )


def build_evidence_bundle(
    *,
    query_text: str | None,
    inline_records: Sequence[ExposureObservation],
    registry_records: Sequence[ExposureObservation] = (),
    parse_quarantine: Sequence[Mapping[str, Any]] = (),
    active_generation: int,
    ranking_policy: Mapping[str, Any] | None = None,
    policy_overrides: Mapping[str, Any] | None = None,
) -> EvidenceBundle:
    """Run scope matching, generation isolation, session dedup, and the gate."""
    policy = merge_evidence_policy(ranking_policy, policy_overrides)
    fingerprint = query_fingerprint(query_text)

    combined: list[ExposureObservation] = list(inline_records) + list(registry_records)
    quarantine: list[dict[str, Any]] = [dict(item) for item in parse_quarantine]
    raw_count = len(combined)

    # 1) Query-scope matching.
    scope_matched: list[tuple[int, ExposureObservation]] = []
    scope_excluded = 0
    for seq, obs in enumerate(combined):
        if query_ref_matches(obs.query_ref, query_text):
            scope_matched.append((seq, obs))
        else:
            scope_excluded += 1
            quarantine.append(
                {
                    "reason": "QUERY_SCOPE_MISMATCH",
                    "sku_key": obs.sku_key,
                    "query_ref": obs.query_ref,
                    "expected_fingerprint": fingerprint,
                }
            )

    # 2) Generation isolation: explicit foreign generations are quarantined.
    generation_eligible: list[tuple[int, ExposureObservation, int]] = []
    cross_generation = 0
    cross_generations: set[int] = set()
    implicit_bound = 0
    active_gen = int(active_generation)
    for seq, obs in scope_matched:
        if obs.generation is None:
            generation_eligible.append((seq, obs, active_gen))
            implicit_bound += 1
            continue
        record_gen = int(obs.generation)
        if record_gen != active_gen:
            cross_generation += 1
            cross_generations.add(record_gen)
            quarantine.append(
                {
                    "reason": "CROSS_GENERATION_EVIDENCE",
                    "sku_key": obs.sku_key,
                    "record_generation": record_gen,
                    "active_generation": active_gen,
                }
            )
            continue
        generation_eligible.append((seq, obs, record_gen))

    # 3) Session dedup: one unit per (session_id, sku_key); anonymous rows
    #    each remain independent units because no session identity is provable.
    units: list[EvidenceUnit] = []
    suppressed = 0
    seen_session_sku: set[tuple[str, str]] = set()
    anonymous_units = 0
    if bool(policy["session_dedup"]):
        for seq, obs, gen in generation_eligible:
            session_id = str(obs.session_id or "")
            if session_id:
                dedup_key = (session_id, obs.sku_key)
                if dedup_key in seen_session_sku:
                    suppressed += 1
                    continue
                seen_session_sku.add(dedup_key)
            else:
                anonymous_units += 1
            units.append(
                EvidenceUnit(
                    sku_key=obs.sku_key,
                    session_id=session_id,
                    position=int(obs.position),
                    generation=gen,
                    seq=seq,
                )
            )
    else:
        for seq, obs, gen in generation_eligible:
            if not obs.session_id:
                anonymous_units += 1
            units.append(
                EvidenceUnit(
                    sku_key=obs.sku_key,
                    session_id=str(obs.session_id or ""),
                    position=int(obs.position),
                    generation=gen,
                    seq=seq,
                )
            )

    # 4) Per-SKU adjudication.
    by_sku: dict[str, list[EvidenceUnit]] = {}
    for unit in units:
        by_sku.setdefault(unit.sku_key, []).append(unit)
    aggregates = {
        sku_key: _aggregate_sku(sku_key, sku_units, policy)
        for sku_key, sku_units in sorted(by_sku.items())
    }

    total_units = len(units)
    covered_skus = len(aggregates)
    min_total = int(policy["min_total_units"])
    min_covered = int(policy["min_covered_skus"])
    gate_passed = total_units >= min_total and covered_skus >= min_covered
    policy_enabled = bool(policy["enable_correction"])

    basis: dict[str, Any] = {
        "raw_records": raw_count,
        "scope_matched_records": len(scope_matched),
        "scope_excluded_records": scope_excluded,
        "generation_eligible_records": len(generation_eligible),
        "generation_implicit_bound_records": implicit_bound,
        "cross_generation_excluded_records": cross_generation,
        "cross_generation_excluded_generations": sorted(cross_generations),
        "duplicate_records_suppressed": suppressed,
        "anonymous_units": anonymous_units,
        "effective_session_units": total_units,
        "covered_skus": covered_skus,
        "required_min_total_units": min_total,
        "required_min_covered_skus": min_covered,
        "sufficiency_gate_passed": gate_passed,
        "correction_policy_enabled": policy_enabled,
        "quarantine_reasons": _reason_counts(quarantine),
    }

    if raw_count == 0:
        enabled = False
        code = DECISION_NO_EVIDENCE
        message = "No historical exposure evidence was supplied; ranking uses unscaled RRF."
    elif not gate_passed:
        enabled = False
        code = DECISION_INSUFFICIENT
        missing: list[str] = []
        if total_units < min_total:
            missing.append(f"effective_units {total_units} < required {min_total}")
        if covered_skus < min_covered:
            missing.append(f"covered_skus {covered_skus} < required {min_covered}")
        message = (
            "Historical sample base is insufficient for stable evidence correction; "
            "correction disabled and ranking falls back to raw RRF. Basis: " + "; ".join(missing) + "."
        )
    elif not policy_enabled:
        enabled = False
        code = DECISION_POLICY_DISABLED
        message = "Evidence is sufficient but correction is disabled by policy override."
    else:
        enabled = True
        code = DECISION_SUFFICIENT
        message = (
            f"Evidence gate passed ({total_units} deduped session units across {covered_skus} SKUs); "
            "session-deduped, position-IPS reliability-shrunk weights applied."
        )

    if enabled:
        applied_weights = {sku: agg.applied_weight for sku, agg in aggregates.items()}
    else:
        applied_weights = {sku: 1.0 for sku in aggregates}

    return EvidenceBundle(
        policy=policy,
        active_generation=active_gen,
        query_fingerprint=fingerprint,
        raw_record_count=raw_count,
        scope_matched_count=len(scope_matched),
        scope_excluded_count=scope_excluded,
        generation_eligible_count=len(generation_eligible),
        generation_implicit_bound=implicit_bound,
        cross_generation_excluded=cross_generation,
        cross_generation_generations=tuple(sorted(cross_generations)),
        duplicate_records_suppressed=suppressed,
        anonymous_units=anonymous_units,
        quarantine=tuple(quarantine),
        units=tuple(units),
        aggregates=aggregates,
        correction_enabled=enabled,
        decision_code=code,
        decision_message=message,
        decision_basis=basis,
        applied_weights=applied_weights,
    )


def _reason_counts(quarantine: Sequence[Mapping[str, Any]]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for entry in quarantine:
        reason = str(entry.get("reason") or "UNKNOWN")
        counts[reason] = counts.get(reason, 0) + 1
    return dict(sorted(counts.items()))


# ---------------------------------------------------------------------------
# Receipt assembly and verification
# ---------------------------------------------------------------------------


def _calibration_section(policy: Mapping[str, Any], *, variant: str) -> dict[str, Any]:
    return {
        "scheme": str(policy.get("scheme") or EVIDENCE_SCHEME),
        "weighting_variant": variant,
        "formula": (
            "pi(p)=max(floor, p^-gamma); w_raw=1/pi(median_position); "
            "alpha=n/(n+kappa); w_applied=1+alpha*(w_raw-1) when the sufficiency gate passes, "
            "otherwise w_applied=1"
        ),
        "ips_gamma": float(policy["ips_gamma"]),
        "propensity_floor": float(policy["propensity_floor"]),
        "reliability_prior_strength": float(policy["reliability_prior_strength"]),
        "min_total_units": int(policy["min_total_units"]),
        "min_covered_skus": int(policy["min_covered_skus"]),
        "correction_policy_enabled": bool(policy["enable_correction"]),
        "weight_bound": "1 <= w_applied <= 1 / propensity_floor",
        "count_accumulation_weighting": "REJECTED",
        "count_policy": (
            "raw appearance counts never enter score or weight; deduped session units "
            "only drive reliability shrinkage alpha and the sufficiency gate"
        ),
        "unshrunk_position_only_ips": "REJECTED",
        "noise_mitigation": "session_dedup + median_position + reliability_shrinkage + sufficiency_gate",
        "digest_algorithm": "sha256",
        "digest_coverage": (
            "canonical JSON of the receipt excluding receipt_sha256, receipt_id, and generated_at"
        ),
    }


def _session_dedup_section(bundle: EvidenceBundle) -> dict[str, Any]:
    return {
        "enabled": bool(bundle.policy["session_dedup"]),
        "dedup_key": "(session_id, query_fingerprint, sku_key)",
        "raw_records": bundle.raw_record_count,
        "scope_matched_records": bundle.scope_matched_count,
        "duplicate_records_suppressed": bundle.duplicate_records_suppressed,
        "effective_session_units": len(bundle.units),
        "anonymous_units": bundle.anonymous_units,
    }


def _generation_scope_section(bundle: EvidenceBundle) -> dict[str, Any]:
    return {
        "mode": str(bundle.policy.get("generation_scope") or "active_only"),
        "isolation_rule": "only records whose explicit generation equals the active pointer generation are weighted",
        "active_generation": bundle.active_generation,
        "generation_eligible_records": bundle.generation_eligible_count,
        "implicit_generation_bound_records": bundle.generation_implicit_bound,
        "cross_generation_records_excluded": bundle.cross_generation_excluded,
        "excluded_generations": list(bundle.cross_generation_generations),
        "quarantine": [dict(entry) for entry in bundle.quarantine],
    }


def _evidence_rows_from_bundle(bundle: EvidenceBundle) -> tuple[EvidenceWeightRow, ...]:
    rows: list[EvidenceWeightRow] = []
    for sku_key, agg in bundle.aggregates.items():
        rows.append(
            EvidenceWeightRow(
                sku_key=sku_key,
                session_units=agg.session_units,
                distinct_sessions=agg.distinct_sessions,
                positions=agg.positions,
                position_median=agg.position_median,
                reliability_alpha=agg.reliability_alpha,
                raw_ips_weight=agg.raw_ips_weight,
                shrunk_weight=agg.shrunk_weight,
                applied_weight=agg.applied_weight if bundle.correction_enabled else 1.0,
                generation=bundle.active_generation,
            )
        )
    return tuple(rows)


def _ranking_rows_from_response(response: Any) -> tuple[ReceiptRankingRow, ...]:
    return tuple(
        ReceiptRankingRow(
            rank=hit.rank,
            sku_key=hit.sku_key,
            rrf_score=float(hit.scores.rrf_score),
            lexical_rank=hit.scores.lexical_rank,
            spec_rank=hit.scores.spec_rank,
            applied_evidence_weight=float(hit.scores.ips_weight),
            final_utility=float(hit.scores.debiased_utility),
        )
        for hit in response.hits
    )


def build_ranking_receipt(
    *,
    request: Any,
    response: Any,
    mode: str,
    bundle: EvidenceBundle | None = None,
    legacy_positions: Mapping[str, int] | None = None,
    ranking_policy: Mapping[str, Any] | None = None,
    generated_at: str | None = None,
) -> RankingReceipt:
    """Assemble the signed-content ranking receipt for a finished search response."""
    policy = merge_evidence_policy(ranking_policy, getattr(request, "evidence_policy_overrides", None))
    ranking_rows = _ranking_rows_from_response(response)
    now = generated_at or utc_now_iso()

    if mode == MODE_HISTORICAL and bundle is not None:
        evidence_rows = _evidence_rows_from_bundle(bundle)
        receipt = RankingReceipt(
            receipt_id="",
            receipt_version=RECEIPT_VERSION,
            scheme=str(bundle.policy.get("scheme") or EVIDENCE_SCHEME),
            namespace=request.namespace,
            query_text=str(request.text or ""),
            query_fingerprint=bundle.query_fingerprint,
            active_generation=response.active_generation,
            active_shard_id=response.active_shard_id,
            generated_at=now,
            evidence_mode=MODE_HISTORICAL,
            correction_enabled=bundle.correction_enabled,
            decision_code=bundle.decision_code,
            decision_message=bundle.decision_message,
            decision_basis=dict(bundle.decision_basis),
            calibration=_calibration_section(bundle.policy, variant="session_dedup_shrunk_ips"),
            session_dedup=_session_dedup_section(bundle),
            generation_scope=_generation_scope_section(bundle),
            evidence_rows=evidence_rows,
            ranking_rows=ranking_rows,
        )
        return _seal_receipt(receipt)

    if mode == MODE_LEGACY_POSITIONS and legacy_positions:
        gamma = float(ranking_policy.get("ips_gamma", policy["ips_gamma"])) if isinstance(ranking_policy, Mapping) else policy["ips_gamma"]
        floor = (
            float(ranking_policy.get("ips_propensity_floor", policy["propensity_floor"]))
            if isinstance(ranking_policy, Mapping)
            else policy["propensity_floor"]
        )
        evidence_rows = tuple(
            EvidenceWeightRow(
                sku_key=sku_key,
                session_units=1,
                distinct_sessions=0,
                positions=(int(position),),
                position_median=float(int(position)),
                reliability_alpha=1.0,
                raw_ips_weight=float(compute_ips_weight(int(position), ips_gamma=gamma, propensity_floor=floor)),
                shrunk_weight=float(compute_ips_weight(int(position), ips_gamma=gamma, propensity_floor=floor)),
                applied_weight=float(compute_ips_weight(int(position), ips_gamma=gamma, propensity_floor=floor)),
                generation=response.active_generation,
            )
            for sku_key, position in sorted(legacy_positions.items())
        )
        applied_count = len(legacy_positions)
        receipt = RankingReceipt(
            receipt_id="",
            receipt_version=RECEIPT_VERSION,
            scheme="legacy_clipped_position_ips_v1",
            namespace=request.namespace,
            query_text=str(request.text or ""),
            query_fingerprint=query_fingerprint(request.text),
            active_generation=response.active_generation,
            active_shard_id=response.active_shard_id,
            generated_at=now,
            evidence_mode=MODE_LEGACY_POSITIONS,
            correction_enabled=True,
            decision_code=DECISION_LEGACY_IPS,
            decision_message=(
                "Operator-supplied exposure_positions applied via clipped IPS; this legacy "
                "calibration has no session dedup, reliability shrinkage, or sufficiency gate."
            ),
            decision_basis={
                "position_entries": applied_count,
                "ips_gamma": gamma,
                "propensity_floor": floor,
                "session_dedup_applied": False,
                "shrinkage_applied": False,
                "sufficiency_gate_applied": False,
            },
            calibration=_calibration_section(
                {**policy, "ips_gamma": gamma, "propensity_floor": floor, "scheme": "legacy_clipped_position_ips_v1"},
                variant="legacy_direct_clipped_ips",
            ),
            session_dedup={
                "enabled": False,
                "dedup_key": None,
                "raw_records": applied_count,
                "scope_matched_records": applied_count,
                "duplicate_records_suppressed": 0,
                "effective_session_units": applied_count,
                "anonymous_units": 0,
                "note": "legacy position map carries one slot per SKU",
            },
            generation_scope={
                "mode": "request_position_map_bound_to_response_generation",
                "isolation_rule": "position map is applied to the response served under the active pointer generation",
                "active_generation": response.active_generation,
                "generation_eligible_records": applied_count,
                "generation_implicit_bound_records": applied_count,
                "cross_generation_records_excluded": 0,
                "excluded_generations": [],
                "quarantine": [],
            },
            evidence_rows=evidence_rows,
            ranking_rows=ranking_rows,
        )
        return _seal_receipt(receipt)

    # MODE_NONE: plain RRF, no evidence adopted.
    receipt = RankingReceipt(
        receipt_id="",
        receipt_version=RECEIPT_VERSION,
        scheme=EVIDENCE_SCHEME,
        namespace=request.namespace,
        query_text=str(request.text or ""),
        query_fingerprint=query_fingerprint(request.text),
        active_generation=response.active_generation,
        active_shard_id=response.active_shard_id,
        generated_at=now,
        evidence_mode=MODE_NONE,
        correction_enabled=False,
        decision_code=DECISION_NO_EVIDENCE,
        decision_message="No historical exposure evidence or position map supplied; ranking uses raw RRF scores.",
        decision_basis={"evidence_records": 0, "position_entries": 0},
        calibration=_calibration_section(policy, variant="not_applied_raw_rrf"),
        session_dedup={
            "enabled": bool(policy["session_dedup"]),
            "dedup_key": "(session_id, query_fingerprint, sku_key)",
            "raw_records": 0,
            "scope_matched_records": 0,
            "duplicate_records_suppressed": 0,
            "effective_session_units": 0,
            "anonymous_units": 0,
        },
        generation_scope={
            "mode": str(policy.get("generation_scope") or "active_only"),
            "isolation_rule": "no evidence records to bind; ranking served under active pointer generation",
            "active_generation": response.active_generation,
            "generation_eligible_records": 0,
            "generation_implicit_bound_records": 0,
            "cross_generation_records_excluded": 0,
            "excluded_generations": [],
            "quarantine": [],
        },
        evidence_rows=(),
        ranking_rows=ranking_rows,
    )
    return _seal_receipt(receipt)


def _receipt_core_dict(receipt_dict: Mapping[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in receipt_dict.items() if key not in DIGEST_EXCLUDED_KEYS}


def receipt_digest(receipt_dict: Mapping[str, Any]) -> str:
    """Deterministic SHA-256 over the verifiable core of a receipt dict."""
    return canonical_sha256(_receipt_core_dict(receipt_dict))


def _seal_receipt(receipt: RankingReceipt) -> RankingReceipt:
    """Compute the content digest and content-derived receipt id."""
    digest = receipt_digest(receipt.to_dict())
    receipt_id = f"rr-{digest[:16]}"
    return replace(receipt, receipt_id=receipt_id, receipt_sha256=digest)


def _close_enough(actual: float, expected: float, tolerance: float = 2e-5) -> bool:
    scale = max(1.0, abs(expected), abs(actual))
    return abs(actual - expected) <= tolerance * scale + 1e-9


def verify_ranking_receipt(receipt: Mapping[str, Any]) -> dict[str, Any]:
    """Independently verify a receipt's digest, arithmetic, gate, and ordering.

    Returns a report ``{"valid": bool, "checks": {...}, "errors": [...]}``.
    """
    errors: list[str] = []
    checks: dict[str, Any] = {}
    if not isinstance(receipt, Mapping):
        return {"valid": False, "checks": {}, "errors": ["RECEIPT_NOT_OBJECT"]}
    # Allow passing a full FacetSearchResponse.to_dict() envelope.
    if "receipt_sha256" not in receipt and isinstance(receipt.get("ranking_receipt"), Mapping):
        receipt = receipt["ranking_receipt"]

    claimed_digest = str(receipt.get("receipt_sha256") or "")
    recomputed_digest = receipt_digest(receipt)
    checks["digest_match"] = bool(claimed_digest) and claimed_digest == recomputed_digest
    if not checks["digest_match"]:
        errors.append("RECEIPT_DIGEST_MISMATCH")

    claimed_id = str(receipt.get("receipt_id") or "")
    checks["receipt_id_matches_digest"] = claimed_id == f"rr-{recomputed_digest[:16]}"
    if not checks["receipt_id_matches_digest"]:
        errors.append("RECEIPT_ID_MISMATCH")

    mode = str(receipt.get("evidence_mode") or MODE_NONE)
    calibration = receipt.get("calibration") if isinstance(receipt.get("calibration"), Mapping) else {}
    rows = receipt.get("ranking_rows") if isinstance(receipt.get("ranking_rows"), list) else []
    evidence_rows = receipt.get("evidence_rows") if isinstance(receipt.get("evidence_rows"), list) else []

    # Ranking row arithmetic and contiguous ranks.
    arithmetic_ok = True
    ranks_ok = True
    for index, row in enumerate(rows, start=1):
        if not isinstance(row, Mapping):
            arithmetic_ok = False
            continue
        if int(row.get("rank", -1)) != index:
            ranks_ok = False
        rrf = float(row.get("rrf_score", 0.0))
        weight = float(row.get("applied_evidence_weight", 1.0))
        utility = float(row.get("final_utility", 0.0))
        if not _close_enough(utility, rrf * weight, tolerance=2e-6):
            arithmetic_ok = False
    checks["ranking_rank_contiguous"] = ranks_ok
    checks["ranking_utility_arithmetic"] = arithmetic_ok
    if not ranks_ok:
        errors.append("RANK_NOT_CONTIGUOUS")
    if not arithmetic_ok:
        errors.append("RANKING_UTILITY_ARITHMETIC_MISMATCH")

    # Final ordering must match (-final_utility, -rrf_score, sku_key).
    order_keys = [
        (-float(row.get("final_utility", 0.0)), -float(row.get("rrf_score", 0.0)), str(row.get("sku_key", "")))
        for row in rows
        if isinstance(row, Mapping)
    ]
    order_ok = order_keys == sorted(order_keys)
    checks["ranking_order_consistent"] = order_ok
    if not order_ok:
        errors.append("RANKING_ORDER_INCONSISTENT")

    # Evidence weight recomputation.
    weights_ok = True
    gamma = float(calibration.get("ips_gamma", 0.7))
    floor = float(calibration.get("propensity_floor", 0.15))
    kappa = float(calibration.get("reliability_prior_strength", 2.0))
    correction_enabled = bool(receipt.get("correction_enabled"))
    for row in evidence_rows:
        if not isinstance(row, Mapping):
            weights_ok = False
            continue
        median_pos = float(row.get("position_median", 1.0))
        raw_expected = float(compute_ips_weight(median_pos, ips_gamma=gamma, propensity_floor=floor))
        if mode == MODE_HISTORICAL:
            n = int(row.get("session_units", 0))
            alpha = (n / (n + kappa)) if kappa > 0.0 else 1.0
            shrunk_expected = 1.0 + alpha * (raw_expected - 1.0)
            applied_expected = shrunk_expected if correction_enabled else 1.0
            if not _close_enough(float(row.get("reliability_alpha", -1.0)), alpha, tolerance=1e-5):
                weights_ok = False
            if not _close_enough(float(row.get("shrunk_weight", -1.0)), shrunk_expected):
                weights_ok = False
        elif mode == MODE_LEGACY_POSITIONS:
            positions = row.get("positions") or []
            if not positions:
                weights_ok = False
                continue
            applied_expected = float(
                compute_ips_weight(int(positions[0]), ips_gamma=gamma, propensity_floor=floor)
            )
        else:
            continue
        if not _close_enough(float(row.get("raw_ips_weight", -1.0)), raw_expected):
            weights_ok = False
        if not _close_enough(float(row.get("applied_weight", -1.0)), applied_expected):
            weights_ok = False
    checks["evidence_weight_arithmetic"] = weights_ok
    if not weights_ok:
        errors.append("EVIDENCE_WEIGHT_ARITHMETIC_MISMATCH")

    # Sufficiency-gate consistency for the historical ledger mode.
    gate_ok = True
    if mode == MODE_HISTORICAL:
        basis = receipt.get("decision_basis") if isinstance(receipt.get("decision_basis"), Mapping) else {}
        total_units = int(basis.get("effective_session_units", -1))
        covered = int(basis.get("covered_skus", -1))
        min_total = int(calibration.get("min_total_units", 0))
        min_covered = int(calibration.get("min_covered_skus", 0))
        policy_enabled = bool(calibration.get("correction_policy_enabled", True))
        gate_passed = total_units >= min_total and covered >= min_covered
        expected_enabled = gate_passed and policy_enabled
        gate_ok = correction_enabled == expected_enabled
        checks["sufficiency_gate_consistent"] = gate_ok
        checks["gate_passed"] = gate_passed
        checks["policy_enabled"] = policy_enabled
        if not gate_ok:
            errors.append("CORRECTION_DECISION_INCONSISTENT")

    # Generation isolation: no evidence row may cite a foreign generation.
    scope = receipt.get("generation_scope") if isinstance(receipt.get("generation_scope"), Mapping) else {}
    active_gen = int(receipt.get("active_generation", -1))
    gen_isolation_ok = all(
        int(row.get("generation", active_gen)) == active_gen
        for row in evidence_rows
        if isinstance(row, Mapping) and row.get("generation") is not None
    )
    checks["generation_isolation"] = gen_isolation_ok
    if not gen_isolation_ok:
        errors.append("CROSS_GENERATION_EVIDENCE_LEAK")
    if int(scope.get("cross_generation_records_excluded", 0) or 0) < 0:
        errors.append("GENERATION_SCOPE_REPORT_INVALID")

    return {
        "valid": not errors,
        "checks": checks,
        "errors": errors,
        "receipt_sha256": claimed_digest or recomputed_digest,
        "recomputed_sha256": recomputed_digest,
        "evidence_mode": mode,
    }


# ---------------------------------------------------------------------------
# Evidence registries (in-process default + optional SQLite WAL ledger)
# ---------------------------------------------------------------------------


class InMemoryExposureEvidenceRegistry:
    """Thread-safe in-process evidence ledger for one service instance."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._rows: dict[str, list[ExposureObservation]] = {}

    def add_many(self, namespace: str, observations: Sequence[ExposureObservation]) -> int:
        with self._lock:
            bucket = self._rows.setdefault(namespace, [])
            bucket.extend(observations)
            return len(observations)

    def list_observations(self, namespace: str) -> tuple[ExposureObservation, ...]:
        with self._lock:
            return tuple(self._rows.get(namespace, ()))

    def count(self, namespace: str | None = None) -> int:
        with self._lock:
            if namespace is None:
                return sum(len(rows) for rows in self._rows.values())
            return len(self._rows.get(namespace, ()))

    def clear(self, namespace: str | None = None) -> None:
        with self._lock:
            if namespace is None:
                self._rows.clear()
            else:
                self._rows.pop(namespace, None)


class SqliteExposureEvidenceRegistry:
    """SQLite WAL-backed evidence ledger sharing the core store schema."""

    def __init__(self, store: ShardSqliteStore) -> None:
        self.store = store
        self._ensure_table()

    def _ensure_table(self) -> None:
        with self.store.transaction() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS exposure_evidence (
                    evidence_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    namespace TEXT NOT NULL,
                    session_id TEXT NOT NULL DEFAULT '',
                    sku_key TEXT NOT NULL,
                    position INTEGER NOT NULL,
                    generation INTEGER,
                    query_ref TEXT,
                    event_id TEXT,
                    observed_at TEXT,
                    origin TEXT NOT NULL DEFAULT 'ingest',
                    created_at TEXT NOT NULL
                )
                """
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_exposure_evidence_ns_gen "
                "ON exposure_evidence(namespace, generation)"
            )

    def add_many(self, namespace: str, observations: Sequence[ExposureObservation]) -> int:
        if not observations:
            return 0
        rows = [
            (
                namespace,
                obs.session_id or "",
                obs.sku_key,
                int(obs.position),
                obs.generation,
                obs.query_ref,
                obs.event_id,
                obs.observed_at,
                obs.origin or "ingest",
                utc_now_iso(),
            )
            for obs in observations
        ]
        with self.store.transaction() as conn:
            conn.executemany(
                """
                INSERT INTO exposure_evidence
                    (namespace, session_id, sku_key, position, generation, query_ref,
                     event_id, observed_at, origin, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                rows,
            )
        return len(rows)

    def list_observations(self, namespace: str) -> tuple[ExposureObservation, ...]:
        with self.store.read_conn() as conn:
            cursor = conn.execute(
                """
                SELECT session_id, sku_key, position, generation, query_ref,
                       event_id, observed_at, origin
                FROM exposure_evidence
                WHERE namespace = ?
                ORDER BY evidence_id ASC
                """,
                (namespace,),
            )
            return tuple(
                ExposureObservation(
                    session_id=str(row["session_id"] or ""),
                    sku_key=str(row["sku_key"]),
                    position=int(row["position"]),
                    generation=int(row["generation"]) if row["generation"] is not None else None,
                    query_ref=row["query_ref"],
                    event_id=row["event_id"],
                    observed_at=row["observed_at"],
                    origin=str(row["origin"] or "ingest"),
                )
                for row in cursor.fetchall()
            )

    def count(self, namespace: str | None = None) -> int:
        with self.store.read_conn() as conn:
            if namespace is None:
                row = conn.execute("SELECT COUNT(*) AS n FROM exposure_evidence").fetchone()
            else:
                row = conn.execute(
                    "SELECT COUNT(*) AS n FROM exposure_evidence WHERE namespace = ?", (namespace,)
                ).fetchone()
            return int(row["n"]) if row else 0

    def clear(self, namespace: str | None = None) -> None:
        with self.store.transaction() as conn:
            if namespace is None:
                conn.execute("DELETE FROM exposure_evidence")
            else:
                conn.execute("DELETE FROM exposure_evidence WHERE namespace = ?", (namespace,))
