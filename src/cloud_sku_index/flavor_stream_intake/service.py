"""Public service facade for M1 flavor_stream_intake."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from cloud_sku_index.flavor_stream_intake.contracts import (
    FlavorDeltaEvent,
    IntakeBatchSummary,
    IntakeRequest,
)
from cloud_sku_index.flavor_stream_intake.stream_parser import (
    aggregate_window_buckets,
    assign_half_open_window,
    compute_causal_stock_stats,
    parse_and_filter_records,
    resolve_latest_by_sku,
)


class FlavorStreamIntakeService:
    """Ingests multi-AZ compute flavor change streams with half-open windowing and causal gating."""

    def __init__(self, default_window_seconds: int = 300) -> None:
        self.default_window_seconds = default_window_seconds

    def ingest_batch(self, request: IntakeRequest) -> IntakeBatchSummary:
        """Validate, causally gate, bucket, and collapse a raw flavor stream batch."""
        window_seconds = request.window_seconds if request.window_seconds > 0 else self.default_window_seconds
        accepted, quarantined, future_count, invalid_count = parse_and_filter_records(
            raw_records=request.records,
            cutoff_ts=request.cutoff_ts,
            window_origin_ts=request.window_origin_ts,
            window_seconds=window_seconds,
        )
        buckets = aggregate_window_buckets(accepted)
        latest = resolve_latest_by_sku(accepted)
        az_totals, mean_stock = compute_causal_stock_stats(latest)
        return IntakeBatchSummary(
            batch_id=request.batch_id,
            namespace=request.namespace,
            cutoff_ts=request.cutoff_ts,
            total_input_count=len(request.records),
            accepted_events=tuple(accepted),
            latest_by_sku=latest,
            quarantined=tuple(quarantined),
            future_leak_count=future_count,
            invalid_record_count=invalid_count,
            window_buckets=buckets,
            causal_az_stock_totals=az_totals,
            causal_mean_stock=mean_stock,
        )

    def ingest_payload(self, payload: dict[str, Any], override_cutoff_ts: int | None = None) -> IntakeBatchSummary:
        """Parse an incoming JSON dictionary payload into an IntakeBatchSummary."""
        records = payload.get("records") or []
        cutoff = override_cutoff_ts if override_cutoff_ts is not None else int(payload["cutoff_ts"])
        request = IntakeRequest(
            batch_id=str(payload.get("batch_id") or "batch-adhoc"),
            namespace=str(payload.get("namespace") or "prod-compute-cn"),
            cutoff_ts=cutoff,
            records=tuple(records),
            window_origin_ts=(
                int(payload["window_origin_ts"]) if payload.get("window_origin_ts") is not None else None
            ),
            window_seconds=int(payload.get("window_seconds") or self.default_window_seconds),
        )
        return self.ingest_batch(request)

    def ingest_file(self, json_path: str | Path, override_cutoff_ts: int | None = None) -> IntakeBatchSummary:
        """Load a stream batch JSON file from disk and process it."""
        raw = json.loads(Path(json_path).read_text(encoding="utf-8"))
        return self.ingest_payload(raw, override_cutoff_ts=override_cutoff_ts)

    def merge_catalog_state(
        self,
        baseline: dict[str, FlavorDeltaEvent],
        delta_events: tuple[FlavorDeltaEvent, ...],
    ) -> dict[str, FlavorDeltaEvent]:
        """Apply accepted incremental deltas onto an existing SKU state map without mutating inputs."""
        merged = dict(baseline)
        for ev in sorted(delta_events, key=lambda item: (item.event_ts, item.event_id)):
            if ev.op_type == "DELETE":
                merged.pop(ev.sku_key, None)
                continue
            prev = merged.get(ev.sku_key)
            if prev is None or (ev.event_ts, ev.event_id) >= (prev.event_ts, prev.event_id):
                merged[ev.sku_key] = ev
        return dict(sorted(merged.items()))

    def query_window_for_timestamp(self, ts: int, origin_ts: int, window_seconds: int | None = None) -> dict[str, int]:
        """Expose half-open window resolution helper for external diagnostics."""
        width = window_seconds or self.default_window_seconds
        win = assign_half_open_window(ts, origin_ts, width)
        return win.to_dict()
