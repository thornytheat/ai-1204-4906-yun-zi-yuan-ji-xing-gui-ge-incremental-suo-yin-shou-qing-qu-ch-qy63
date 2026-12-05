"""Core parsing, half-open window bucketing, and causal future-leak guard."""

from __future__ import annotations

import math
from typing import Any, Iterable

from cloud_sku_index.core.shard_sqlite import make_sku_key
from cloud_sku_index.flavor_stream_intake.contracts import (
    VALID_AZ_HEALTH,
    VALID_OP_TYPES,
    FlavorDeltaEvent,
    QuarantinedRecord,
    ReservationWindow,
    WindowCapacityBucket,
)


def assign_half_open_window(event_ts: int, origin_ts: int, window_seconds: int) -> ReservationWindow:
    """Map an integer timestamp into half-open bucket [start_ts, end_ts).

    Because each bucket is [start, end), an event arriving exactly at a window boundary
    belongs exclusively to the next bucket [end, end + width) with zero overlap or gap.
    """
    if window_seconds <= 0:
        raise ValueError("window_seconds must be positive")
    offset = (event_ts - origin_ts) // window_seconds
    start_ts = origin_ts + offset * window_seconds
    end_ts = start_ts + window_seconds
    return ReservationWindow(start_ts=start_ts, end_ts=end_ts)


def validate_reservation_window(
    event_ts: int,
    declared_start: int | None,
    declared_end: int | None,
    origin_ts: int,
    window_seconds: int,
) -> tuple[ReservationWindow | None, str | None]:
    """Validate explicit half-open window bounds [start, end) or derive deterministically."""
    if declared_start is None and declared_end is None:
        return assign_half_open_window(event_ts, origin_ts, window_seconds), None
    if declared_start is None or declared_end is None:
        return None, "INCOMPLETE_WINDOW_BOUNDS"
    if declared_end <= declared_start:
        return None, "NON_POSITIVE_WINDOW_SPAN"
    window = ReservationWindow(start_ts=declared_start, end_ts=declared_end)
    if not window.contains(event_ts):
        if event_ts == declared_end:
            return None, "HALF_OPEN_UPPER_BOUND_EXCLUDED"
        return None, "EVENT_TS_OUTSIDE_WINDOW"
    return window, None


def _parse_finite_float(raw: dict[str, Any], field_name: str, require_positive: bool) -> float:
    if field_name not in raw or raw[field_name] is None:
        raise ValueError(f"missing {field_name}")
    value = float(raw[field_name])
    if not math.isfinite(value):
        raise ValueError(f"non-finite {field_name}")
    if require_positive and value <= 0.0:
        raise ValueError(f"{field_name} must be > 0")
    if not require_positive and value < 0.0:
        raise ValueError(f"{field_name} must be >= 0")
    return value


def _parse_int(raw: dict[str, Any], field_name: str, allow_negative: bool = False) -> int:
    if field_name not in raw or raw[field_name] is None:
        raise ValueError(f"missing {field_name}")
    raw_val = raw[field_name]
    if isinstance(raw_val, bool):
        raise ValueError(f"boolean not allowed for {field_name}")
    value = int(raw_val)
    if not allow_negative and value < 0:
        raise ValueError(f"{field_name} must be >= 0")
    return value


def parse_and_filter_records(
    raw_records: Iterable[dict[str, Any]],
    cutoff_ts: int,
    window_origin_ts: int | None,
    window_seconds: int,
) -> tuple[list[FlavorDeltaEvent], list[QuarantinedRecord], int, int]:
    """Parse raw change records, enforcing causal cutoff and half-open windows."""
    accepted: list[FlavorDeltaEvent] = []
    quarantined: list[QuarantinedRecord] = []
    future_leak_count = 0
    invalid_count = 0

    for idx, item in enumerate(raw_records):
        if not isinstance(item, dict):
            invalid_count += 1
            quarantined.append(
                QuarantinedRecord(
                    event_id=f"row-{idx}",
                    sku_key="unknown::unknown",
                    reason_code="MALFORMED_RECORD",
                    detail="record payload must be a JSON object",
                )
            )
            continue

        event_id = str(item.get("event_id") or f"row-{idx}").strip()
        sku_id = str(item.get("sku_id") or "").strip()
        az_code = str(item.get("az_code") or "").strip()
        sku_key = make_sku_key(az_code or "unknown", sku_id or "unknown")

        if not sku_id or not az_code:
            invalid_count += 1
            quarantined.append(
                QuarantinedRecord(
                    event_id=event_id,
                    sku_key=sku_key,
                    reason_code="MISSING_SKU_OR_AZ",
                    detail="both sku_id and az_code are required",
                )
            )
            continue

        try:
            event_ts = _parse_int(item, "event_ts", allow_negative=False)
        except (ValueError, TypeError) as exc:
            invalid_count += 1
            quarantined.append(
                QuarantinedRecord(
                    event_id=event_id,
                    sku_key=sku_key,
                    reason_code="INVALID_EVENT_TS",
                    detail=str(exc),
                )
            )
            continue

        # Causal watermark guard blocks future-timestamp leakage before any statistics
        if event_ts > cutoff_ts:
            future_leak_count += 1
            quarantined.append(
                QuarantinedRecord(
                    event_id=event_id,
                    sku_key=sku_key,
                    reason_code="FUTURE_TS_LEAK",
                    detail=f"event_ts={event_ts} exceeds causal cutoff_ts={cutoff_ts}",
                    event_ts=event_ts,
                )
            )
            continue

        op_type = str(item.get("op_type") or "UPSERT").strip().upper()
        if op_type not in VALID_OP_TYPES:
            invalid_count += 1
            quarantined.append(
                QuarantinedRecord(
                    event_id=event_id,
                    sku_key=sku_key,
                    reason_code="INVALID_OP_TYPE",
                    detail=f"unsupported op_type={op_type}",
                    event_ts=event_ts,
                )
            )
            continue

        az_health = str(item.get("az_health") or "HEALTHY").strip().upper()
        if az_health not in VALID_AZ_HEALTH:
            invalid_count += 1
            quarantined.append(
                QuarantinedRecord(
                    event_id=event_id,
                    sku_key=sku_key,
                    reason_code="INVALID_AZ_HEALTH",
                    detail=f"unsupported az_health={az_health}",
                    event_ts=event_ts,
                )
            )
            continue

        family = str(item.get("family") or "").strip()
        if not family:
            invalid_count += 1
            quarantined.append(
                QuarantinedRecord(
                    event_id=event_id,
                    sku_key=sku_key,
                    reason_code="MISSING_FAMILY",
                    detail="flavor family cannot be empty",
                    event_ts=event_ts,
                )
            )
            continue

        try:
            vcpu = _parse_finite_float(item, "vcpu", require_positive=True)
            memory_gib = _parse_finite_float(item, "memory_gib", require_positive=True)
            nvme_gb = _parse_finite_float(item, "nvme_gb", require_positive=False)
            net_gbps = _parse_finite_float(item, "net_gbps", require_positive=False)
            price_per_hr = _parse_finite_float(item, "price_per_hr", require_positive=True)
            stock_units = _parse_int(item, "stock_units", allow_negative=False)
        except (ValueError, TypeError) as exc:
            invalid_count += 1
            quarantined.append(
                QuarantinedRecord(
                    event_id=event_id,
                    sku_key=sku_key,
                    reason_code="INVALID_SPEC_NUMERIC",
                    detail=str(exc),
                    event_ts=event_ts,
                )
            )
            continue

        declared_start = item.get("window_start_ts")
        declared_end = item.get("window_end_ts")
        try:
            d_start = None if declared_start is None else int(declared_start)
            d_end = None if declared_end is None else int(declared_end)
        except (ValueError, TypeError) as exc:
            invalid_count += 1
            quarantined.append(
                QuarantinedRecord(
                    event_id=event_id,
                    sku_key=sku_key,
                    reason_code="INVALID_WINDOW_TS",
                    detail=str(exc),
                    event_ts=event_ts,
                )
            )
            continue

        origin = window_origin_ts if window_origin_ts is not None else (event_ts - (event_ts % window_seconds))
        window, win_err = validate_reservation_window(event_ts, d_start, d_end, origin, window_seconds)
        if win_err is not None or window is None:
            invalid_count += 1
            quarantined.append(
                QuarantinedRecord(
                    event_id=event_id,
                    sku_key=sku_key,
                    reason_code=win_err or "INVALID_WINDOW",
                    detail=f"event_ts={event_ts}, window=[{d_start}, {d_end})",
                    event_ts=event_ts,
                )
            )
            continue

        raw_tags = item.get("tags") or []
        tags = tuple(sorted({str(t).strip().lower() for t in raw_tags if str(t).strip()}))
        accepted.append(
            FlavorDeltaEvent(
                event_id=event_id,
                sku_id=sku_id,
                az_code=az_code,
                sku_key=sku_key,
                family=family.lower(),
                vcpu=vcpu,
                memory_gib=memory_gib,
                nvme_gb=nvme_gb,
                net_gbps=net_gbps,
                price_per_hr=price_per_hr,
                stock_units=stock_units,
                op_type=op_type,
                event_ts=event_ts,
                window=window,
                tags=tags,
                az_health=az_health,
                reserved_pool=bool(item.get("reserved_pool", False)),
                drain_flag=bool(item.get("drain_flag", False)),
            )
        )

    return accepted, quarantined, future_leak_count, invalid_count


def aggregate_window_buckets(events: Iterable[FlavorDeltaEvent]) -> tuple[WindowCapacityBucket, ...]:
    """Aggregate accepted events strictly per half-open reservation window [start, end)."""
    grouped: dict[tuple[int, int], list[FlavorDeltaEvent]] = {}
    for ev in events:
        key = (ev.window.start_ts, ev.window.end_ts)
        grouped.setdefault(key, []).append(ev)

    buckets: list[WindowCapacityBucket] = []
    for (w_start, w_end) in sorted(grouped):
        items = grouped[(w_start, w_end)]
        az_totals: dict[str, int] = {}
        soldout_count = 0
        total_stock = 0
        for ev in items:
            total_stock += ev.stock_units
            az_totals[ev.az_code] = az_totals.get(ev.az_code, 0) + ev.stock_units
            if ev.op_type == "SOLDOUT" or ev.stock_units == 0:
                soldout_count += 1
        buckets.append(
            WindowCapacityBucket(
                window_start_ts=w_start,
                window_end_ts=w_end,
                event_count=len(items),
                total_stock_units=total_stock,
                soldout_event_count=soldout_count,
                az_breakdown=dict(sorted(az_totals.items())),
            )
        )
    return tuple(buckets)


def resolve_latest_by_sku(events: Iterable[FlavorDeltaEvent]) -> dict[str, FlavorDeltaEvent]:
    """Select the latest causal event per composite sku_key deterministically."""
    latest: dict[str, FlavorDeltaEvent] = {}
    for ev in events:
        prev = latest.get(ev.sku_key)
        if prev is None or (ev.event_ts, ev.event_id) > (prev.event_ts, prev.event_id):
            latest[ev.sku_key] = ev
    return dict(sorted(latest.items()))


def compute_causal_stock_stats(latest_by_sku: dict[str, FlavorDeltaEvent]) -> tuple[dict[str, int], float]:
    """Compute per-AZ stock totals and mean stock strictly over causal accepted SKUs."""
    az_totals: dict[str, int] = {}
    total_units = 0
    for ev in latest_by_sku.values():
        az_totals[ev.az_code] = az_totals.get(ev.az_code, 0) + ev.stock_units
        total_units += ev.stock_units
    mean_stock = (total_units / len(latest_by_sku)) if latest_by_sku else 0.0
    return dict(sorted(az_totals.items())), mean_stock
