"""Explicit data contracts for M1 flavor_stream_intake."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


VALID_OP_TYPES = frozenset({"UPSERT", "SOLDOUT", "DELETE"})
VALID_AZ_HEALTH = frozenset({"HEALTHY", "DEGRADED", "OUTAGE"})


@dataclass(frozen=True)
class ReservationWindow:
    """Half-open reservation time interval [start_ts, end_ts)."""

    start_ts: int
    end_ts: int

    def contains(self, ts: int) -> bool:
        """Check half-open membership start_ts <= ts < end_ts."""
        return self.start_ts <= ts < self.end_ts

    def to_dict(self) -> dict[str, int]:
        return {"start_ts": self.start_ts, "end_ts": self.end_ts}


@dataclass(frozen=True)
class FlavorDeltaEvent:
    """Validated compute SKU inventory and specification delta event."""

    event_id: str
    sku_id: str
    az_code: str
    sku_key: str
    family: str
    vcpu: float
    memory_gib: float
    nvme_gb: float
    net_gbps: float
    price_per_hr: float
    stock_units: int
    op_type: str
    event_ts: int
    window: ReservationWindow
    tags: tuple[str, ...] = ()
    az_health: str = "HEALTHY"
    reserved_pool: bool = False
    drain_flag: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "sku_id": self.sku_id,
            "az_code": self.az_code,
            "sku_key": self.sku_key,
            "family": self.family,
            "vcpu": self.vcpu,
            "memory_gib": self.memory_gib,
            "nvme_gb": self.nvme_gb,
            "net_gbps": self.net_gbps,
            "price_per_hr": self.price_per_hr,
            "stock_units": self.stock_units,
            "op_type": self.op_type,
            "event_ts": self.event_ts,
            "window_start_ts": self.window.start_ts,
            "window_end_ts": self.window.end_ts,
            "tags": list(self.tags),
            "az_health": self.az_health,
            "reserved_pool": self.reserved_pool,
            "drain_flag": self.drain_flag,
        }


@dataclass(frozen=True)
class QuarantinedRecord:
    """Rejected or future-leaked stream record isolated with explicit reason code."""

    event_id: str
    sku_key: str
    reason_code: str
    detail: str
    event_ts: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "sku_key": self.sku_key,
            "reason_code": self.reason_code,
            "detail": self.detail,
            "event_ts": self.event_ts,
        }


@dataclass(frozen=True)
class WindowCapacityBucket:
    """Aggregated stock and event statistics for one half-open reservation window."""

    window_start_ts: int
    window_end_ts: int
    event_count: int
    total_stock_units: int
    soldout_event_count: int
    az_breakdown: dict[str, int] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "window_start_ts": self.window_start_ts,
            "window_end_ts": self.window_end_ts,
            "event_count": self.event_count,
            "total_stock_units": self.total_stock_units,
            "soldout_event_count": self.soldout_event_count,
            "az_breakdown": dict(self.az_breakdown),
        }


@dataclass(frozen=True)
class IntakeRequest:
    """Input envelope for parsing a batch of AZ flavor stream deltas."""

    batch_id: str
    namespace: str
    cutoff_ts: int
    records: tuple[dict[str, Any], ...]
    window_origin_ts: int | None = None
    window_seconds: int = 300


@dataclass(frozen=True)
class IntakeBatchSummary:
    """Structured outcome of M1 flavor_stream_intake processing."""

    batch_id: str
    namespace: str
    cutoff_ts: int
    total_input_count: int
    accepted_events: tuple[FlavorDeltaEvent, ...]
    latest_by_sku: dict[str, FlavorDeltaEvent]
    quarantined: tuple[QuarantinedRecord, ...]
    future_leak_count: int
    invalid_record_count: int
    window_buckets: tuple[WindowCapacityBucket, ...]
    causal_az_stock_totals: dict[str, int]
    causal_mean_stock: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "namespace": self.namespace,
            "cutoff_ts": self.cutoff_ts,
            "total_input_count": self.total_input_count,
            "accepted_count": len(self.accepted_events),
            "unique_sku_count": len(self.latest_by_sku),
            "quarantined_count": len(self.quarantined),
            "future_leak_count": self.future_leak_count,
            "invalid_record_count": self.invalid_record_count,
            "window_buckets": [b.to_dict() for b in self.window_buckets],
            "causal_az_stock_totals": dict(self.causal_az_stock_totals),
            "causal_mean_stock": round(self.causal_mean_stock, 6),
            "quarantined": [q.to_dict() for q in self.quarantined],
        }
