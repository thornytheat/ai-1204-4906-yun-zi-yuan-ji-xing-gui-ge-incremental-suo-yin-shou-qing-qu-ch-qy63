"""Unit tests for M1 flavor_stream_intake (covers  and )."""

from __future__ import annotations

import copy
import unittest

from cloud_sku_index.flavor_stream_intake import (
    FlavorStreamIntakeService,
    IntakeRequest,
)


def _sample_record(
    event_id: str,
    sku_id: str = "ecs.g8i.2xlarge",
    az_code: str = "cn-east-1a",
    event_ts: int = 1764840050,
    window_start_ts: int | None = None,
    window_end_ts: int | None = None,
    stock_units: int = 10,
    op_type: str = "UPSERT",
) -> dict:
    rec = {
        "event_id": event_id,
        "sku_id": sku_id,
        "az_code": az_code,
        "family": "general-g8i",
        "vcpu": 8,
        "memory_gib": 32,
        "nvme_gb": 200,
        "net_gbps": 12.5,
        "price_per_hr": 0.42,
        "stock_units": stock_units,
        "op_type": op_type,
        "event_ts": event_ts,
        "tags": ["intel-emr", "general"],
        "az_health": "HEALTHY",
        "reserved_pool": False,
        "drain_flag": False,
    }
    if window_start_ts is not None:
        rec["window_start_ts"] = window_start_ts
    if window_end_ts is not None:
        rec["window_end_ts"] = window_end_ts
    return rec


class TestFlavorStreamIntake(unittest.TestCase):
    """Verify M1 parsing, half-open windowing, and causal future-leak isolation."""

    def setUp(self) -> None:
        self.service = FlavorStreamIntakeService(default_window_seconds=300)

    def test_half_open_window_boundary_assignment(self) -> None:
        """Boundary timestamp ts == end belongs exclusively to next half-open [end, next_end)."""
        origin = 1764840000
        records = (
            _sample_record("e1", sku_id="sku-1", event_ts=1764840000, stock_units=5),
            _sample_record("e2", sku_id="sku-2", event_ts=1764840299, stock_units=7),
            _sample_record("e3", sku_id="sku-3", event_ts=1764840300, stock_units=11),
            _sample_record("e4", sku_id="sku-4", event_ts=1764840599, stock_units=13),
        )
        summary = self.service.ingest_batch(
            IntakeRequest(
                batch_id="b-guard_23",
                namespace="prod-compute-cn",
                cutoff_ts=1764840600,
                records=records,
                window_origin_ts=origin,
                window_seconds=300,
            )
        )
        self.assertEqual(len(summary.accepted_events), 4)
        self.assertEqual(len(summary.window_buckets), 2)
        b0, b1 = summary.window_buckets
        self.assertEqual((b0.window_start_ts, b0.window_end_ts), (1764840000, 1764840300))
        self.assertEqual((b1.window_start_ts, b1.window_end_ts), (1764840300, 1764840600))
        self.assertEqual(b0.event_count, 2)
        self.assertEqual(b1.event_count, 2)
        self.assertEqual(b0.total_stock_units, 12)
        self.assertEqual(b1.total_stock_units, 24)
        self.assertEqual(b0.total_stock_units + b1.total_stock_units, 36)

    def test_explicit_window_rejects_upper_endpoint(self) -> None:
        """Explicit [start, end) rejects event_ts == end with HALF_OPEN_UPPER_BOUND_EXCLUDED."""
        records = (
            _sample_record(
                "e-edge",
                event_ts=1764840300,
                window_start_ts=1764840000,
                window_end_ts=1764840300,
            ),
        )
        summary = self.service.ingest_batch(
            IntakeRequest(
                batch_id="b-upper",
                namespace="prod-compute-cn",
                cutoff_ts=1764840600,
                records=records,
            )
        )
        self.assertEqual(len(summary.accepted_events), 0)
        self.assertEqual(summary.invalid_record_count, 1)
        self.assertEqual(summary.quarantined[0].reason_code, "HALF_OPEN_UPPER_BOUND_EXCLUDED")

    def test_future_timestamp_leak_invariance(self) -> None:
        """Mutating or injecting future records (event_ts > cutoff_ts) never alters causal stats."""
        base_records = [
            _sample_record("e1", sku_id="sku-a", az_code="cn-east-1a", event_ts=1764840100, stock_units=20),
            _sample_record("e2", sku_id="sku-b", az_code="cn-east-1b", event_ts=1764840200, stock_units=40),
        ]
        future_a = _sample_record("e-fut", sku_id="sku-a", az_code="cn-east-1a", event_ts=1764840999, stock_units=9999)
        future_b = _sample_record("e-fut", sku_id="sku-a", az_code="cn-east-1a", event_ts=1764845000, stock_units=0)

        res_clean = self.service.ingest_batch(
            IntakeRequest("b1", "prod-compute-cn", cutoff_ts=1764840300, records=tuple(base_records))
        )
        res_with_fut_a = self.service.ingest_batch(
            IntakeRequest("b2", "prod-compute-cn", cutoff_ts=1764840300, records=tuple(base_records + [future_a]))
        )
        res_with_fut_b = self.service.ingest_batch(
            IntakeRequest("b3", "prod-compute-cn", cutoff_ts=1764840300, records=tuple(base_records + [future_b]))
        )

        self.assertEqual(res_with_fut_a.future_leak_count, 1)
        self.assertEqual(res_with_fut_a.quarantined[0].reason_code, "FUTURE_TS_LEAK")
        self.assertEqual(res_clean.causal_az_stock_totals, res_with_fut_a.causal_az_stock_totals)
        self.assertEqual(res_clean.causal_az_stock_totals, res_with_fut_b.causal_az_stock_totals)
        self.assertAlmostEqual(res_clean.causal_mean_stock, res_with_fut_a.causal_mean_stock, places=12)
        self.assertAlmostEqual(res_clean.causal_mean_stock, res_with_fut_b.causal_mean_stock, places=12)
        self.assertEqual(
            res_clean.latest_by_sku["cn-east-1a::sku-a"].stock_units,
            res_with_fut_b.latest_by_sku["cn-east-1a::sku-a"].stock_units,
        )

    def test_latest_event_deduplication_per_sku_key(self) -> None:
        """Latest causal timestamp per (az_code, sku_id) wins deterministically."""
        records = (
            _sample_record("e-old", sku_id="sku-x", event_ts=1764840100, stock_units=30),
            _sample_record("e-new", sku_id="sku-x", event_ts=1764840200, stock_units=4),
            _sample_record("e-mid", sku_id="sku-x", event_ts=1764840150, stock_units=15),
        )
        summary = self.service.ingest_batch(
            IntakeRequest("b-dedup", "prod-compute-cn", cutoff_ts=1764840300, records=records)
        )
        self.assertEqual(len(summary.latest_by_sku), 1)
        winner = summary.latest_by_sku["cn-east-1a::sku-x"]
        self.assertEqual(winner.event_id, "e-new")
        self.assertEqual(winner.stock_units, 4)

    def test_invalid_spec_and_op_type_quarantined_with_conservation(self) -> None:
        """Malformed numeric specs and unknown op_types are isolated without breaking input conservation."""
        bad_num = _sample_record("e-bad-num", event_ts=1764840100)
        bad_num["vcpu"] = -4
        bad_op = _sample_record("e-bad-op", event_ts=1764840120, op_type="EXPLODE")
        good = _sample_record("e-good", event_ts=1764840130)
        fut = _sample_record("e-fut", event_ts=1764840900)

        summary = self.service.ingest_batch(
            IntakeRequest("b-cons", "prod-compute-cn", cutoff_ts=1764840300, records=(bad_num, bad_op, good, fut))
        )
        self.assertEqual(summary.total_input_count, 4)
        self.assertEqual(len(summary.accepted_events), 1)
        self.assertEqual(summary.invalid_record_count, 2)
        self.assertEqual(summary.future_leak_count, 1)
        self.assertEqual(
            len(summary.accepted_events) + summary.invalid_record_count + summary.future_leak_count,
            summary.total_input_count,
        )

    def test_merge_catalog_state_handles_upsert_and_delete(self) -> None:
        """Merging deltas updates existing SKUs and deletes removed SKUs without mutating baseline."""
        base = self.service.ingest_batch(
            IntakeRequest(
                "b-base",
                "prod-compute-cn",
                cutoff_ts=1764840300,
                records=(
                    _sample_record("e1", sku_id="sku-1", event_ts=1764840050, stock_units=10),
                    _sample_record("e2", sku_id="sku-2", event_ts=1764840060, stock_units=20),
                ),
            )
        )
        base_copy = copy.deepcopy(base.latest_by_sku)
        deltas = self.service.ingest_batch(
            IntakeRequest(
                "b-delta",
                "prod-compute-cn",
                cutoff_ts=1764840600,
                records=(
                    _sample_record("e3", sku_id="sku-1", event_ts=1764840400, stock_units=0, op_type="SOLDOUT"),
                    _sample_record("e4", sku_id="sku-2", event_ts=1764840410, stock_units=0, op_type="DELETE"),
                    _sample_record("e5", sku_id="sku-3", event_ts=1764840420, stock_units=15, op_type="UPSERT"),
                ),
            )
        )
        merged = self.service.merge_catalog_state(base.latest_by_sku, deltas.accepted_events)
        self.assertEqual(set(merged.keys()), {"cn-east-1a::sku-1", "cn-east-1a::sku-3"})
        self.assertEqual(merged["cn-east-1a::sku-1"].stock_units, 0)
        self.assertEqual(set(base.latest_by_sku.keys()), set(base_copy.keys()))


if __name__ == "__main__":
    unittest.main()
