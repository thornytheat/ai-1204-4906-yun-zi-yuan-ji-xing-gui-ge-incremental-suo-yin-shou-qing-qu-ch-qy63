"""Deterministic priority rule arbitrator and SQLite WAL tombstone persistence engine."""

from __future__ import annotations

import json
import sqlite3
from typing import Iterable, Sequence

from cloud_sku_index.capacity_tombstone_gc.contracts import (
    RuleDecisionReport,
    SkuCapacitySignal,
    TombstoneRecord,
    TombstoneRule,
)
from cloud_sku_index.core.shard_sqlite import ShardSqliteStore, canonical_sha256, utc_now_iso


def match_rule_condition(rule: TombstoneRule, signal: SkuCapacitySignal) -> bool:
    """Evaluate structured rule predicate against a SKU capacity signal."""
    cond = rule.condition.strip()
    if cond == "az_health == 'OUTAGE'":
        return signal.az_health.upper() == "OUTAGE"
    if cond == "reserved_pool == True and stock_units > 0":
        return signal.reserved_pool and signal.stock_units > 0
    if cond == "stock_units <= 0":
        return signal.stock_units <= 0 or signal.op_type.upper() == "SOLDOUT"
    if cond == "drain_flag == True":
        return signal.drain_flag
    if cond == "stock_units <= 3":
        return 0 < signal.stock_units <= 3
    if cond == "az_health == 'DEGRADED'":
        return signal.az_health.upper() == "DEGRADED"
    return False


def arbitrate_rules_for_signal(
    signal: SkuCapacitySignal,
    rules: Sequence[TombstoneRule],
) -> RuleDecisionReport:
    """Resolve multi-rule hits deterministically by explicit priority.

    Sorting matched rules by (-priority, rule_id) guarantees order invariance: shuffling
    the policy rule sequence yields the exact same winner and conflict report.
    """
    matched = [rule for rule in rules if match_rule_condition(rule, signal)]
    if not matched:
        return RuleDecisionReport(
            sku_key=signal.sku_key,
            winning_action="KEEP_ACTIVE",
            winning_rule_id="NONE",
            winning_priority=0,
            matched_rule_ids=(),
            has_conflict=False,
            conflict_actions=(),
        )

    ordered = sorted(matched, key=lambda r: (-int(r.priority), r.rule_id))
    winner = ordered[0]
    distinct_actions = tuple(sorted({r.action for r in ordered}))
    has_conflict = len(distinct_actions) > 1

    return RuleDecisionReport(
        sku_key=signal.sku_key,
        winning_action=winner.action,
        winning_rule_id=winner.rule_id,
        winning_priority=int(winner.priority),
        matched_rule_ids=tuple(r.rule_id for r in ordered),
        has_conflict=has_conflict,
        conflict_actions=distinct_actions if has_conflict else (),
    )


def _row_to_tombstone(row: sqlite3.Row) -> TombstoneRecord:
    return TombstoneRecord(
        namespace=str(row["namespace"]),
        generation=int(row["generation"]),
        sku_key=str(row["sku_key"]),
        az_code=str(row["az_code"]),
        sku_id=str(row["sku_id"]),
        reason_code=str(row["reason_code"]),
        winning_rule_id=str(row["winning_rule_id"]),
        winning_priority=int(row["winning_priority"]),
        conflict_rules=tuple(json.loads(str(row["conflict_json"]))),
        status=str(row["status"]),
        created_at=str(row["created_at"]),
        gc_at=str(row["gc_at"]) if row["gc_at"] is not None else None,
    )


class TombstoneRepository:
    """SQLite WAL persistence layer for generation-bound SKU withdrawal tombstones."""

    def __init__(self, store: ShardSqliteStore) -> None:
        self.store = store

    def upsert_tombstones(
        self,
        namespace: str,
        generation: int,
        entries: Iterable[tuple[SkuCapacitySignal, RuleDecisionReport]],
    ) -> list[TombstoneRecord]:
        """Persist tombstones bound to (namespace, generation) inside one WAL transaction."""
        now = utc_now_iso()
        records: list[TombstoneRecord] = []
        with self.store.transaction(immediate=True) as conn:
            for signal, decision in entries:
                reason = f"RULE_{decision.winning_rule_id}"
                conflict_payload = json.dumps(list(decision.matched_rule_ids), ensure_ascii=False)
                conn.execute(
                    """
                    INSERT INTO sku_tombstones (
                        namespace, generation, sku_key, az_code, sku_id,
                        reason_code, winning_rule_id, winning_priority,
                        conflict_json, status, created_at, gc_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'ACTIVE', ?, NULL)
                    ON CONFLICT(namespace, generation, sku_key) DO UPDATE SET
                        reason_code=excluded.reason_code,
                        winning_rule_id=excluded.winning_rule_id,
                        winning_priority=excluded.winning_priority,
                        conflict_json=excluded.conflict_json,
                        status='ACTIVE',
                        created_at=excluded.created_at,
                        gc_at=NULL
                    """,
                    (
                        namespace,
                        generation,
                        signal.sku_key,
                        signal.az_code,
                        signal.sku_id,
                        reason,
                        decision.winning_rule_id,
                        decision.winning_priority,
                        conflict_payload,
                        now,
                    ),
                )
                records.append(
                    TombstoneRecord(
                        namespace=namespace,
                        generation=generation,
                        sku_key=signal.sku_key,
                        az_code=signal.az_code,
                        sku_id=signal.sku_id,
                        reason_code=reason,
                        winning_rule_id=decision.winning_rule_id,
                        winning_priority=decision.winning_priority,
                        conflict_rules=decision.matched_rule_ids,
                        status="ACTIVE",
                        created_at=now,
                        gc_at=None,
                    )
                )
        return records

    def list_active_tombstones(self, namespace: str, generation: int) -> list[TombstoneRecord]:
        with self.store.read_conn() as conn:
            rows = conn.execute(
                """
                SELECT * FROM sku_tombstones
                WHERE namespace = ? AND generation = ? AND status = 'ACTIVE'
                ORDER BY sku_key ASC
                """,
                (namespace, generation),
            ).fetchall()
            return [_row_to_tombstone(row) for row in rows]

    def sweep_obsolete_tombstones(
        self,
        namespace: str,
        active_generation: int,
        min_retained_generation: int,
    ) -> tuple[int, int]:
        """Reclaim tombstones older than retention cutoff while protecting active generation."""
        now = utc_now_iso()
        with self.store.transaction(immediate=True) as conn:
            cursor = conn.execute(
                """
                UPDATE sku_tombstones
                SET status = 'RECLAIMED', gc_at = ?
                WHERE namespace = ?
                  AND status = 'ACTIVE'
                  AND generation < ?
                  AND generation != ?
                """,
                (now, namespace, min_retained_generation, active_generation),
            )
            reclaimed = int(cursor.rowcount)
            remaining_row = conn.execute(
                """
                SELECT COUNT(*) AS cnt FROM sku_tombstones
                WHERE namespace = ? AND status = 'ACTIVE'
                """,
                (namespace,),
            ).fetchone()
            remaining = int(remaining_row["cnt"]) if remaining_row else 0
            return reclaimed, remaining

    def compute_generation_digest(self, namespace: str, generation: int) -> str:
        """Compute deterministic SHA-256 digest of active tombstones for cache invalidation."""
        active = self.list_active_tombstones(namespace, generation)
        payload = [
            {"sku_key": rec.sku_key, "rule": rec.winning_rule_id, "priority": rec.winning_priority}
            for rec in active
        ]
        return canonical_sha256({"namespace": namespace, "generation": generation, "tombstones": payload})
