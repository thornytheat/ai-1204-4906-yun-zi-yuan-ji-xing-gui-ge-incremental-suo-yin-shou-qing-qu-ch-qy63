"""Public service facade for M3 capacity_tombstone_gc."""

from __future__ import annotations

from typing import Any, Sequence

from cloud_sku_index.capacity_tombstone_gc.contracts import (
    GcSweepReport,
    RuleDecisionReport,
    SkuCapacitySignal,
    TombstoneApplyReport,
    TombstoneRecord,
    TombstoneRule,
)
from cloud_sku_index.capacity_tombstone_gc.tombstone_engine import (
    TombstoneRepository,
    arbitrate_rules_for_signal,
)
from cloud_sku_index.core.shard_sqlite import ShardNotFoundError, ShardSqliteStore
from cloud_sku_index.shard_pointer_vault.service import ShardPointerVaultService


class CapacityTombstoneGcService:
    """Applies priority-governed sold-out SKU tombstones bound to active generations and runs GC."""

    def __init__(
        self,
        store: ShardSqliteStore,
        pointer_vault: ShardPointerVaultService,
        policy: dict[str, Any],
    ) -> None:
        self.repo = TombstoneRepository(store)
        self.pointer_vault = pointer_vault
        self.rules = self._load_rules(policy)

    @staticmethod
    def _load_rules(policy: dict[str, Any]) -> tuple[TombstoneRule, ...]:
        raw_rules = policy.get("tombstone_rules") or []
        return tuple(
            TombstoneRule(
                rule_id=str(item["rule_id"]),
                name=str(item["name"]),
                priority=int(item["priority"]),
                action=str(item["action"]).upper(),
                condition=str(item["condition"]),
            )
            for item in raw_rules
        )

    def evaluate_signal(
        self,
        signal: SkuCapacitySignal,
        rules_override: Sequence[TombstoneRule] | None = None,
    ) -> RuleDecisionReport:
        """Run deterministic rule arbitration for a single SKU signal without persisting."""
        active_rules = rules_override if rules_override is not None else self.rules
        return arbitrate_rules_for_signal(signal, active_rules)

    def apply_signals(
        self,
        namespace: str,
        signals: Sequence[SkuCapacitySignal],
        generation: int | None = None,
        rules_override: Sequence[TombstoneRule] | None = None,
    ) -> TombstoneApplyReport:
        """Evaluate capacity signals and persist winning TOMBSTONE decisions bound to generation."""
        if generation is None:
            pointer = self.pointer_vault.get_active_pointer(namespace)
            if pointer is None:
                raise ShardNotFoundError(namespace)
            target_generation = pointer.active_generation
        else:
            target_generation = generation

        active_rules = rules_override if rules_override is not None else self.rules
        decisions: list[RuleDecisionReport] = []
        to_persist: list[tuple[SkuCapacitySignal, RuleDecisionReport]] = []
        protected: list[str] = []
        throttled: list[str] = []

        for signal in sorted(signals, key=lambda item: item.sku_key):
            decision = arbitrate_rules_for_signal(signal, active_rules)
            decisions.append(decision)
            if decision.winning_action == "TOMBSTONE":
                to_persist.append((signal, decision))
            elif decision.winning_action == "PROTECT":
                protected.append(signal.sku_key)
            elif decision.winning_action == "SOFT_THROTTLE":
                throttled.append(signal.sku_key)

        if to_persist:
            self.repo.upsert_tombstones(namespace, target_generation, to_persist)

        digest = self.repo.compute_generation_digest(namespace, target_generation)
        tombstoned_keys = tuple(sorted(sig.sku_key for sig, _ in to_persist))
        return TombstoneApplyReport(
            namespace=namespace,
            generation=target_generation,
            evaluated_count=len(signals),
            tombstoned_keys=tombstoned_keys,
            protected_keys=tuple(sorted(protected)),
            throttled_keys=tuple(sorted(throttled)),
            decisions=tuple(decisions),
            tombstone_digest=digest,
        )

    def get_active_tombstones(self, namespace: str, generation: int | None = None) -> tuple[TombstoneRecord, ...]:
        """List active tombstones for the specified or currently active shard generation."""
        if generation is None:
            pointer = self.pointer_vault.get_active_pointer(namespace)
            if pointer is None:
                return ()
            generation = pointer.active_generation
        return tuple(self.repo.list_active_tombstones(namespace, generation))

    def get_tombstoned_sku_keys(self, namespace: str, generation: int | None = None) -> frozenset[str]:
        """Return canonical set of tombstoned sku_keys excluded from query serving."""
        return frozenset(rec.sku_key for rec in self.get_active_tombstones(namespace, generation))

    def get_tombstone_digest(self, namespace: str, generation: int) -> str:
        """Compute deterministic tombstone digest for downstream cache key validation."""
        return self.repo.compute_generation_digest(namespace, generation)

    def run_gc_sweep(self, namespace: str, retain_generations: int = 2) -> GcSweepReport:
        """Sweep tombstones older than active_generation - retain_generations while guarding active gen."""
        pointer = self.pointer_vault.get_active_pointer(namespace)
        if pointer is None:
            raise ShardNotFoundError(namespace)
        min_retained = max(1, pointer.active_generation - max(0, retain_generations) + 1)
        reclaimed, remaining = self.repo.sweep_obsolete_tombstones(
            namespace=namespace,
            active_generation=pointer.active_generation,
            min_retained_generation=min_retained,
        )
        return GcSweepReport(
            namespace=namespace,
            active_generation=pointer.active_generation,
            min_retained_generation=min_retained,
            reclaimed_count=reclaimed,
            remaining_active_count=remaining,
        )
