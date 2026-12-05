"""SQLite WAL connection management, schema initialization, and atomic JSON helpers."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import tempfile
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator


class CloudSkuIndexError(Exception):
    """Base exception for cloud_sku_index domain errors."""

    def __init__(self, code: str, message: str, detail: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.detail = detail or {}

    def to_dict(self) -> dict[str, Any]:
        return {
            "error_code": self.code,
            "message": self.message,
            "detail": self.detail,
        }


class StalePointerVersionError(CloudSkuIndexError):
    """Raised when an optimistic-lock pointer commit carries a stale version."""

    def __init__(self, namespace: str, expected_version: int, actual_version: int) -> None:
        super().__init__(
            code="STALE_VERSION_CONFLICT",
            message=(
                f"Optimistic lock rejected for namespace={namespace}: "
                f"expected version {expected_version}, actual version {actual_version}"
            ),
            detail={
                "namespace": namespace,
                "expected_version": expected_version,
                "actual_version": actual_version,
            },
        )
        self.namespace = namespace
        self.expected_version = expected_version
        self.actual_version = actual_version


class ShardNotFoundError(CloudSkuIndexError):
    """Raised when a requested namespace or generation shard snapshot is absent."""

    def __init__(self, namespace: str, generation: int | None = None) -> None:
        super().__init__(
            code="SHARD_NOT_FOUND",
            message=f"Shard not found for namespace={namespace}, generation={generation}",
            detail={"namespace": namespace, "generation": generation},
        )


class ConfigCycleError(CloudSkuIndexError):
    """Raised when a compute stage DAG contains a dependency cycle."""

    def __init__(self, cycle_path: list[str]) -> None:
        super().__init__(
            code="STAGE_DAG_CYCLE",
            message="Cycle detected in shard pipeline stage DAG: " + " -> ".join(cycle_path),
            detail={"cycle_path": cycle_path},
        )
        self.cycle_path = cycle_path


class PolicyLoadError(CloudSkuIndexError):
    """Raised when the policy JSON cannot be loaded or validated."""

    def __init__(self, path: str, reason: str) -> None:
        super().__init__(
            code="POLICY_LOAD_ERROR",
            message=f"Failed to load shard policy at {path}: {reason}",
            detail={"path": path, "reason": reason},
        )


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS shard_pointers (
    namespace TEXT PRIMARY KEY,
    active_generation INTEGER NOT NULL,
    active_shard_id TEXT NOT NULL,
    lock_version INTEGER NOT NULL,
    config_fingerprint TEXT NOT NULL,
    previous_generation INTEGER,
    status TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS shard_pointer_history (
    history_id INTEGER PRIMARY KEY AUTOINCREMENT,
    namespace TEXT NOT NULL,
    from_generation INTEGER,
    to_generation INTEGER NOT NULL,
    shard_id TEXT NOT NULL,
    lock_version INTEGER NOT NULL,
    action TEXT NOT NULL,
    reason TEXT NOT NULL,
    config_fingerprint TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS shard_snapshots (
    namespace TEXT NOT NULL,
    generation INTEGER NOT NULL,
    shard_id TEXT NOT NULL,
    config_fingerprint TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    doc_count INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (namespace, generation)
);

CREATE TABLE IF NOT EXISTS sku_tombstones (
    namespace TEXT NOT NULL,
    generation INTEGER NOT NULL,
    sku_key TEXT NOT NULL,
    az_code TEXT NOT NULL,
    sku_id TEXT NOT NULL,
    reason_code TEXT NOT NULL,
    winning_rule_id TEXT NOT NULL,
    winning_priority INTEGER NOT NULL,
    conflict_json TEXT NOT NULL,
    status TEXT NOT NULL,
    created_at TEXT NOT NULL,
    gc_at TEXT,
    PRIMARY KEY (namespace, generation, sku_key)
);

CREATE TABLE IF NOT EXISTS rollback_events (
    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
    namespace TEXT NOT NULL,
    from_generation INTEGER NOT NULL,
    to_generation INTEGER NOT NULL,
    trigger_reason TEXT NOT NULL,
    soldout_ratio REAL NOT NULL,
    cache_invalidated_count INTEGER NOT NULL,
    config_fingerprint TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS reconcile_ledger (
    run_id TEXT PRIMARY KEY,
    namespace TEXT NOT NULL,
    generation INTEGER NOT NULL,
    lock_version INTEGER NOT NULL,
    shard_id TEXT NOT NULL,
    indexed_count INTEGER NOT NULL,
    active_count INTEGER NOT NULL,
    tombstoned_count INTEGER NOT NULL,
    zombie_count INTEGER NOT NULL,
    conservation_ok INTEGER NOT NULL,
    snapshot_path TEXT NOT NULL,
    report_json TEXT NOT NULL,
    created_at TEXT NOT NULL
);
"""


def utc_now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 format."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def make_sku_key(az_code: str, sku_id: str) -> str:
    """Construct canonical composite key for an AZ-scoped compute SKU."""
    return f"{az_code.strip()}::{sku_id.strip()}"


def canonical_sha256(payload: Any) -> str:
    """Compute deterministic SHA-256 hex digest over JSON-serializable payloads."""
    encoded = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def atomic_write_json(target_path: str | Path, payload: Any) -> Path:
    """Atomically persist formatted JSON via temporary file, fsync, and os.replace."""
    dest = Path(target_path)
    dest.parent.mkdir(parents=True, exist_ok=True)
    serialized = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    fd, tmp_name = tempfile.mkstemp(prefix=".tmp_sku_", suffix=".json", dir=str(dest.parent))
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(serialized)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, dest)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise
    return dest


def load_shard_policy(policy_path: str | Path | None = None) -> dict[str, Any]:
    """Load shard policy JSON from explicit path, env var, or repository default."""
    candidate = policy_path or os.environ.get("CLOUD_SKU_POLICY_PATH")
    if candidate:
        resolved = Path(candidate)
    else:
        resolved = Path(__file__).resolve().parents[3] / "configs" / "sku_shard_policy.json"
    if not resolved.is_file():
        raise PolicyLoadError(str(resolved), "policy file does not exist")
    try:
        raw = json.loads(resolved.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise PolicyLoadError(str(resolved), str(exc)) from exc
    if not isinstance(raw, dict):
        raise PolicyLoadError(str(resolved), "root JSON value must be an object")
    required_keys = ("normalization", "bucket_edges", "tombstone_rules", "rollback_guard", "ranking")
    missing = [k for k in required_keys if k not in raw]
    if missing:
        raise PolicyLoadError(str(resolved), f"missing required keys: {', '.join(missing)}")
    return raw


class ShardSqliteStore:
    """Thread-safe SQLite WAL persistence wrapper shared across storage services."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=10.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        conn.execute("PRAGMA busy_timeout=5000;")
        return conn

    def _init_schema(self) -> None:
        conn = self._connect()
        try:
            conn.executescript(SCHEMA_SQL)
        finally:
            conn.close()

    @contextmanager
    def transaction(self, immediate: bool = True) -> Iterator[sqlite3.Connection]:
        """Yield a SQLite connection wrapped in an explicit transaction."""
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE;" if immediate else "BEGIN;")
            yield conn
            conn.execute("COMMIT;")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

    @contextmanager
    def read_conn(self) -> Iterator[sqlite3.Connection]:
        """Yield a read-only SQLite connection with WAL snapshot isolation."""
        conn = self._connect()
        try:
            yield conn
        finally:
            conn.close()

    def journal_mode(self) -> str:
        """Inspect active SQLite journal mode for health verification."""
        with self.read_conn() as conn:
            row = conn.execute("PRAGMA journal_mode;").fetchone()
            return str(row[0]).lower() if row else "unknown"
