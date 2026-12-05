"""Pure stdlib ThreadingHTTPServer HTTP API and in-process request dispatcher."""

from __future__ import annotations

import argparse
import json
import os
import sys
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlparse

from cloud_sku_index.capacity_tombstone_gc import SkuCapacitySignal
from cloud_sku_index.cli import CloudSkuRuntime
from cloud_sku_index.core.shard_sqlite import CloudSkuIndexError, make_sku_key


ROUTE_CATALOG: tuple[dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "summary": "Service and SQLite WAL health check"},
    {"method": "GET", "path": "/routes", "summary": "List registered HTTP API routes"},
    {"method": "POST", "path": "/api/v1/intake/parse", "summary": "Parse and causally gate flavor delta stream"},
    {"method": "POST", "path": "/api/v1/shards/publish", "summary": "Build AZ attribute shard and commit pointer"},
    {"method": "GET", "path": "/api/v1/pointers/active", "summary": "Read active shard generation pointer"},
    {"method": "POST", "path": "/api/v1/tombstones/apply", "summary": "Arbitrate priority rules and write tombstones"},
    {"method": "POST", "path": "/api/v1/tombstones/gc", "summary": "Reclaim expired generation tombstones"},
    {"method": "POST", "path": "/api/v1/rollback/evaluate", "summary": "Evaluate release health and rollback pointer"},
    {"method": "POST", "path": "/api/v1/query/facets", "summary": "Execute active-pointer RRF facet search with evidence receipt"},
    {"method": "POST", "path": "/api/v1/query/exposure-evidence", "summary": "Ingest historical exposure records into the generation-bound evidence ledger"},
    {"method": "POST", "path": "/api/v1/query/receipt/verify", "summary": "Verify a ranking receipt digest, weights, gate, and ordering"},
    {"method": "GET", "path": "/api/v1/ledger/reconcile", "summary": "Run cross-module conservation audit"},
)


def dispatch(
    method: str,
    path: str,
    payload: dict[str, Any] | None = None,
    runtime: CloudSkuRuntime | None = None,
) -> tuple[int, dict[str, Any]]:
    """Pure in-process HTTP router handling all cloud_sku_index endpoints."""
    verb = method.strip().upper()
    parsed = urlparse(path)
    route = parsed.path.rstrip("/") or "/"
    query_params = parse_qs(parsed.query)
    body = payload if isinstance(payload, dict) else {}

    if verb == "GET" and route == "/routes":
        return HTTPStatus.OK, {"routes": list(ROUTE_CATALOG), "count": len(ROUTE_CATALOG)}

    active_runtime = runtime or CloudSkuRuntime(
        db_path=os.environ.get("CLOUD_SKU_DB_PATH", "data/cloud_sku_index.db"),
        policy_path=os.environ.get("CLOUD_SKU_POLICY_PATH"),
    )

    if verb == "GET" and route == "/healthz":
        return HTTPStatus.OK, {
            "status": "ok",
            "service": "cloud_sku_index",
            "journal_mode": active_runtime.store.journal_mode(),
            "policy_version": active_runtime.policy.get("policy_version", "unknown"),
        }

    default_ns = str(active_runtime.policy.get("default_namespace", "prod-compute-cn"))

    try:
        if verb == "POST" and route == "/api/v1/intake/parse":
            summary = active_runtime.intake.ingest_payload(body)
            return HTTPStatus.OK, summary.to_dict()

        if verb == "POST" and route == "/api/v1/shards/publish":
            exp_ver = body.get("expected_version")
            res = active_runtime.publish_batch_payload(
                body,
                override_cutoff_ts=int(body["cutoff_ts"]) if "cutoff_ts" in body else None,
                expected_version_override=int(exp_ver) if exp_ver is not None else None,
                reason=str(body.get("reason") or "api_publish"),
            )
            status_code = HTTPStatus.CONFLICT if res.get("status") == "REJECTED" else HTTPStatus.OK
            return status_code, res

        if verb == "GET" and route == "/api/v1/pointers/active":
            ns = (query_params.get("namespace") or [body.get("namespace") or default_ns])[0]
            pointer = active_runtime.pointer_vault.get_active_pointer(str(ns))
            if pointer is None:
                return HTTPStatus.NOT_FOUND, {"error_code": "POINTER_NOT_INITIALIZED", "namespace": ns}
            return HTTPStatus.OK, {
                "pointer": pointer.to_dict(),
                "generations": list(active_runtime.pointer_vault.list_generations(str(ns))),
            }

        if verb == "POST" and route == "/api/v1/tombstones/apply":
            ns = str(body.get("namespace") or default_ns)
            raw_signals = body.get("signals") or []
            signals = [
                SkuCapacitySignal(
                    sku_key=str(item.get("sku_key") or make_sku_key(item["az_code"], item["sku_id"])),
                    az_code=str(item["az_code"]),
                    sku_id=str(item["sku_id"]),
                    stock_units=int(item.get("stock_units", 0)),
                    op_type=str(item.get("op_type", "SOLDOUT")),
                    az_health=str(item.get("az_health", "HEALTHY")),
                    reserved_pool=bool(item.get("reserved_pool", False)),
                    drain_flag=bool(item.get("drain_flag", False)),
                )
                for item in raw_signals
            ]
            gen = int(body["generation"]) if body.get("generation") is not None else None
            report = active_runtime.tombstone_gc.apply_signals(ns, signals, generation=gen)
            return HTTPStatus.OK, report.to_dict()

        if verb == "POST" and route == "/api/v1/tombstones/gc":
            ns = str(body.get("namespace") or default_ns)
            retain = int(body.get("retain_generations", 2))
            gc_res = active_runtime.tombstone_gc.run_gc_sweep(ns, retain_generations=retain)
            return HTTPStatus.OK, gc_res.to_dict()

        if verb == "POST" and route == "/api/v1/rollback/evaluate":
            ns = str(body.get("namespace") or default_ns)
            rb = active_runtime.rollback_guard.evaluate_and_rollback_if_needed(
                namespace=ns,
                quarantine_ratio=float(body.get("quarantine_ratio", 0.0)),
                canary_probe_ok=bool(body.get("canary_probe_ok", True)),
                force_rollback=bool(body.get("force_rollback", False)),
                target_generation=(
                    int(body["target_generation"]) if body.get("target_generation") is not None else None
                ),
                operator_reason=str(body.get("reason") or ""),
            )
            return HTTPStatus.OK, rb.to_dict()

        if verb == "POST" and route == "/api/v1/query/facets":
            resp = active_runtime.querier.search_payload(body)
            return HTTPStatus.OK, resp.to_dict()

        if verb == "POST" and route == "/api/v1/query/exposure-evidence":
            ns = str(body.get("namespace") or default_ns)
            report = active_runtime.querier.ingest_exposure_evidence({**body, "namespace": ns})
            return HTTPStatus.OK, report

        if verb == "POST" and route == "/api/v1/query/receipt/verify":
            raw_receipt = body.get("receipt")
            receipt = raw_receipt if isinstance(raw_receipt, dict) else body
            verification = active_runtime.querier.verify_receipt(receipt)
            return HTTPStatus.OK, verification

        if verb == "GET" and route == "/api/v1/ledger/reconcile":
            ns = (query_params.get("namespace") or [body.get("namespace") or default_ns])[0]
            sheet = active_runtime.ledger.reconcile_namespace(
                namespace=str(ns),
                rollback_events=active_runtime.rollback_guard.list_rollback_events(str(ns)),
            )
            return HTTPStatus.OK, sheet.to_dict()

    except CloudSkuIndexError as exc:
        code = HTTPStatus.CONFLICT if exc.code == "STALE_VERSION_CONFLICT" else HTTPStatus.BAD_REQUEST
        if exc.code == "SHARD_NOT_FOUND":
            code = HTTPStatus.NOT_FOUND
        return code, exc.to_dict()
    except (KeyError, ValueError, TypeError) as exc:
        return HTTPStatus.BAD_REQUEST, {"error_code": "INVALID_REQUEST", "message": str(exc)}

    return HTTPStatus.NOT_FOUND, {"error_code": "ROUTE_NOT_FOUND", "method": verb, "path": route}


def create_http_server(
    host: str,
    port: int,
    runtime: CloudSkuRuntime,
) -> ThreadingHTTPServer:
    """Create a ThreadingHTTPServer bound to the given runtime."""

    class SkuIndexRequestHandler(BaseHTTPRequestHandler):
        def _send_json(self, status_code: int, data: dict[str, Any]) -> None:
            encoded = json.dumps(data, ensure_ascii=False, indent=2).encode("utf-8")
            self.send_response(int(status_code))
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def do_GET(self) -> None:
            status_code, data = dispatch("GET", self.path, None, runtime=runtime)
            self._send_json(status_code, data)

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length") or 0)
            raw_body = self.rfile.read(length) if length > 0 else b"{}"
            try:
                parsed_body = json.loads(raw_body.decode("utf-8")) if raw_body else {}
            except json.JSONDecodeError as exc:
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"error_code": "MALFORMED_JSON", "message": str(exc)},
                )
                return
            status_code, data = dispatch("POST", self.path, parsed_body, runtime=runtime)
            self._send_json(status_code, data)

        def log_message(self, format: str, *args: Any) -> None:
            return

    return ThreadingHTTPServer((host, port), SkuIndexRequestHandler)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="cloud_sku_index HTTP API server")
    parser.add_argument("--host", default=os.environ.get("CLOUD_SKU_HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("CLOUD_SKU_PORT", "8000")))
    parser.add_argument(
        "--db-path",
        default=os.environ.get("CLOUD_SKU_DB_PATH", "data/cloud_sku_index.db"),
    )
    parser.add_argument(
        "--policy-path",
        default=os.environ.get("CLOUD_SKU_POLICY_PATH"),
    )
    args = parser.parse_args(argv)
    runtime = CloudSkuRuntime(db_path=args.db_path, policy_path=args.policy_path)
    server = create_http_server(args.host, args.port, runtime)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
