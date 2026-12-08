"""Standard-library ThreadingHTTPServer API for streaming railway dispatch telegraph parsing."""

from __future__ import annotations

import base64
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from typing import Any
from urllib.parse import parse_qs, urlparse

from .bureau_log import BureauLogError
from .dispatcher import RailDispatchEngine
from .telegraph_rx import WireIntakeError

ROUTE_CATALOG: list[dict[str, str]] = [
    {"method": "GET", "path": "/healthz", "description": "Service and SQLite WAL health check"},
    {"method": "GET", "path": "/routes", "description": "List available HTTP endpoints"},
    {"method": "GET", "path": "/api/v1/wires", "description": "List registered telegraph wires"},
    {"method": "POST", "path": "/api/v1/wires", "description": "Open a bounded dispatch telegraph wire"},
    {
        "method": "POST",
        "path": "/api/v1/wires/<id>/chunks",
        "description": "Ingest a raw byte chunk into a streaming wire",
    },
    {
        "method": "POST",
        "path": "/api/v1/wires/<id>/resume",
        "description": "Reconnect a wire and re-anchor it onto its durable replay checkpoint",
    },
    {
        "method": "GET",
        "path": "/api/v1/wires/<id>/orders",
        "description": "Fetch committed orders, quarantined half-frames, and telemetry for a wire",
    },
    {
        "method": "GET",
        "path": "/api/v1/timetables",
        "description": "Fetch active bureau timetable rulebook and rollback audits",
    },
    {
        "method": "POST",
        "path": "/api/v1/timetables",
        "description": "Register or switch bureau timetable version with optimistic lock",
    },
]


class RailDispatchHTTPServer(ThreadingHTTPServer):
    """ThreadingHTTPServer carrying a shared RailDispatchEngine instance."""

    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, server_address: tuple[str, int], engine: RailDispatchEngine) -> None:
        self.engine = engine
        super().__init__(server_address, RailDispatchRequestHandler)


class RailDispatchRequestHandler(BaseHTTPRequestHandler):
    """JSON HTTP handler exposing railway dispatch wire intake and timetable APIs."""

    server: RailDispatchHTTPServer

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        return

    def _send_json(self, status: int, payload: dict[str, object]) -> None:
        raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _read_json_body(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0") or "0")
        if length <= 0:
            return {}
        if length > 2 * 1024 * 1024:
            raise ValueError("request body exceeds 2 MiB limit")
        raw = self.rfile.read(length)
        parsed = json.loads(raw.decode("utf-8"))
        if not isinstance(parsed, dict):
            raise ValueError("JSON body must be an object")
        return parsed

    def do_GET(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        query = parse_qs(parsed.query)

        if path == "/healthz":
            self._send_json(HTTPStatus.OK, self.server.engine.health_snapshot())
            return

        if path == "/routes":
            self._send_json(HTTPStatus.OK, {"routes": ROUTE_CATALOG})
            return

        if path == "/api/v1/wires":
            self._send_json(HTTPStatus.OK, {"wires": self.server.engine.list_wires()})
            return

        if path == "/api/v1/timetables":
            bureau_id = (query.get("bureau_id") or [""])[0].strip()
            if not bureau_id:
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"error": "bureau_id query parameter is required"},
                )
                return
            try:
                tb = self.server.engine.get_timetable(bureau_id)
                audits = self.server.engine.store.list_rollback_audits(bureau_id)
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "timetable": tb.to_dict(),
                        "rollback_audits": [a.to_dict() for a in audits],
                    },
                )
            except BureauLogError as exc:
                self._send_json(HTTPStatus.NOT_FOUND, exc.to_dict())
            return

        parts = [p for p in path.split("/") if p]
        if len(parts) == 5 and parts[:3] == ["api", "v1", "wires"] and parts[4] == "orders":
            wire_id = parts[3]
            try:
                snapshot = self.server.engine.wire_orders_snapshot(wire_id)
                self._send_json(HTTPStatus.OK, snapshot)
            except WireIntakeError as exc:
                self._send_json(HTTPStatus.NOT_FOUND, exc.to_dict())
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": f"route not found: {path}"})

    def do_POST(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        try:
            body = self._read_json_body()
        except (ValueError, json.JSONDecodeError) as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"invalid JSON payload: {exc}"})
            return

        if path == "/api/v1/wires":
            wire_id = str(body.get("wire_id", "")).strip()
            bureau_id = str(body.get("bureau_id", "")).strip()
            if not wire_id or not bureau_id:
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"error": "wire_id and bureau_id are required"},
                )
                return
            try:
                info = self.server.engine.open_wire(
                    wire_id,
                    bureau_id,
                    max_queue_bytes=int(body.get("max_queue_bytes", 65536)),
                    max_chunk_bytes=int(body.get("max_chunk_bytes", 16384)),
                    max_line_bytes=int(body.get("max_line_bytes", 4096)),
                    max_frame_bytes=int(body.get("max_frame_bytes", 32768)),
                    strict_monotonic_seq=bool(body.get("strict_monotonic_seq", False)),
                )
                self._send_json(HTTPStatus.CREATED, info)
            except WireIntakeError as exc:
                status = (
                    HTTPStatus.CONFLICT
                    if exc.code.value == "ERR_WIRE_ALREADY_EXISTS"
                    else HTTPStatus.BAD_REQUEST
                )
                self._send_json(status, exc.to_dict())
            return

        if path == "/api/v1/timetables":
            bureau_id = str(body.get("bureau_id", "")).strip()
            rulebook_version = str(body.get("rulebook_version", "")).strip()
            if not bureau_id or not rulebook_version:
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"error": "bureau_id and rulebook_version are required"},
                )
                return
            prefixes = body.get("allowed_station_prefixes")
            expected_rev = body.get("expected_revision")
            try:
                if expected_rev is not None:
                    result = self.server.engine.switch_timetable(
                        bureau_id,
                        rulebook_version,
                        int(expected_rev),
                        allowed_station_prefixes=prefixes,
                        min_window_minutes=body.get("min_window_minutes"),
                        max_window_minutes=body.get("max_window_minutes"),
                        recall_active_orders=bool(body.get("recall_active_orders", False)),
                        reason=str(body.get("reason", "api_timetable_switch")),
                    )
                    self._send_json(HTTPStatus.OK, result)
                else:
                    tb = self.server.engine.register_timetable(
                        bureau_id,
                        rulebook_version,
                        prefixes or ["BJ", "SH", "ZZ", "SY", "WH"],
                        min_window_minutes=int(body.get("min_window_minutes", 5)),
                        max_window_minutes=int(body.get("max_window_minutes", 360)),
                        max_repair_ratio=float(body.get("max_repair_ratio", 0.05)),
                    )
                    self._send_json(HTTPStatus.CREATED, {"timetable": tb.to_dict()})
            except BureauLogError as exc:
                status = (
                    HTTPStatus.CONFLICT
                    if exc.code.value == "ERR_REVISION_CONFLICT"
                    else HTTPStatus.BAD_REQUEST
                )
                self._send_json(status, exc.to_dict())
            return

        parts = [p for p in path.split("/") if p]
        if len(parts) == 5 and parts[:3] == ["api", "v1", "wires"] and parts[4] == "resume":
            wire_id = parts[3]
            bureau_id = str(body.get("bureau_id", "")).strip()
            if not bureau_id:
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"error": "bureau_id is required to resume a wire"},
                )
                return
            try:
                result = self.server.engine.resume_wire(wire_id, bureau_id)
                self._send_json(HTTPStatus.OK, result)
            except WireIntakeError as exc:
                self._send_json(HTTPStatus.NOT_FOUND, exc.to_dict())
            return

        if len(parts) == 5 and parts[:3] == ["api", "v1", "wires"] and parts[4] == "chunks":
            wire_id = parts[3]
            try:
                if "chunk_b64" in body:
                    raw_bytes = base64.b64decode(str(body["chunk_b64"]), validate=True)
                elif "chunk_hex" in body:
                    raw_bytes = bytes.fromhex(str(body["chunk_hex"]))
                elif "text" in body:
                    raw_bytes = str(body["text"]).encode("utf-8")
                else:
                    raw_bytes = b""
                is_eof = bool(body.get("is_eof", False))
                stream_offset = body.get("stream_offset")
                result = self.server.engine.ingest_chunk(
                    wire_id,
                    raw_bytes,
                    is_eof=is_eof,
                    stream_offset=int(stream_offset) if stream_offset is not None else None,
                )
                self._send_json(HTTPStatus.OK, result)
            except (ValueError, TypeError) as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"invalid chunk encoding: {exc}"})
            except WireIntakeError as exc:
                status = (
                    HTTPStatus.NOT_FOUND
                    if exc.code.value == "ERR_WIRE_NOT_FOUND"
                    else HTTPStatus.TOO_MANY_REQUESTS
                    if exc.code.value == "ERR_RX_BACKPRESSURE"
                    else HTTPStatus.BAD_REQUEST
                )
                self._send_json(status, exc.to_dict())
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": f"route not found: {path}"})


def create_http_server(
    *,
    host: str = "0.0.0.0",
    port: int = 8000,
    data_dir: str | None = None,
) -> RailDispatchHTTPServer:
    """Instantiate a RailDispatchHTTPServer backed by a RailDispatchEngine."""
    engine = RailDispatchEngine(data_dir=data_dir)
    return RailDispatchHTTPServer((host, port), engine)
