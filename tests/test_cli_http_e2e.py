"""End-to-end tests for RailDispatchEngine, CLI subcommands, and live HTTP server."""

from __future__ import annotations

import base64
import io
import json
from pathlib import Path
import tempfile
import threading
import unittest
from urllib import error as urlerror
from urllib import request as urlrequest

from rail_dispatch_wire.cli import main as cli_main
from rail_dispatch_wire.dispatcher import RailDispatchEngine
from rail_dispatch_wire.server import create_http_server


class TestCliHttpEndToEnd(unittest.TestCase):
    """Covers live HTTP APIs on ephemeral port, cross-module version propagation, and CLI."""

    def _http_json(
        self,
        base_url: str,
        method: str,
        path: str,
        payload: dict[str, object] | None = None,
    ) -> tuple[int, dict[str, object]]:
        data = json.dumps(payload).encode("utf-8") if payload is not None else None
        headers = {"Content-Type": "application/json"} if data is not None else {}
        req = urlrequest.Request(f"{base_url}{path}", data=data, headers=headers, method=method)
        try:
            with urlrequest.urlopen(req, timeout=5) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urlerror.HTTPError as exc:
            return exc.code, json.loads(exc.read().decode("utf-8"))

    def test_live_http_full_streaming_and_timetable_switch_flow(self) -> None:
        with tempfile.TemporaryDirectory(prefix="rail_http_") as tmp_dir:
            server = create_http_server(host="127.0.0.1", port=0, data_dir=tmp_dir)
            port = server.server_address[1]
            base_url = f"http://127.0.0.1:{port}"
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                status, health = self._http_json(base_url, "GET", "/healthz")
                self.assertEqual(status, 200)
                self.assertEqual(health["status"], "ok")
                self.assertEqual(health["journal_mode"], "wal")

                status, routes = self._http_json(base_url, "GET", "/routes")
                self.assertEqual(status, 200)
                paths = {r["path"] for r in routes["routes"]}
                self.assertIn("/api/v1/wires", paths)
                self.assertIn("/api/v1/wires/<id>/chunks", paths)
                self.assertIn("/api/v1/wires/<id>/orders", paths)
                self.assertIn("/api/v1/timetables", paths)

                status, tb_resp = self._http_json(
                    base_url,
                    "POST",
                    "/api/v1/timetables",
                    {
                        "bureau_id": "BJ-HTTP",
                        "rulebook_version": "TT-HTTP-V1",
                        "allowed_station_prefixes": ["BJ", "ZZ"],
                    },
                )
                self.assertEqual(status, 201)
                self.assertEqual(tb_resp["timetable"]["revision"], 1)

                status, wire_resp = self._http_json(
                    base_url,
                    "POST",
                    "/api/v1/wires",
                    {"wire_id": "wire-http-1", "bureau_id": "BJ-HTTP"},
                )
                self.assertEqual(status, 201)
                self.assertEqual(wire_resp["wire_id"], "wire-http-1")

                # Stream a frame split right across a CJK character ('北') and NNNN boundary.
                full_msg = (
                    "ZCZC 0001\r\n"
                    "CMD: BJ-HTTP-01\r\n"
                    "RULE: TT-HTTP-V1\r\n"
                    "LINE: 京沪高铁\\/北京南站-廊坊站\r\n"
                    "TRACK: BJN/G08\r\n"
                    "WINDOW: 2026-11-19 02:00..2026-11-19 03:00\r\n"
                    "TEXT: 接触网检修\r\n"
                    "NNNN\r\n"
                ).encode("utf-8")
                cut_point = full_msg.index("北京".encode("utf-8")) + 1
                part1 = full_msg[:cut_point]
                part2 = full_msg[cut_point:-3]
                part3 = full_msg[-3:]

                s1, r1 = self._http_json(
                    base_url,
                    "POST",
                    "/api/v1/wires/wire-http-1/chunks",
                    {"chunk_b64": base64.b64encode(part1).decode("ascii")},
                )
                self.assertEqual(s1, 200)
                self.assertEqual(r1["committed_orders"], [])

                s2, r2 = self._http_json(
                    base_url,
                    "POST",
                    "/api/v1/wires/wire-http-1/chunks",
                    {"chunk_b64": base64.b64encode(part2).decode("ascii")},
                )
                self.assertEqual(s2, 200)
                self.assertEqual(len(r2["held_previews"]), 1)
                self.assertEqual(r2["committed_orders"], [])

                s3, r3 = self._http_json(
                    base_url,
                    "POST",
                    "/api/v1/wires/wire-http-1/chunks",
                    {"chunk_b64": base64.b64encode(part3).decode("ascii")},
                )
                self.assertEqual(s3, 200)
                self.assertEqual(len(r3["committed_orders"]), 1)
                self.assertEqual(r3["committed_orders"][0]["line_name"], "京沪高铁/北京南站-廊坊站")

                # Switch timetable via POST /api/v1/timetables with optimistic lock revision=2.
                s_sw, sw_resp = self._http_json(
                    base_url,
                    "POST",
                    "/api/v1/timetables",
                    {
                        "bureau_id": "BJ-HTTP",
                        "rulebook_version": "TT-HTTP-V2",
                        "expected_revision": 2,
                        "recall_active_orders": True,
                        "reason": "http_emergency_cutover",
                    },
                )
                self.assertEqual(s_sw, 200)
                self.assertEqual(sw_resp["timetable"]["rulebook_version"], "TT-HTTP-V2")
                self.assertEqual(sw_resp["rollback_audit"]["recalled_cmd_nos"], ["BJ-HTTP-01"])

                # Query GET /api/v1/wires/<id>/orders
                s_ord, snap = self._http_json(base_url, "GET", "/api/v1/wires/wire-http-1/orders")
                self.assertEqual(s_ord, 200)
                self.assertEqual(len(snap["orders"]), 1)
                self.assertEqual(snap["orders"][0]["status"], "RECALLED")
            finally:
                server.shutdown()
                server.server_close()
                server.engine.close()

    def test_http_optimistic_lock_conflict_returns_409(self) -> None:
        with tempfile.TemporaryDirectory(prefix="rail_http_409_") as tmp_dir:
            server = create_http_server(host="127.0.0.1", port=0, data_dir=tmp_dir)
            base_url = f"http://127.0.0.1:{server.server_address[1]}"
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                self._http_json(
                    base_url,
                    "POST",
                    "/api/v1/timetables",
                    {"bureau_id": "SH-409", "rulebook_version": "TT-1"},
                )
                status, err = self._http_json(
                    base_url,
                    "POST",
                    "/api/v1/timetables",
                    {
                        "bureau_id": "SH-409",
                        "rulebook_version": "TT-2",
                        "expected_revision": 99,
                    },
                )
                self.assertEqual(status, 409)
                self.assertEqual(err["code"], "ERR_REVISION_CONFLICT")
            finally:
                server.shutdown()
                server.server_close()
                server.engine.close()

    def test_engine_cross_module_timetable_switch_quarantines_in_flight_preview(self) -> None:
        with tempfile.TemporaryDirectory(prefix="rail_eng_") as tmp_dir:
            engine = RailDispatchEngine(data_dir=Path(tmp_dir))
            try:
                engine.register_timetable("ZZ", "TT-V1", ["ZZ"])
                engine.open_wire("wire-zz", "ZZ")
                # Feed frame up to TEXT without NNNN so preview is held.
                half = (
                    "ZCZC 0001\r\n"
                    "CMD: ZZ-INFLIGHT\r\n"
                    "RULE: TT-V1\r\n"
                    "LINE: 京广高铁/郑州东站\r\n"
                    "TRACK: ZZD/G01\r\n"
                    "WINDOW: 2026-11-18 04:00..2026-11-18 05:00\r\n"
                    "TEXT: 正在传输中\r\n"
                ).encode("utf-8")
                r1 = engine.ingest_chunk("wire-zz", half)
                self.assertEqual(len(r1["held_previews"]), 1)
                self.assertEqual(r1["committed_orders"], [])

                # Switch timetable version mid-frame!
                sw = engine.switch_timetable("ZZ", "TT-V2", expected_revision=1)
                self.assertEqual(len(sw["stale_previews_quarantined"]), 1)

                # Now NNNN arrives for the stale frame: FSM must reject it as stale version!
                r2 = engine.ingest_chunk("wire-zz", b"NNNN\r\n")
                self.assertEqual(r2["committed_orders"], [])
                self.assertEqual(len(r2["quarantined"]), 1)
                self.assertEqual(r2["quarantined"][0]["error_code"], "ERR_STALE_RULEBOOK_VERSION")
            finally:
                engine.close()

    def test_http_resume_reanchors_half_frame_across_reconnect(self) -> None:
        with tempfile.TemporaryDirectory(prefix="rail_http_resume_") as tmp_dir:
            server = create_http_server(host="127.0.0.1", port=0, data_dir=tmp_dir)
            port = server.server_address[1]
            base_url = f"http://127.0.0.1:{port}"
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                self._http_json(
                    base_url,
                    "POST",
                    "/api/v1/timetables",
                    {"bureau_id": "BJ-RS", "rulebook_version": "TT-RS-V1", "allowed_station_prefixes": ["BJ"]},
                )
                self._http_json(
                    base_url,
                    "POST",
                    "/api/v1/wires",
                    {"wire_id": "wire-rs", "bureau_id": "BJ-RS"},
                )
                full = (
                    "ZCZC 0001\r\n"
                    "CMD: BJ-RS-01\r\n"
                    "RULE: TT-RS-V1\r\n"
                    "LINE: 京沪高铁\\/北京南站\r\n"
                    "TRACK: BJN/G01\r\n"
                    "WINDOW: 2026-11-19 02:00..2026-11-19 03:00\r\n"
                    "TEXT: 接触网检修\r\n"
                    "NNNN\r\n"
                ).encode("utf-8")
                self._http_json(
                    base_url,
                    "POST",
                    "/api/v1/wires/wire-rs/chunks",
                    {"chunk_b64": base64.b64encode(full[:20]).decode("ascii")},
                )
                status, resume = self._http_json(
                    base_url,
                    "POST",
                    "/api/v1/wires/wire-rs/resume",
                    {"bureau_id": "BJ-RS"},
                )
                self.assertEqual(status, 200)
                self.assertTrue(resume["resumed_from_checkpoint"])
                self.assertEqual(resume["checkpoint"]["half_frame_length"], 20)

                status, done = self._http_json(
                    base_url,
                    "POST",
                    "/api/v1/wires/wire-rs/chunks",
                    {
                        "chunk_b64": base64.b64encode(full).decode("ascii"),
                        "stream_offset": resume["checkpoint"]["frame_start_offset"],
                    },
                )
                self.assertEqual(status, 200)
                self.assertEqual(
                    [o["cmd_no"] for o in done["committed_orders"]], ["BJ-RS-01"]
                )
                self.assertEqual(done["quarantined"], [])
            finally:
                server.shutdown()
                server.server_close()
                server.engine.close()

    def test_cli_demo_outputs_valid_json(self) -> None:
        buf = io.StringIO()
        orig = cli_main.__globals__["sys"].stdout
        cli_main.__globals__["sys"].stdout = buf
        try:
            rc = cli_main(["demo"])
        finally:
            cli_main.__globals__["sys"].stdout = orig
        self.assertEqual(rc, 0)
        parsed = json.loads(buf.getvalue())
        self.assertEqual(parsed["committed_order_count"], 3)
        self.assertGreaterEqual(parsed["quarantined_count"], 4)

    def test_cli_bench_outputs_bounded_metrics(self) -> None:
        buf = io.StringIO()
        orig = cli_main.__globals__["sys"].stdout
        cli_main.__globals__["sys"].stdout = buf
        try:
            rc = cli_main(["bench", "--items", "80", "--chunk-size", "128"])
        finally:
            cli_main.__globals__["sys"].stdout = orig
        self.assertEqual(rc, 0)
        parsed = json.loads(buf.getvalue())
        self.assertEqual(parsed["committed_orders"], 80)
        self.assertTrue(parsed["bounded_memory_ok"])
        self.assertGreater(parsed["items_per_sec"], 0.0)

    def test_cli_fuzz_passes_all_invariants(self) -> None:
        buf = io.StringIO()
        orig = cli_main.__globals__["sys"].stdout
        cli_main.__globals__["sys"].stdout = buf
        try:
            rc = cli_main(["fuzz", "--rounds", "4", "--seed", "77"])
        finally:
            cli_main.__globals__["sys"].stdout = orig
        self.assertEqual(rc, 0)
        parsed = json.loads(buf.getvalue())
        self.assertTrue(parsed["all_invariants_passed"])
        self.assertTrue(parsed["split_equivalence_passed"])
        self.assertEqual(parsed["valid_orders_recovered"], 4)


if __name__ == "__main__":
    unittest.main()
