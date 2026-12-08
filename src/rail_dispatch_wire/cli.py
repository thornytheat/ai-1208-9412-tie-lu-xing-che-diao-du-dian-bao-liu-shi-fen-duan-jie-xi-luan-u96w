"""Command-line interface for rail_dispatch_wire (demo, bench, fuzz, serve)."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
import tempfile

from .dispatcher import RailDispatchEngine
from .server import create_http_server
from .wire_fuzzer import SplitStrategy, WireFuzzerService, split_wire_bytes


def run_demo_workflow() -> dict[str, object]:
    """Execute end-to-end streaming dispatch telegraph workflow with faults and timetable switch."""
    with tempfile.TemporaryDirectory(prefix="rail_demo_") as tmp_dir:
        engine = RailDispatchEngine(data_dir=Path(tmp_dir))
        try:
            tb = engine.register_timetable(
                "BJ-BUREAU",
                "TT-2026Q4-V1",
                ["BJ", "ZZ", "SY"],
                min_window_minutes=10,
                max_window_minutes=240,
            )
            engine.open_wire("wire-bj-01", "BJ-BUREAU")

            # Construct realistic multi-frame dispatch stream with BOM, split CJK, garbled half-frame,
            # overlapping track conflict, and clean resync to the next ZCZC frame.
            stream = (
                b"\xef\xbb\xbf"
                b"\xff\xfeSTRAY-LINE-NOISE\r\n"
                + (
                    "ZCZC 0001\r\n"
                    "CMD: BJ-2026-1001\r\n"
                    "RULE: TT-2026Q4-V1\r\n"
                    "LINE: 京沪高铁\\/北京南站-廊坊站\r\n"
                    "TRACK: BJN/G04\r\n"
                    "WINDOW: 2026-11-18 01:00..2026-11-18 02:30\r\n"
                    "TEXT: 封锁北京南站G04股道\\/接触网检修\\\\确认停电\r\n"
                    "行车值班员复核完成\r\n"
                    "NNNN\r\n"
                    # Half-frame missing NNNN interrupted directly by ZCZC 0003:
                    "ZCZC 0002\r\n"
                    "CMD: BJ-2026-1002\r\n"
                    "RULE: TT-2026Q4-V1\r\n"
                    "LINE: 线路中断半包\r\n"
                    # Resynced valid frame on another track:
                    "ZCZC 0003\n"
                    "CMD: BJ-2026-1003\n"
                    "RULE: TT-2026Q4-V1\n"
                    "LINE: 京广高铁\\/郑州东站-许昌东站\n"
                    "TRACK: ZZD/UP2\n"
                    "WINDOW: 2026-11-18 03:00..2026-11-18 04:00\n"
                    "TEXT: 郑州东站上行2道道岔维护\n"
                    "NNNN\n"
                    # Conflicting track occupation overlapping BJ-2026-1001:
                    "ZCZC 0004\r\n"
                    "CMD: BJ-2026-1004\r\n"
                    "RULE: TT-2026Q4-V1\r\n"
                    "LINE: 京沪高铁\\/北京南站-廊坊站\r\n"
                    "TRACK: BJN/G04\r\n"
                    "WINDOW: 2026-11-18 01:45..2026-11-18 03:00\r\n"
                    "TEXT: 冲突股道占用申请\r\n"
                    "NNNN\r\n"
                ).encode("utf-8")
            )

            # Feed in tiny 7-byte chunks to split CJK bytes, CRLF, and ZCZC/NNNN delimiters.
            for chunk in split_wire_bytes(stream, SplitStrategy.RANDOM_CUT, seed=13, max_chunk=7):
                engine.ingest_chunk("wire-bj-01", chunk)

            # Switch bureau timetable rulebook version (cross-module state propagation).
            current_rev = engine.get_timetable("BJ-BUREAU").revision
            switch_res = engine.switch_timetable(
                "BJ-BUREAU",
                "TT-2026Q4-V2",
                expected_revision=current_rev,
                recall_active_orders=False,
                reason="winter_diagram_cutover",
            )

            # Send a stale V1 command (must be quarantined) followed by a valid V2 command.
            post_switch = (
                "ZCZC 0005\r\n"
                "CMD: BJ-2026-1005\r\n"
                "RULE: TT-2026Q4-V1\r\n"
                "LINE: 京哈线\\/沈阳北站-铁岭西站\r\n"
                "TRACK: SYB/DN1\r\n"
                "WINDOW: 2026-11-18 05:00..2026-11-18 06:00\r\n"
                "TEXT: 过期运行图调度命令\r\n"
                "NNNN\r\n"
                "ZCZC 0006\r\n"
                "CMD: BJ-2026-1006\r\n"
                "RULE: TT-2026Q4-V2\r\n"
                "LINE: 京哈线\\/沈阳北站-铁岭西站\r\n"
                "TRACK: SYB/DN1\r\n"
                "WINDOW: 2026-11-18 05:00..2026-11-18 06:00\r\n"
                "TEXT: 新运行图沈阳北站下行1道封锁\r\n"
                "NNNN\r\n"
            ).encode("utf-8")
            for chunk in split_wire_bytes(post_switch, SplitStrategy.RANDOM_CUT, seed=29, max_chunk=5):
                engine.ingest_chunk("wire-bj-01", chunk)
            engine.finish_wire("wire-bj-01")

            snapshot = engine.wire_orders_snapshot("wire-bj-01")
            return {
                "scenario": "rail_dispatch_wire_demo",
                "initial_rulebook": tb.rulebook_version,
                "timetable_switch": switch_res,
                "committed_order_count": len(snapshot["orders"]),
                "quarantined_count": len(snapshot["quarantined"]),
                "orders": snapshot["orders"],
                "quarantined": snapshot["quarantined"],
                "spool_summary": snapshot["spool_summary"],
            }
        finally:
            engine.close()


def run_replay_demo() -> dict[str, object]:
    """Exercise reconnect resend, restart half-frame recovery, and bounded memory."""
    import tracemalloc

    def frame(seq: int, cmd: str, track_no: int, hour: int, version: str = "TT-RP-V1") -> bytes:
        return (
            f"ZCZC {seq:04d}\r\nCMD: {cmd}\r\nRULE: {version}\r\n"
            "LINE: 京沪高铁\\/北京南站\r\n"
            f"TRACK: BJN/G{track_no:02d}\r\n"
            f"WINDOW: 2026-12-18 {hour:02d}:00..2026-12-18 {hour + 1:02d}:30\r\n"
            "TEXT: 封锁作业\r\nNNNN\r\n"
        ).encode("utf-8")

    with tempfile.TemporaryDirectory(prefix="rail_replay_cli_") as tmp_dir:
        f1 = frame(1, "RP-CMD-1", 1, 1)
        f2 = frame(2, "RP-CMD-2", 2, 3)
        f3 = frame(3, "RP-CMD-3", 3, 5)
        engine = RailDispatchEngine(data_dir=Path(tmp_dir))
        try:
            engine.register_timetable("RP", "TT-RP-V1", ["BJ"])
            engine.open_wire("wire-rp", "RP")
            stream = f1 + f2
            engine.ingest_chunk("wire-rp", stream, stream_offset=0)
            # Repeated full resends of the already-acked span must add no ledger rows.
            tracemalloc.start()
            for _ in range(30):
                suppressed = engine.ingest_chunk("wire-rp", stream, stream_offset=0)
                assert suppressed["new_bytes_processed"] == 0
            _, replay_peak = tracemalloc.get_traced_memory()
            tracemalloc.stop()
            # Breakpoint inside frame 3, then simulate a process restart.
            engine.ingest_chunk("wire-rp", f3[:13], stream_offset=len(stream))
            half_len = engine.replay.live_view("wire-rp").half_frame_prefix
        finally:
            engine.close()

        restarted = RailDispatchEngine(data_dir=Path(tmp_dir))
        try:
            info = restarted.open_wire("wire-rp", "RP")
            cp = info["checkpoint"]
            result = restarted.ingest_chunk(
                "wire-rp", f3, stream_offset=cp["frame_start_offset"]
            )
            snapshot = restarted.wire_orders_snapshot("wire-rp")
            return {
                "scenario": "reconnect_restart_exactly_once",
                "resumed_from_checkpoint": info["resumed_from_checkpoint"],
                "recovered_half_frame_bytes": len(half_len),
                "stitched_commit": [o["cmd_no"] for o in result["committed_orders"]],
                "command_book": [o["cmd_no"] for o in snapshot["orders"]],
                "quarantine_ledger_size": len(snapshot["quarantined"]),
                "replay_peak_memory_bytes": replay_peak,
                "bounded_memory_ok": replay_peak < 8 * 1024 * 1024,
                "checkpoint": snapshot["replay"],
            }
        finally:
            restarted.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="rail-dispatch-wire",
        description="Streaming railway dispatch telegraph parser and half-frame quarantine engine.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("demo", help="Run realistic streaming dispatch demo and output JSON.")

    sub.add_parser(
        "replay",
        help="Demo reconnect resend, restart half-frame recovery, and bounded memory.",
    )

    bench = sub.add_parser("bench", help="Benchmark throughput, P95 latency, and tracemalloc peak memory.")
    bench.add_argument("--items", type=int, default=1500, help="Number of dispatch frames to stream.")
    bench.add_argument("--chunk-size", type=int, default=256, help="Raw chunk size in bytes.")

    fuzz = sub.add_parser("fuzz", help="Run adversarial garbled-wire and 1-byte split equivalence fuzzing.")
    fuzz.add_argument("--rounds", type=int, default=8, help="Adversarial fault-injection rounds.")
    fuzz.add_argument("--seed", type=int, default=2026, help="Deterministic RNG seed.")

    serve = sub.add_parser("serve", help="Start HTTP API server on specified host and port.")
    serve.add_argument("--host", default="0.0.0.0", help="Bind host address.")
    serve.add_argument("--port", type=int, default=8000, help="Bind port number.")
    serve.add_argument("--data-dir", default=None, help="Writable directory for SQLite WAL database.")

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "demo":
        payload = run_demo_workflow()
        print(json.dumps(payload, ensure_ascii=False, indent=2))
        return 0

    if args.command == "replay":
        payload = run_replay_demo()
        print(json.dumps(payload, ensure_ascii=False, indent=2))
        return 0 if payload["bounded_memory_ok"] else 1

    if args.command == "bench":
        fuzzer = WireFuzzerService()
        report = fuzzer.run_benchmark(items=args.items, chunk_size=args.chunk_size)
        print(json.dumps(report.to_dict(), ensure_ascii=False, indent=2))
        return 0 if report.bounded_memory_ok and report.committed_orders == args.items else 1

    if args.command == "fuzz":
        fuzzer = WireFuzzerService()
        report = fuzzer.run_adversarial_fuzz(rounds=args.rounds, seed=args.seed)
        print(json.dumps(report.to_dict(), ensure_ascii=False, indent=2))
        return 0 if report.all_invariants_passed else 1

    if args.command == "serve":
        server = create_http_server(host=args.host, port=args.port, data_dir=args.data_dir)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            server.server_close()
            server.engine.close()
        return 0

    return 2


if __name__ == "__main__":
    sys.exit(main())
