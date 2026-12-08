"""End-to-end replay, restart, and rulebook-pinning tests for RailDispatchEngine."""

from __future__ import annotations

import gc
from pathlib import Path
import tempfile
import tracemalloc
import unittest

from rail_dispatch_wire.dispatcher import RailDispatchEngine


def _frame(seq: int, cmd: str, track_no: int, start_hour: int, version: str = "TT-V1") -> bytes:
    return (
        f"ZCZC {seq:04d}\r\n"
        f"CMD: {cmd}\r\n"
        f"RULE: {version}\r\n"
        "LINE: 京沪高铁\\/北京南站\r\n"
        f"TRACK: BJN/G{track_no:02d}\r\n"
        f"WINDOW: 2026-11-18 {start_hour:02d}:00..2026-11-18 {start_hour + 1:02d}:30\r\n"
        "TEXT: 封锁作业\r\n"
        "NNNN\r\n"
    ).encode("utf-8")


class TestEngineReplayRestart(unittest.TestCase):
    """Validates exact-once ledgers across reconnects and process restarts."""

    def _engine(self, tmp: Path) -> RailDispatchEngine:
        eng = RailDispatchEngine(data_dir=tmp)
        eng.register_timetable("BJ", "TT-V1", ["BJ"])
        return eng

    def test_resend_of_processed_bytes_never_duplicates_ledgers(self) -> None:
        with tempfile.TemporaryDirectory(prefix="rail_replay_e2e_") as tmp:
            eng = self._engine(Path(tmp))
            try:
                eng.open_wire("w", "BJ")
                stream = _frame(1, "BJ-A", 1, 1) + _frame(2, "BJ-B", 2, 3)
                eng.ingest_chunk("w", stream, stream_offset=0)
                orders_before = len(eng.store.list_orders(wire_id="w"))
                quarantine_before = len(eng.store.list_quarantines(wire_id="w"))

                for _ in range(25):
                    result = eng.ingest_chunk("w", stream, stream_offset=0)
                    self.assertEqual(result["new_bytes_processed"], 0)
                    self.assertEqual(result["committed_orders"], [])

                self.assertEqual(len(eng.store.list_orders(wire_id="w")), orders_before)
                self.assertEqual(
                    len(eng.store.list_quarantines(wire_id="w")), quarantine_before
                )
            finally:
                eng.close()

    def test_restart_rebuilds_half_frame_and_keeps_first_blocking_order(self) -> None:
        with tempfile.TemporaryDirectory(prefix="rail_restart_") as tmp:
            f1 = _frame(1, "BJ-FIRST", 1, 1)
            f2 = _frame(2, "BJ-SECOND", 2, 3)
            f3 = _frame(3, "BJ-THIRD", 3, 5)
            cut = 13

            eng = self._engine(Path(tmp))
            try:
                eng.open_wire("w", "BJ")
                eng.ingest_chunk("w", f1 + f2, stream_offset=0)
                eng.ingest_chunk("w", f3[:cut], stream_offset=len(f1) + len(f2))
            finally:
                eng.close()

            eng2 = RailDispatchEngine(data_dir=Path(tmp))
            try:
                info = eng2.open_wire("w", "BJ")
                self.assertTrue(info["resumed_from_checkpoint"])
                cp = info["checkpoint"]
                self.assertEqual(cp["half_frame_length"], cut)
                # Upstream resends the whole frame from the open frame's start boundary.
                result = eng2.ingest_chunk("w", f3, stream_offset=cp["frame_start_offset"])
                self.assertEqual(len(result["committed_orders"]), 1)

                cmds = [o.cmd_no for o in eng2.store.list_orders(wire_id="w")]
                self.assertEqual(cmds, ["BJ-FIRST", "BJ-SECOND", "BJ-THIRD"])
                # The first blocking order survived the restart with its payload intact.
                first = eng2.store.list_orders(wire_id="w")[0]
                self.assertEqual(first.cmd_no, "BJ-FIRST")
                self.assertEqual(first.track_id, "G01")
                self.assertEqual(len(eng2.store.list_quarantines(wire_id="w")), 0)
            finally:
                eng2.close()

    def test_overlapping_resend_splits_precisely_at_breakpoint(self) -> None:
        with tempfile.TemporaryDirectory(prefix="rail_overlap_") as tmp:
            f1 = _frame(1, "BJ-1", 1, 1)
            f2 = _frame(2, "BJ-2", 2, 3)
            f3 = _frame(3, "BJ-3", 3, 5)
            eng = self._engine(Path(tmp))
            try:
                eng.open_wire("w", "BJ")
                eng.ingest_chunk("w", f1 + f2[:20], stream_offset=0)
                # Reconnect: resend full f2 from the safe frame boundary.
                result = eng.ingest_chunk("w", f2, stream_offset=len(f1))
                self.assertEqual(result["replayed_bytes_suppressed"], 20)
                self.assertEqual(result["new_bytes_processed"], len(f2) - 20)
                eng.ingest_chunk("w", f3, stream_offset=len(f1) + len(f2))
                cmds = [o.cmd_no for o in eng.store.list_orders(wire_id="w")]
                self.assertEqual(cmds, ["BJ-1", "BJ-2", "BJ-3"])
                self.assertEqual(len(eng.store.list_quarantines(wire_id="w")), 0)
            finally:
                eng.close()

    def test_old_version_half_frame_stays_stale_after_switch_and_restart(self) -> None:
        with tempfile.TemporaryDirectory(prefix="rail_stale_") as tmp:
            half = (
                "ZCZC 0007\r\n"
                "CMD: BJ-STALE-HALF\r\n"
                "RULE: TT-V1\r\n"
                "LINE: x\r\n"
                "TRACK: BJN/G07\r\n"
                "WINDOW: 2026-11-18 07:00..2026-11-18 08:30\r\n"
                "TEXT: t\r\n"
            ).encode("utf-8")
            eng = self._engine(Path(tmp))
            try:
                eng.open_wire("w", "BJ")
                eng.ingest_chunk("w", half, stream_offset=0)
                eng.switch_timetable("BJ", "TT-V2", expected_revision=1)
            finally:
                eng.close()

            eng2 = RailDispatchEngine(data_dir=Path(tmp))
            try:
                info = eng2.open_wire("w", "BJ")
                self.assertEqual(eng2.get_timetable("BJ").rulebook_version, "TT-V2")
                eng2.ingest_chunk(
                    "w",
                    half + b"NNNN\r\n",
                    stream_offset=info["checkpoint"]["frame_start_offset"],
                )
                codes = [q["error_code"] for q in eng2.store.list_quarantines(wire_id="w")]
                self.assertIn("ERR_STALE_RULEBOOK_VERSION", codes)
                self.assertEqual(eng2.store.list_orders(wire_id="w"), [])
                # Exactly one logical stale ledger entry despite two processing stages.
                self.assertEqual(codes.count("ERR_STALE_RULEBOOK_VERSION"), 1)
            finally:
                eng2.close()

    def test_eof_truncation_rolls_back_and_reconnect_resends_cleanly(self) -> None:
        with tempfile.TemporaryDirectory(prefix="rail_eof_") as tmp:
            full = (
                "ZCZC 0001\r\n"
                "CMD: BJ-EOF-1\r\n"
                "RULE: TT-V1\r\n"
                "LINE: x\r\n"
                "TRACK: BJN/G01\r\n"
                "WINDOW: 2026-11-18 01:00..2026-11-18 02:30\r\n"
                "TEXT: t\r\n"
                "NNNN\r\n"
            ).encode("utf-8")
            eng = self._engine(Path(tmp))
            try:
                eng.open_wire("w", "BJ")
                result = eng.ingest_chunk("w", full[:25], stream_offset=0, is_eof=True)
                self.assertEqual(
                    [q["error_code"] for q in result["quarantined"]],
                    ["ERR_TRUNCATED_FRAME"],
                )
                view = eng.replay.live_view("w")
                self.assertEqual(view.durable_offset, 0)
                self.assertFalse(view.has_half_frame)

                # Reconnect re-arms the closed intake queue and re-anchors the checkpoint.
                eng.resume_wire("w", "BJ")
                eng.ingest_chunk("w", full, stream_offset=0)
                self.assertEqual(
                    [o.cmd_no for o in eng.store.list_orders(wire_id="w")],
                    ["BJ-EOF-1"],
                )
                codes = [q["error_code"] for q in eng.store.list_quarantines(wire_id="w")]
                self.assertEqual(codes.count("ERR_TRUNCATED_FRAME"), 1)
            finally:
                eng.close()

    def test_strict_monotonic_sequence_enforcement_survives_restart(self) -> None:
        with tempfile.TemporaryDirectory(prefix="rail_seq_") as tmp:
            eng = self._engine(Path(tmp))
            try:
                eng.open_wire("w", "BJ", strict_monotonic_seq=True)
                eng.ingest_chunk("w", _frame(5, "BJ-5", 5, 1), stream_offset=0)
            finally:
                eng.close()

            eng2 = RailDispatchEngine(data_dir=Path(tmp))
            try:
                info = eng2.open_wire("w", "BJ", strict_monotonic_seq=True)
                self.assertEqual(info["checkpoint"]["last_seq"], 5)
                eng2.ingest_chunk("w", _frame(3, "BJ-3", 3, 3), stream_offset=1000)
                codes = [q["error_code"] for q in eng2.store.list_quarantines(wire_id="w")]
                self.assertIn("ERR_SEQ_REGRESSION", codes)
            finally:
                eng2.close()

    def test_faulted_then_valid_frame_in_one_chunk_keeps_exact_counters(self) -> None:
        with tempfile.TemporaryDirectory(prefix="rail_mixed_") as tmp:
            eng = self._engine(Path(tmp))
            try:
                eng.open_wire("w", "BJ")
                data = (
                    "ZCZC 0001\r\nCMD: BJ-HALF\r\nRULE: TT-V1\r\nLINE: broken\r\n"
                    "ZCZC 0002\r\nCMD: BJ-GOOD\r\nRULE: TT-V1\r\nLINE: x\r\nTRACK: BJN/G02\r\n"
                    "WINDOW: 2026-11-18 02:00..2026-11-18 03:00\r\nTEXT: t\r\nNNNN\r\n"
                ).encode("utf-8")
                result = eng.ingest_chunk("w", data, stream_offset=0)
                self.assertEqual(
                    [o["cmd_no"] for o in result["committed_orders"]], ["BJ-GOOD"]
                )
                self.assertEqual(
                    [q["error_code"] for q in result["quarantined"]],
                    ["ERR_MISSING_TERMINATOR"],
                )
                summary = eng.replay.state_summary("w")
                self.assertEqual(summary["frames_completed"], 1)
                self.assertEqual(summary["frames_faulted"], 1)
                self.assertFalse(summary["frame_open"])
                # Replaying the same span adds no new ledger rows.
                again = eng.ingest_chunk("w", data, stream_offset=0)
                self.assertEqual(again["new_bytes_processed"], 0)
                self.assertEqual(len(eng.store.list_quarantines(wire_id="w")), 1)
            finally:
                eng.close()

    def test_peak_memory_does_not_grow_with_replay_count(self) -> None:
        with tempfile.TemporaryDirectory(prefix="rail_mem_") as tmp:
            eng = self._engine(Path(tmp))
            try:
                eng.open_wire("w", "BJ")
                stream = b"".join(
                    _frame(i + 1, f"BJ-{i:03d}", (i % 12) + 1, (i % 8) + 1) for i in range(20)
                )
                eng.ingest_chunk("w", stream, stream_offset=0)
                gc.collect()
                tracemalloc.start()
                snap_before = tracemalloc.take_snapshot()
                for _ in range(40):
                    eng.ingest_chunk("w", stream, stream_offset=0)
                gc.collect()
                snap_after = tracemalloc.take_snapshot()
                _, peak = tracemalloc.get_traced_memory()
                tracemalloc.stop()

                def project_bytes(snap: object) -> int:
                    total = 0
                    for stat in snap.statistics("filename"):  # type: ignore[attr-defined]
                        filename = stat.traceback[0].filename if stat.traceback else ""
                        if "rail_dispatch_wire" in filename:
                            total += int(stat.size)
                    return total

                delta = project_bytes(snap_after) - project_bytes(snap_before)
                self.assertLess(delta, 100_000)
                self.assertLess(peak, 8 * 1024 * 1024)
                self.assertEqual(len(eng.store.list_orders(wire_id="w")), 20)
            finally:
                eng.close()


if __name__ == "__main__":
    unittest.main()
