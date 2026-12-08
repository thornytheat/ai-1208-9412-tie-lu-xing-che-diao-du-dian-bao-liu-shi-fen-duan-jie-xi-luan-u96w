"""Unit tests for durable replay checkpoints and resend-boundary arbitration."""

from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from rail_dispatch_wire.bureau_log import BureauLogStore
from rail_dispatch_wire.replay_journal import ReplayCoordinator, ReplayDisposition


class TestReplayCoordinator(unittest.TestCase):
    """Covers boundary classification, half-frame ledger, and durable persistence."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="rail_replay_")
        self.store = BureauLogStore(Path(self._tmp.name) / "bureau.sqlite3")
        self.coord = ReplayCoordinator(self.store)
        self.coord.attach_wire("w1", "BJ")

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def test_classify_marks_fully_acked_span_as_duplicate(self) -> None:
        self.coord.advance_consumed("w1", 100)
        boundary = self.coord.classify("w1", 0, b"x" * 100)
        self.assertEqual(boundary.disposition, ReplayDisposition.REPLAY_DUPLICATE)
        self.assertEqual(boundary.replay_length, 100)
        self.assertEqual(boundary.new_length, 0)

    def test_classify_splits_partial_overlap_at_durable_boundary(self) -> None:
        self.coord.advance_consumed("w1", 100)
        boundary = self.coord.classify("w1", 80, b"y" * 40)  # 80..120
        self.assertEqual(boundary.replay_length, 20)
        self.assertEqual(boundary.new_length, 20)
        self.assertEqual(boundary.new_offset, 100)

    def test_open_half_frame_resumes_after_consumed_prefix(self) -> None:
        self.coord.begin_frame("w1", 100, seq_no=1, rulebook_version="TT-V1")
        self.coord.append_half("w1", b"ZCZC 0001\r\nCM")
        self.coord.advance_consumed("w1", 113)  # frame start 100 + 13 prefix bytes
        # A resend starting at the frame start must suppress the 13 already-consumed bytes.
        boundary = self.coord.classify("w1", 100, b"z" * 60)
        self.assertEqual(boundary.disposition, ReplayDisposition.REPLAY_HALF_FRAME)
        self.assertEqual(boundary.replay_length, 13)
        self.assertEqual(boundary.new_length, 47)

    def test_checkpoint_round_trip_holds_half_frame_prefix(self) -> None:
        self.coord.begin_frame("w1", 200, seq_no=7, rulebook_version="TT-V1")
        self.coord.append_half("w1", b"ZCZC 0007\r\n")
        self.coord.advance_consumed("w1", 211)
        self.assertTrue(self.coord.persist("w1"))

        reloaded = ReplayCoordinator(self.store)
        cp = reloaded.attach_wire("w1", "BJ")
        assert cp is not None
        self.assertEqual(cp.frame_start_offset, 200)
        self.assertEqual(cp.half_frame_prefix, b"ZCZC 0007\r\n")
        self.assertEqual(cp.in_flight_rulebook_version, "TT-V1")
        self.assertEqual(cp.in_flight_seq, 7)

    def test_persist_is_skipped_when_state_unchanged(self) -> None:
        self.coord.advance_consumed("w1", 50)
        self.assertTrue(self.coord.persist("w1"))
        self.assertFalse(self.coord.persist("w1"))  # identical signature -> no SQL write

    def test_finalize_promotes_durable_to_frame_boundary_not_chunk_end(self) -> None:
        # Frame 1 fully closes at 119 while frame 2 already opened inside the same chunk.
        self.coord.begin_frame("w1", 0, seq_no=1, rulebook_version="TT-V1")
        self.coord.append_half("w1", b"f1")
        self.coord.begin_frame("w1", 119, seq_no=2, rulebook_version="TT-V1")
        self.coord.reset_half("w1")
        self.coord.append_half("w1", b"f2-head")
        self.coord.advance_consumed("w1", 139)
        self.coord.finalize_frame(
            "w1",
            completed=True,
            frame_end_offset=117,
            frame_start_offset=0,
            last_seq=1,
        )
        view = self.coord.live_view("w1")
        self.assertEqual(view.durable_offset, 119)  # next frame start == frame-1 boundary
        self.assertTrue(view.has_half_frame)
        self.assertEqual(view.frame_start_offset, 119)


if __name__ == "__main__":
    unittest.main()
