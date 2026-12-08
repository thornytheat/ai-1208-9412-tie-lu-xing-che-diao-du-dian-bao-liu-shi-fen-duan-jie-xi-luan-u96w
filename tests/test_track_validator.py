"""Unit tests for track_validator early-emit arbitration and track-block validation."""

from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from rail_dispatch_wire.bureau_log import BureauLogStore
from rail_dispatch_wire.order_wire_fsm import ParsedDispatchFrame
from rail_dispatch_wire.track_validator import (
    TrackOrderValidator,
    ValidationAction,
    ValidationErrorCode,
)


class TestTrackValidator(unittest.TestCase):
    """Covers preview holding, track/window validation, conflict blocking, and stale eviction."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="rail_val_")
        self.store = BureauLogStore(Path(self._tmp.name) / "bureau.sqlite3")
        self.store.register_timetable(
            "BJ",
            "TT-V1",
            ["BJ", "ZZ"],
            min_window_minutes=15,
            max_window_minutes=180,
        )
        self.validator = TrackOrderValidator(self.store)

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def _frame(
        self,
        *,
        cmd_no: str = "BJ-2026-01",
        rulebook_version: str = "TT-V1",
        track_raw: str = "BJN/G04",
        window_raw: str = "2026-11-18 01:00..2026-11-18 02:00",
        complete: bool = True,
        seq_no: int = 1,
    ) -> ParsedDispatchFrame:
        return ParsedDispatchFrame(
            wire_id="wire-1",
            bureau_id="BJ",
            seq_no=seq_no,
            cmd_no=cmd_no,
            rulebook_version=rulebook_version,
            line_name="京沪高铁/北京南站",
            track_raw=track_raw,
            window_raw=window_raw,
            text_body="封锁股道检修",
            byte_start=0,
            byte_end=128,
            repaired_chars=0,
            total_chars=100,
            complete=complete,
        )

    def test_preview_is_held_and_never_committed_before_nnnn(self) -> None:
        preview = self._frame(cmd_no="BJ-HOLD-1", complete=False)
        out = self.validator.arbitrate_preview(preview)
        self.assertEqual(out.action, ValidationAction.HOLD_PREVIEW)
        self.assertIsNone(out.committed_order)
        self.assertEqual(len(self.store.list_orders()), 0)
        self.assertEqual(len(self.validator.pending_previews("wire-1")), 1)

        # Attempting to force-commit an incomplete frame is explicitly blocked.
        blocked = self.validator.validate_and_commit(preview)
        self.assertEqual(blocked.action, ValidationAction.QUARANTINE)
        self.assertEqual(blocked.error_code, ValidationErrorCode.ERR_EARLY_EMIT_BLOCKED)
        self.assertEqual(len(self.store.list_orders()), 0)

    def test_complete_frame_commits_and_clears_pending_preview(self) -> None:
        self.validator.arbitrate_preview(self._frame(cmd_no="BJ-OK-1", complete=False))
        res = self.validator.validate_and_commit(self._frame(cmd_no="BJ-OK-1", complete=True))
        self.assertEqual(res.action, ValidationAction.COMMIT_EMIT)
        self.assertIsNotNone(res.committed_order)
        self.assertEqual(res.committed_order.track_key, "BJN/G04")
        self.assertEqual(len(self.validator.pending_previews("wire-1")), 0)

    def test_overlapping_track_occupation_quarantined_with_conflicting_cmd(self) -> None:
        r1 = self.validator.validate_and_commit(
            self._frame(cmd_no="BJ-SLOT-1", window_raw="2026-11-18 01:00..2026-11-18 02:00")
        )
        self.assertEqual(r1.action, ValidationAction.COMMIT_EMIT)

        r2 = self.validator.validate_and_commit(
            self._frame(cmd_no="BJ-SLOT-2", window_raw="2026-11-18 01:30..2026-11-18 02:30", seq_no=2)
        )
        self.assertEqual(r2.action, ValidationAction.QUARANTINE)
        self.assertEqual(r2.error_code, ValidationErrorCode.ERR_TRACK_CONFLICT)
        self.assertEqual(r2.conflicting_cmd, "BJ-SLOT-1")

        # Adjacent non-overlapping interval [02:00..03:00] succeeds cleanly.
        r3 = self.validator.validate_and_commit(
            self._frame(cmd_no="BJ-SLOT-3", window_raw="2026-11-18 02:00..2026-11-18 03:00", seq_no=3)
        )
        self.assertEqual(r3.action, ValidationAction.COMMIT_EMIT)

    def test_unauthorized_station_prefix_and_bad_track_syntax_rejected(self) -> None:
        r_bad_prefix = self.validator.validate_and_commit(self._frame(cmd_no="BJ-BAD-1", track_raw="SHH/G01"))
        self.assertEqual(r_bad_prefix.action, ValidationAction.QUARANTINE)
        self.assertEqual(r_bad_prefix.error_code, ValidationErrorCode.ERR_INVALID_TRACK_CODE)

        r_no_slash = self.validator.validate_and_commit(self._frame(cmd_no="BJ-BAD-2", track_raw="BJNG01"))
        self.assertEqual(r_no_slash.action, ValidationAction.QUARANTINE)
        self.assertEqual(r_no_slash.error_code, ValidationErrorCode.ERR_INVALID_TRACK_CODE)

    def test_window_duration_and_order_invariants_enforced(self) -> None:
        # End before start
        r1 = self.validator.validate_and_commit(
            self._frame(cmd_no="BJ-WIN-1", window_raw="2026-11-18 03:00..2026-11-18 02:00")
        )
        self.assertEqual(r1.error_code, ValidationErrorCode.ERR_INVALID_WINDOW)

        # Too short (< 15m)
        r2 = self.validator.validate_and_commit(
            self._frame(cmd_no="BJ-WIN-2", window_raw="2026-11-18 03:00..2026-11-18 03:10")
        )
        self.assertEqual(r2.error_code, ValidationErrorCode.ERR_INVALID_WINDOW)

        # Too long (> 180m)
        r3 = self.validator.validate_and_commit(
            self._frame(cmd_no="BJ-WIN-3", window_raw="2026-11-18 03:00..2026-11-18 09:00")
        )
        self.assertEqual(r3.error_code, ValidationErrorCode.ERR_INVALID_WINDOW)

    def test_stale_rulebook_rejected_and_previews_invalidated_on_switch(self) -> None:
        self.validator.arbitrate_preview(self._frame(cmd_no="BJ-PRE-V1", rulebook_version="TT-V1", complete=False))
        self.store.switch_timetable("BJ", "TT-V2", expected_revision=1)
        evicted = self.validator.invalidate_previews_for_version("BJ", "TT-V2")
        self.assertEqual([e.cmd_no for e in evicted], ["BJ-PRE-V1"])

        stale = self.validator.validate_and_commit(self._frame(cmd_no="BJ-OLD-1", rulebook_version="TT-V1"))
        self.assertEqual(stale.action, ValidationAction.QUARANTINE)
        self.assertEqual(stale.error_code, ValidationErrorCode.ERR_STALE_RULEBOOK_VERSION)


if __name__ == "__main__":
    unittest.main()
