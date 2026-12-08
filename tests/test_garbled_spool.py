"""Unit tests for garbled_spool quarantine isolation and ZCZC resynchronization."""

from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from rail_dispatch_wire.bureau_log import BureauLogStore
from rail_dispatch_wire.encoding_repair import RepairIssue, RepairReason
from rail_dispatch_wire.garbled_spool import GarbledSpoolService, QuarantineSource
from rail_dispatch_wire.order_wire_fsm import FrameFault, FsmErrorCode
from rail_dispatch_wire.track_validator import (
    PreviewAdvisory,
    ValidationAction,
    ValidationErrorCode,
    ValidationOutcome,
)


class TestGarbledSpool(unittest.TestCase):
    """Covers half-frame quarantine, encoding burst isolation, resync anchor scanning, and switch eviction."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="rail_spool_")
        self.store = BureauLogStore(Path(self._tmp.name) / "bureau.sqlite3")
        self.spool = GarbledSpoolService(self.store, max_memory_records=64)

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def test_isolate_fsm_fault_persists_and_increments_resync(self) -> None:
        fault = FrameFault(
            wire_id="wire-1",
            bureau_id="BJ",
            error_code=FsmErrorCode.ERR_MISSING_TERMINATOR,
            reason="new ZCZC arrived before NNNN",
            byte_start=12,
            byte_end=84,
            rulebook_version="TT-V1",
            seq_no=2,
            cmd_no="BJ-HALF",
            raw_preview="ZCZC 0002 | CMD: BJ-HALF",
        )
        rec = self.spool.isolate_fsm_fault(fault)
        self.assertEqual(rec.source, QuarantineSource.FSM_PROTOCOL)
        self.assertEqual(rec.resync_target, "NEXT_ZCZC")
        self.assertEqual(len(self.store.list_quarantines(wire_id="wire-1")), 1)
        summary = self.spool.summary("wire-1")
        self.assertEqual(summary.total_quarantined, 1)
        self.assertEqual(summary.resync_count, 1)

    def test_isolate_validation_rejection_records_conflicting_cmd(self) -> None:
        outcome = ValidationOutcome(
            action=ValidationAction.QUARANTINE,
            wire_id="wire-2",
            bureau_id="SH",
            cmd_no="SH-02",
            rulebook_version="TT-V1",
            byte_start=200,
            byte_end=350,
            error_code=ValidationErrorCode.ERR_TRACK_CONFLICT,
            reason="overlaps SH-01",
            conflicting_cmd="SH-01",
        )
        rec = self.spool.isolate_validation_rejection(outcome)
        self.assertEqual(rec.source, QuarantineSource.TRACK_VALIDATOR)
        self.assertEqual(rec.conflicting_cmd, "SH-01")
        self.assertEqual(self.spool.summary("wire-2").by_error_code["ERR_TRACK_CONFLICT"], 1)

    def test_encoding_burst_quarantined_above_threshold_only(self) -> None:
        small = tuple(
            RepairIssue(i, 1, i, "ff", RepairReason.OUT_OF_RANGE_LEAD) for i in range(3)
        )
        self.assertIsNone(self.spool.record_encoding_issues("wire-enc", "BJ", "TT-V1", small, burst_threshold=5))
        self.assertEqual(len(self.spool.list_encoding_issues("wire-enc")), 3)

        burst = tuple(
            RepairIssue(100 + i, 1, 100 + i, "fe", RepairReason.OUT_OF_RANGE_LEAD) for i in range(6)
        )
        rec = self.spool.record_encoding_issues("wire-enc", "BJ", "TT-V1", burst, burst_threshold=5)
        self.assertIsNotNone(rec)
        self.assertEqual(rec.error_code, "ERR_ENCODING_BURST")
        self.assertEqual(rec.byte_start, 100)
        self.assertEqual(rec.byte_end, 106)

    def test_isolate_stale_previews_during_timetable_switch(self) -> None:
        previews = [
            PreviewAdvisory("wire-1", "BJ", "BJ-99", 9, "TT-V1", True, "awaiting NNNN"),
            PreviewAdvisory("wire-2", "BJ", "BJ-100", 10, "TT-V1", True, "awaiting NNNN"),
        ]
        recs = self.spool.isolate_stale_previews(previews, "TT-V2")
        self.assertEqual(len(recs), 2)
        self.assertTrue(all(r.source == QuarantineSource.TIMETABLE_SWITCH for r in recs))
        self.assertEqual(self.spool.summary().by_error_code["ERR_STALE_RULEBOOK_VERSION"], 2)

    def test_scan_raw_resync_anchors_finds_zczc_offsets_through_noise(self) -> None:
        raw = b"\xff\xfeNOISEZCZC 0001\r\nCMD: A\r\nNNNN\r\nGARBAGEZCZC 0002\nCMD: B\n"
        anchors = self.spool.scan_raw_resync_anchors(raw)
        self.assertEqual(len(anchors), 2)
        self.assertEqual(anchors[0].byte_offset, raw.index(b"ZCZC 0001"))
        self.assertGreater(anchors[0].preceded_by_noise_bytes, 0)
        self.assertEqual(anchors[1].byte_offset, raw.index(b"ZCZC 0002"))
        self.assertIn("ZCZC 0002", anchors[1].header_preview)

    def test_bounded_memory_ring_retains_latest_records_while_summary_counts_all(self) -> None:
        small_spool = GarbledSpoolService(self.store, max_memory_records=16)
        for i in range(25):
            fault = FrameFault(
                wire_id="wire-ring",
                bureau_id="BJ",
                error_code=FsmErrorCode.ERR_STRAY_PREAMBLE,
                reason=f"noise-{i}",
                byte_start=i * 10,
                byte_end=i * 10 + 5,
            )
            small_spool.isolate_fsm_fault(fault)
        self.assertEqual(len(small_spool.list_records("wire-ring")), 16)
        self.assertEqual(small_spool.summary("wire-ring").total_quarantined, 25)


if __name__ == "__main__":
    unittest.main()
