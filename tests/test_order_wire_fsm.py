"""Unit tests for order_wire_fsm railway telegraph protocol state machine."""

from __future__ import annotations

import unittest

from rail_dispatch_wire.bureau_log import TimetableRulebook
from rail_dispatch_wire.encoding_repair import IncrementalUtf8RepairDecoder
from rail_dispatch_wire.order_wire_fsm import (
    FsmErrorCode,
    FsmEventKind,
    FsmState,
    OrderWireFsm,
)
from rail_dispatch_wire.segment_lexer import IncrementalTelegraphLexer


class TestOrderWireFsm(unittest.TestCase):
    """Tests FSM state transitions, missing terminators, stale versions, and sequence rules."""

    def _rulebook(self, version: str = "TT-V1", max_repair: float = 0.05) -> TimetableRulebook:
        return TimetableRulebook(
            bureau_id="BJ",
            rulebook_version=version,
            revision=1,
            allowed_station_prefixes=("BJ", "ZZ"),
            max_repair_ratio=max_repair,
        )

    def _run_raw(self, fsm: OrderWireFsm, raw: bytes) -> list[object]:
        dec = IncrementalUtf8RepairDecoder(strip_leading_bom=True)
        lex = IncrementalTelegraphLexer()
        events = fsm.feed_tokens(lex.feed(dec.feed(raw)))
        events.extend(fsm.feed_tokens(lex.feed(dec.flush())))
        events.extend(fsm.feed_tokens(lex.finish()))
        events.extend(fsm.finish())
        return events

    def test_valid_frame_emits_preview_then_complete(self) -> None:
        fsm = OrderWireFsm("w1", "BJ", self._rulebook("TT-V1"))
        raw = (
            "ZCZC 0001\r\n"
            "CMD: BJ-101\r\n"
            "RULE: TT-V1\r\n"
            "LINE: 京沪高铁/北京南站\r\n"
            "TRACK: BJN/G01\r\n"
            "WINDOW: 2026-11-18 01:00..2026-11-18 02:00\r\n"
            "TEXT: 封锁命令正文\r\n"
            "NNNN\r\n"
        ).encode("utf-8")
        events = self._run_raw(fsm, raw)
        self.assertEqual([e.kind for e in events], [FsmEventKind.FRAME_PREVIEW, FsmEventKind.FRAME_COMPLETE])
        self.assertFalse(events[0].frame.complete)
        self.assertTrue(events[1].frame.complete)
        self.assertEqual(fsm.state, FsmState.IDLE)
        self.assertEqual(fsm.stats().frames_completed, 1)

    def test_missing_nnnn_interrupted_by_new_zczc_recovers_next_frame(self) -> None:
        fsm = OrderWireFsm("w1", "BJ", self._rulebook("TT-V1"))
        raw = (
            "ZCZC 0001\r\n"
            "CMD: BJ-HALF\r\n"
            "RULE: TT-V1\r\n"
            "ZCZC 0002\r\n"
            "CMD: BJ-GOOD\r\n"
            "RULE: TT-V1\r\n"
            "LINE: 京沪高铁\r\n"
            "TRACK: BJN/G02\r\n"
            "WINDOW: 2026-11-18 02:00..2026-11-18 03:00\r\n"
            "TEXT: 续流恢复帧\r\n"
            "NNNN\r\n"
        ).encode("utf-8")
        events = self._run_raw(fsm, raw)
        faults = [e.fault for e in events if e.kind == FsmEventKind.FRAME_FAULT]
        completes = [e.frame for e in events if e.kind == FsmEventKind.FRAME_COMPLETE]
        self.assertEqual(len(faults), 1)
        self.assertEqual(faults[0].error_code, FsmErrorCode.ERR_MISSING_TERMINATOR)
        self.assertEqual(len(completes), 1)
        self.assertEqual(completes[0].cmd_no, "BJ-GOOD")

    def test_truncated_eof_frame_emits_truncation_fault(self) -> None:
        fsm = OrderWireFsm("w1", "BJ", self._rulebook("TT-V1"))
        raw = b"ZCZC 0005\nCMD: BJ-TRUNC\nRULE: TT-V1\n"
        events = self._run_raw(fsm, raw)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0].kind, FsmEventKind.FRAME_FAULT)
        self.assertEqual(events[0].fault.error_code, FsmErrorCode.ERR_TRUNCATED_FRAME)

    def test_duplicate_section_and_out_of_order_section_after_text_rejected(self) -> None:
        fsm = OrderWireFsm("w1", "BJ", self._rulebook("TT-V1"))
        dup_raw = (
            "ZCZC 0001\nCMD: A\nCMD: B\nNNNN\n"
            "ZCZC 0002\nCMD: C\nTEXT: body\nTRACK: BJN/G1\nNNNN\n"
        ).encode("utf-8")
        events = self._run_raw(fsm, dup_raw)
        codes = [e.fault.error_code for e in events if e.kind == FsmEventKind.FRAME_FAULT]
        self.assertEqual(codes, [FsmErrorCode.ERR_DUPLICATE_SECTION, FsmErrorCode.ERR_INVALID_SECTION_ORDER])

    def test_garbled_critical_field_rejected_as_garbled_encoding(self) -> None:
        fsm = OrderWireFsm("w1", "BJ", self._rulebook("TT-V1"))
        raw = (
            b"ZCZC 0001\n"
            b"CMD: BJ-GARB\n"
            b"RULE: TT-V1\n"
            b"LINE: Beijing\n"
            b"TRACK: BJN/\xffG1\n"
            b"WINDOW: 2026-11-18 01:00..2026-11-18 02:00\n"
            b"TEXT: ok\n"
            b"NNNN\n"
        )
        events = self._run_raw(fsm, raw)
        faults = [e.fault for e in events if e.kind == FsmEventKind.FRAME_FAULT]
        self.assertEqual(len(faults), 1)
        self.assertEqual(faults[0].error_code, FsmErrorCode.ERR_GARBLED_ENCODING)

    def test_rulebook_update_propagates_and_rejects_stale_version(self) -> None:
        fsm = OrderWireFsm("w1", "BJ", self._rulebook("TT-V1"))
        fsm.update_rulebook(self._rulebook("TT-V2"))
        raw = (
            "ZCZC 0001\n"
            "CMD: BJ-STALE\n"
            "RULE: TT-V1\n"
            "LINE: 京沪高铁\n"
            "TRACK: BJN/G01\n"
            "WINDOW: 2026-11-18 01:00..2026-11-18 02:00\n"
            "TEXT: old\n"
            "NNNN\n"
        ).encode("utf-8")
        events = self._run_raw(fsm, raw)
        faults = [e.fault for e in events if e.kind == FsmEventKind.FRAME_FAULT]
        self.assertEqual(len(faults), 1)
        self.assertEqual(faults[0].error_code, FsmErrorCode.ERR_STALE_RULEBOOK_VERSION)

    def test_strict_monotonic_seq_rejects_regression(self) -> None:
        fsm = OrderWireFsm("w1", "BJ", self._rulebook("TT-V1"), strict_monotonic_seq=True)
        raw = (
            "ZCZC 0010\nCMD: BJ-10\nRULE: TT-V1\nLINE: L\nTRACK: BJN/G1\n"
            "WINDOW: 2026-11-18 01:00..2026-11-18 02:00\nNNNN\n"
            "ZCZC 0009\nCMD: BJ-09\nRULE: TT-V1\nLINE: L\nTRACK: BJN/G2\n"
            "WINDOW: 2026-11-18 03:00..2026-11-18 04:00\nNNNN\n"
        ).encode("utf-8")
        events = self._run_raw(fsm, raw)
        faults = [e.fault for e in events if e.kind == FsmEventKind.FRAME_FAULT]
        self.assertEqual(len(faults), 1)
        self.assertEqual(faults[0].error_code, FsmErrorCode.ERR_SEQ_REGRESSION)


if __name__ == "__main__":
    unittest.main()
