"""Unit tests for encoding_repair incremental UTF-8 / BOM decoder."""

from __future__ import annotations

import random
import unittest

from rail_dispatch_wire.encoding_repair import (
    IncrementalUtf8RepairDecoder,
    REPLACEMENT_CHAR,
    RepairReason,
)


class TestEncodingRepair(unittest.TestCase):
    """Verifies split-CJK decoding, BOM stripping, invalid byte isolation, and offsets."""

    def _decode_with_chunks(self, data: bytes, chunks: list[bytes]) -> tuple[str, list[tuple[int, int, str]], list[tuple[int, int, str]]]:
        dec = IncrementalUtf8RepairDecoder(strip_leading_bom=True)
        text_parts: list[str] = []
        span_records: list[tuple[int, int, str]] = []
        issue_records: list[tuple[int, int, str]] = []
        for chunk in chunks:
            batch = dec.feed(chunk)
            text_parts.append(batch.text)
            span_records.extend((s.byte_start, s.byte_end, s.char) for s in batch.spans)
            issue_records.extend((i.byte_offset, i.byte_length, i.reason.value) for i in batch.issues)
        flushed = dec.flush()
        text_parts.append(flushed.text)
        span_records.extend((s.byte_start, s.byte_end, s.char) for s in flushed.spans)
        issue_records.extend((i.byte_offset, i.byte_length, i.reason.value) for i in flushed.issues)
        return "".join(text_parts), span_records, issue_records

    def test_one_byte_split_cjk_station_and_bom_equivalence(self) -> None:
        raw = b"\xef\xbb\xbfLINE: " + "京沪高铁/北京南站-上海虹桥站\r\n".encode("utf-8")
        whole = self._decode_with_chunks(raw, [raw])
        one_byte = self._decode_with_chunks(raw, [raw[i : i + 1] for i in range(len(raw))])
        self.assertEqual(whole, one_byte)
        self.assertEqual(whole[0], "LINE: 京沪高铁/北京南站-上海虹桥站\r\n")
        # Byte offsets start at 3 right after the 3-byte leading BOM.
        self.assertEqual(whole[1][0], (3, 4, "L"))
        self.assertEqual(whole[2], [])

    def test_midstream_bom_is_preserved_while_leading_bom_stripped(self) -> None:
        raw = b"\xef\xbb\xbfA\xef\xbb\xbfB"
        dec = IncrementalUtf8RepairDecoder(strip_leading_bom=True)
        b1 = dec.feed(raw[:2])
        self.assertFalse(b1.bom_stripped)
        self.assertEqual(b1.pending_bytes, 2)
        b2 = dec.feed(raw[2:])
        self.assertTrue(b2.bom_stripped)
        self.assertEqual(b2.text, "A\ufeffB")
        self.assertTrue(dec.stats().bom_stripped)

    def test_invalid_continuation_overlong_and_surrogate_classification(self) -> None:
        # Overlong 0xC0 0xAF, UTF-16 surrogate 0xED 0xA0 0x80, out-of-range 0xF5, valid 'OK'
        raw = b"\xc0\xaf\xed\xa0\x80\xf5OK"
        whole = self._decode_with_chunks(raw, [raw])
        one_byte = self._decode_with_chunks(raw, [raw[i : i + 1] for i in range(len(raw))])
        self.assertEqual(whole, one_byte)
        self.assertTrue(whole[0].endswith("OK"))
        reasons = [r for _, _, r in whole[2]]
        self.assertIn(RepairReason.OVERLONG_SEQUENCE.value, reasons)
        self.assertIn(RepairReason.SURROGATE_CODEPOINT.value, reasons)
        self.assertIn(RepairReason.OUT_OF_RANGE_LEAD.value, reasons)

    def test_truncated_multibyte_replays_following_ascii_and_flushes_eof(self) -> None:
        # '北' is E5 8C 97; truncate after E5 8C then follow with ASCII 'X', then trailing E5 at EOF.
        raw = b"\xe5\x8cX\xe5"
        dec = IncrementalUtf8RepairDecoder()
        b1 = dec.feed(raw[:2])
        self.assertEqual(b1.text, "")
        self.assertEqual(b1.pending_bytes, 2)
        b2 = dec.feed(raw[2:])
        self.assertEqual(b2.text, REPLACEMENT_CHAR + "X")
        self.assertEqual(b2.issues[0].byte_offset, 0)
        self.assertEqual(b2.issues[0].byte_length, 2)
        self.assertEqual(b2.pending_bytes, 1)
        b3 = dec.flush()
        self.assertEqual(b3.text, REPLACEMENT_CHAR)
        self.assertEqual(b3.issues[0].reason, RepairReason.TRUNCATED_MULTIBYTE)
        self.assertEqual(b3.issues[0].byte_offset, 3)

    def test_random_cuts_on_mixed_cjk_emoji_and_noise_match_whole(self) -> None:
        raw = (
            b"\xef\xbb\xbf"
            + "郑州东站".encode("utf-8")
            + b"\xff\x80\xe0\x80\x80"
            + "🚆沈阳北站".encode("utf-8")
            + b"\xf4\x90\x80\x80END"
        )
        whole = self._decode_with_chunks(raw, [raw])
        rng = random.Random(99)
        for _ in range(5):
            cuts: list[bytes] = []
            idx = 0
            while idx < len(raw):
                step = rng.randint(1, 5)
                cuts.append(raw[idx : idx + step])
                idx += step
            self.assertEqual(self._decode_with_chunks(raw, cuts), whole)

    def test_exact_byte_to_codepoint_offsets_for_multibyte_chars(self) -> None:
        raw = "北A南".encode("utf-8")  # 3 + 1 + 3 = 7 bytes
        dec = IncrementalUtf8RepairDecoder(strip_leading_bom=False)
        batch = dec.feed(raw)
        self.assertEqual([(s.char, s.char_index, s.byte_start, s.byte_end) for s in batch.spans], [
            ("北", 0, 0, 3),
            ("A", 1, 3, 4),
            ("南", 2, 4, 7),
        ])
        self.assertEqual(dec.stats().total_bytes_consumed, 7)
        self.assertEqual(dec.stats().total_chars_emitted, 3)


if __name__ == "__main__":
    unittest.main()
