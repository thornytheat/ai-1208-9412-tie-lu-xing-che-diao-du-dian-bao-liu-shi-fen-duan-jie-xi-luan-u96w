"""Unit tests for segment_lexer incremental telegraph tokenization."""

from __future__ import annotations

import random
import unittest

from rail_dispatch_wire.encoding_repair import IncrementalUtf8RepairDecoder
from rail_dispatch_wire.segment_lexer import (
    IncrementalTelegraphLexer,
    LexerLimits,
    SectionName,
    TokenKind,
    unescape_telegraph_text,
)


class TestSegmentLexer(unittest.TestCase):
    """Verifies arbitrary split equivalence, CRLF/LF handling, escapes, and overflow bounds."""

    def _lex_chunks(self, raw: bytes, chunks: list[bytes], limits: LexerLimits | None = None) -> list[tuple[object, ...]]:
        dec = IncrementalUtf8RepairDecoder(strip_leading_bom=True)
        lex = IncrementalTelegraphLexer(limits=limits)
        tokens = []
        for chunk in chunks:
            tokens.extend(lex.feed(dec.feed(chunk)))
        tokens.extend(lex.feed(dec.flush()))
        tokens.extend(lex.finish())
        return [
            (t.kind, t.section, t.value, t.byte_start, t.byte_end, t.repaired_chars)
            for t in tokens
        ]

    def test_one_byte_and_random_cut_token_equivalence(self) -> None:
        raw = (
            b"\xef\xbb\xbf"
            + (
                "ZCZC 0012\r\n"
                "CMD: BJ-12\r\n"
                "RULE: TT-V1\n"
                "LINE: 京沪高铁\\/北京南站-廊坊站\r\n"
                "TRACK: BJN/G04\r\n"
                "WINDOW: 2026-11-18 01:00..2026-11-18 02:00\r\n"
                "TEXT: 接触网\\/巡检\\\\复核\r\n"
                "第二行正文\\/确认\r\n"
                "NNNN\r\n"
            ).encode("utf-8")
        )
        whole = self._lex_chunks(raw, [raw])
        one_byte = self._lex_chunks(raw, [raw[i : i + 1] for i in range(len(raw))])
        self.assertEqual(whole, one_byte)

        rng = random.Random(42)
        cuts: list[bytes] = []
        pos = 0
        while pos < len(raw):
            step = rng.randint(1, 6)
            cuts.append(raw[pos : pos + step])
            pos += step
        self.assertEqual(self._lex_chunks(raw, cuts), whole)

        # Verify section tokens and unescaped text.
        self.assertEqual(whole[0][0], TokenKind.START_FRAME)
        self.assertEqual(whole[0][2], "0012")
        self.assertEqual(whole[3][1], SectionName.LINE)
        self.assertEqual(whole[3][2], "京沪高铁/北京南站-廊坊站")
        self.assertEqual(whole[6][1], SectionName.TEXT)
        self.assertEqual(whole[6][2], "接触网/巡检\\复核")
        self.assertEqual(whole[7][0], TokenKind.TEXT_CONTINUATION)
        self.assertEqual(whole[7][2], "第二行正文/确认")
        self.assertEqual(whole[8][0], TokenKind.END_FRAME)

    def test_split_crlf_boundary_emits_single_line(self) -> None:
        raw = b"ZCZC 1\r\nCMD: BJ-1\r\nNNNN\r\n"
        # Cut right between \r and \n in every CRLF pair.
        chunks = [b"ZCZC 1\r", b"\nCMD: BJ-1\r", b"\nNNNN\r", b"\n"]
        tokens = self._lex_chunks(raw, chunks)
        self.assertEqual([t[0] for t in tokens], [TokenKind.START_FRAME, TokenKind.SECTION_HEADER, TokenKind.END_FRAME])

    def test_embedded_zczc_after_garbled_noise_splits_into_noise_and_start(self) -> None:
        raw = b"\xff\xfeGARBAGE_PREFIXZCZC 0099\r\nCMD: BJ-99\r\nNNNN\r\n"
        tokens = self._lex_chunks(raw, [raw[i : i + 1] for i in range(len(raw))])
        self.assertEqual(tokens[0][0], TokenKind.STRAY_NOISE)
        self.assertEqual(tokens[1][0], TokenKind.START_FRAME)
        self.assertEqual(tokens[1][2], "0099")
        self.assertEqual(tokens[2][1], SectionName.CMD)
        self.assertEqual(tokens[3][0], TokenKind.END_FRAME)

    def test_line_overflow_bounded_and_resyncs_on_next_zczc(self) -> None:
        limits = LexerLimits(max_line_bytes=64, max_frame_bytes=256)
        raw = (
            b"ZCZC 0001\n"
            + b"TEXT: "
            + b"A" * 120
            + b"\nZCZC 0002\nCMD: BJ-2\nNNNN\n"
        )
        tokens = self._lex_chunks(raw, [raw[i : i + 5] for i in range(0, len(raw), 5)], limits=limits)
        kinds = [t[0] for t in tokens]
        self.assertIn(TokenKind.LINE_OVERFLOW, kinds)
        self.assertIn(TokenKind.END_FRAME, kinds)
        start_values = [t[2] for t in tokens if t[0] == TokenKind.START_FRAME]
        self.assertEqual(start_values, ["0001", "0002"])

    def test_frame_overflow_triggers_resync(self) -> None:
        limits = LexerLimits(max_line_bytes=64, max_frame_bytes=96)
        raw = (
            b"ZCZC 0001\n"
            b"TEXT: " + b"X" * 40 + b"\n"
            + b"Y" * 40 + b"\n"
            + b"Z" * 40 + b"\n"
            b"ZCZC 0002\nCMD: OK\nNNNN\n"
        )
        tokens = self._lex_chunks(raw, [raw], limits=limits)
        kinds = [t[0] for t in tokens]
        self.assertIn(TokenKind.FRAME_OVERFLOW, kinds)
        self.assertEqual(tokens[-1][0], TokenKind.END_FRAME)

    def test_unescape_telegraph_text_handles_slashes_and_backslashes(self) -> None:
        self.assertEqual(unescape_telegraph_text(r"A\/B\\C\/D"), "A/B\\C/D")
        self.assertEqual(unescape_telegraph_text(r"trailing\\"), "trailing\\")
        self.assertEqual(unescape_telegraph_text(r"keep\nliteral"), r"keep\nliteral")


if __name__ == "__main__":
    unittest.main()
