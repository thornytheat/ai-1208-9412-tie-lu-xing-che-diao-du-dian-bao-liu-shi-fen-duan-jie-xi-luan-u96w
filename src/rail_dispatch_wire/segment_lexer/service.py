"""Incremental telegraph lexer handling arbitrary splits, CRLF/LF, and escaped slashes."""

from __future__ import annotations

from ..encoding_repair.contracts import CodepointSpan, DecodedBatch
from .contracts import (
    KNOWN_SECTION_HEADERS,
    LexerLimits,
    LexerStats,
    SectionName,
    TelegraphToken,
    TokenKind,
)


def unescape_telegraph_text(raw: str) -> str:
    """Unescape telegraph slash escapes (`\\/` -> `/`, `\\\\` -> `\\`)."""
    out: list[str] = []
    idx = 0
    length = len(raw)
    while idx < length:
        ch = raw[idx]
        if ch == "\\" and idx + 1 < length:
            nxt = raw[idx + 1]
            if nxt == "/":
                out.append("/")
                idx += 2
                continue
            if nxt == "\\":
                out.append("\\")
                idx += 2
                continue
        out.append(ch)
        idx += 1
    return "".join(out)


class IncrementalTelegraphLexer:
    """Chunk-boundary-invariant lexer for `ZCZC ... NNNN` railway dispatch frames."""

    def __init__(self, limits: LexerLimits | None = None) -> None:
        self._limits = limits or LexerLimits()
        self._limits.validate()
        self._line_spans: list[CodepointSpan] = []
        self._line_byte_len = 0
        self._line_repaired = 0
        self._line_overflowed = False
        self._line_overflow_start = 0
        self._line_overflow_end = 0
        self._pending_cr = False
        self._in_frame = False
        self._frame_bytes = 0
        self._frame_overflowed = False
        self._lines_processed = 0
        self._tokens_emitted = 0
        self._overflows_detected = 0
        self._stray_noise_tokens = 0

    def reset(self) -> None:
        self._line_spans.clear()
        self._line_byte_len = 0
        self._line_repaired = 0
        self._line_overflowed = False
        self._line_overflow_start = 0
        self._line_overflow_end = 0
        self._pending_cr = False
        self._in_frame = False
        self._frame_bytes = 0
        self._frame_overflowed = False
        self._lines_processed = 0
        self._tokens_emitted = 0
        self._overflows_detected = 0
        self._stray_noise_tokens = 0

    def _emit_token(self, tokens: list[TelegraphToken], token: TelegraphToken) -> None:
        tokens.append(token)
        self._tokens_emitted += 1
        if token.kind == TokenKind.STRAY_NOISE:
            self._stray_noise_tokens += 1
        elif token.kind in (TokenKind.FRAME_OVERFLOW, TokenKind.LINE_OVERFLOW):
            self._overflows_detected += 1

    def _is_start_marker_at(self, text: str, idx: int) -> bool:
        if not text.startswith("ZCZC", idx):
            return False
        after = idx + 4
        return after == len(text) or text[after].isspace()

    def _find_embedded_start(self, text: str) -> int:
        pos = text.find("ZCZC")
        while pos != -1:
            if self._is_start_marker_at(text, pos):
                return pos
            pos = text.find("ZCZC", pos + 1)
        return -1

    def _classify_line(
        self,
        spans: list[CodepointSpan],
        repaired: int,
        tokens: list[TelegraphToken],
    ) -> None:
        self._lines_processed += 1
        if not spans:
            return
        text = "".join(s.char for s in spans)
        byte_start = spans[0].byte_start
        byte_end = spans[-1].byte_end
        stripped = text.strip()

        if not stripped:
            return

        # Detect ZCZC start-of-message either at line start or embedded after line noise.
        zc_idx = self._find_embedded_start(text)
        if zc_idx == 0 or (zc_idx > 0 and text[:zc_idx].strip() == ""):
            header_arg = text[zc_idx + 4 :].strip()
            self._in_frame = True
            self._frame_bytes = byte_end - byte_start
            self._frame_overflowed = False
            self._emit_token(
                tokens,
                TelegraphToken(
                    kind=TokenKind.START_FRAME,
                    value=header_arg,
                    byte_start=spans[zc_idx].byte_start,
                    byte_end=byte_end,
                    repaired_chars=sum(1 for s in spans[zc_idx:] if s.repaired),
                    raw_line=text[zc_idx:],
                ),
            )
            return

        if zc_idx > 0:
            prefix_spans = spans[:zc_idx]
            prefix_text = text[:zc_idx]
            self._emit_token(
                tokens,
                TelegraphToken(
                    kind=TokenKind.STRAY_NOISE,
                    value=prefix_text.strip(),
                    byte_start=prefix_spans[0].byte_start,
                    byte_end=prefix_spans[-1].byte_end,
                    repaired_chars=sum(1 for s in prefix_spans if s.repaired),
                    raw_line=prefix_text,
                ),
            )
            frame_spans = spans[zc_idx:]
            header_arg = text[zc_idx + 4 :].strip()
            self._in_frame = True
            self._frame_bytes = frame_spans[-1].byte_end - frame_spans[0].byte_start
            self._frame_overflowed = False
            self._emit_token(
                tokens,
                TelegraphToken(
                    kind=TokenKind.START_FRAME,
                    value=header_arg,
                    byte_start=frame_spans[0].byte_start,
                    byte_end=frame_spans[-1].byte_end,
                    repaired_chars=sum(1 for s in frame_spans if s.repaired),
                    raw_line=text[zc_idx:],
                ),
            )
            return

        if not self._in_frame:
            self._emit_token(
                tokens,
                TelegraphToken(
                    kind=TokenKind.STRAY_NOISE,
                    value=stripped,
                    byte_start=byte_start,
                    byte_end=byte_end,
                    repaired_chars=repaired,
                    raw_line=text,
                ),
            )
            return

        if self._frame_overflowed:
            return

        self._frame_bytes += max(1, byte_end - byte_start)
        if self._frame_bytes > self._limits.max_frame_bytes:
            self._frame_overflowed = True
            self._in_frame = False
            self._emit_token(
                tokens,
                TelegraphToken(
                    kind=TokenKind.FRAME_OVERFLOW,
                    value=f"frame exceeded {self._limits.max_frame_bytes} bytes",
                    byte_start=byte_start,
                    byte_end=byte_end,
                    repaired_chars=repaired,
                    raw_line=text[:80],
                ),
            )
            return

        if stripped == "NNNN":
            self._in_frame = False
            self._frame_bytes = 0
            self._emit_token(
                tokens,
                TelegraphToken(
                    kind=TokenKind.END_FRAME,
                    value="NNNN",
                    byte_start=byte_start,
                    byte_end=byte_end,
                    repaired_chars=repaired,
                    raw_line=text,
                ),
            )
            return

        lstripped = text.lstrip(" \t")
        for prefix, section in KNOWN_SECTION_HEADERS.items():
            if lstripped.startswith(prefix):
                raw_val = lstripped[len(prefix) :].strip()
                if section in (SectionName.TEXT, SectionName.LINE):
                    val = unescape_telegraph_text(raw_val)
                else:
                    val = raw_val
                self._emit_token(
                    tokens,
                    TelegraphToken(
                        kind=TokenKind.SECTION_HEADER,
                        section=section,
                        value=val,
                        byte_start=byte_start,
                        byte_end=byte_end,
                        repaired_chars=repaired,
                        raw_line=text,
                    ),
                )
                return

        self._emit_token(
            tokens,
            TelegraphToken(
                kind=TokenKind.TEXT_CONTINUATION,
                value=unescape_telegraph_text(text),
                byte_start=byte_start,
                byte_end=byte_end,
                repaired_chars=repaired,
                raw_line=text,
            ),
        )

    def _flush_current_line(self, tokens: list[TelegraphToken]) -> None:
        if self._line_overflowed:
            self._lines_processed += 1
            self._emit_token(
                tokens,
                TelegraphToken(
                    kind=TokenKind.LINE_OVERFLOW,
                    value=f"line exceeded {self._limits.max_line_bytes} bytes",
                    byte_start=self._line_overflow_start,
                    byte_end=self._line_overflow_end,
                    repaired_chars=self._line_repaired,
                ),
            )
            self._in_frame = False
            self._frame_bytes = 0
            self._line_spans.clear()
            self._line_byte_len = 0
            self._line_repaired = 0
            self._line_overflowed = False
            return

        if self._line_spans:
            spans = self._line_spans
            repaired = self._line_repaired
            self._line_spans = []
            self._line_byte_len = 0
            self._line_repaired = 0
            self._classify_line(spans, repaired, tokens)

    def feed(self, batch: DecodedBatch) -> list[TelegraphToken]:
        """Consume a DecodedBatch incrementally and return newly completed tokens."""
        tokens: list[TelegraphToken] = []
        for span in batch.spans:
            ch = span.char
            if self._pending_cr:
                self._pending_cr = False
                if ch == "\n":
                    self._flush_current_line(tokens)
                    continue
                self._flush_current_line(tokens)

            if ch == "\r":
                self._pending_cr = True
                continue
            if ch == "\n":
                self._flush_current_line(tokens)
                continue

            span_bytes = max(1, span.byte_end - span.byte_start)
            if self._line_overflowed:
                self._line_overflow_end = span.byte_end
                if span.repaired:
                    self._line_repaired += 1
                continue

            if self._line_byte_len + span_bytes > self._limits.max_line_bytes:
                self._line_overflowed = True
                self._line_overflow_start = (
                    self._line_spans[0].byte_start if self._line_spans else span.byte_start
                )
                self._line_overflow_end = span.byte_end
                if span.repaired:
                    self._line_repaired += 1
                self._line_spans.clear()
                continue

            self._line_spans.append(span)
            self._line_byte_len += span_bytes
            if span.repaired:
                self._line_repaired += 1

        return tokens

    def finish(self) -> list[TelegraphToken]:
        """Flush any buffered trailing line or pending CR at end-of-stream."""
        tokens: list[TelegraphToken] = []
        if self._pending_cr:
            self._pending_cr = False
        self._flush_current_line(tokens)
        return tokens

    def stats(self) -> LexerStats:
        return LexerStats(
            lines_processed=self._lines_processed,
            tokens_emitted=self._tokens_emitted,
            overflows_detected=self._overflows_detected,
            stray_noise_tokens=self._stray_noise_tokens,
            in_frame=self._in_frame,
            buffered_line_chars=len(self._line_spans),
        )
