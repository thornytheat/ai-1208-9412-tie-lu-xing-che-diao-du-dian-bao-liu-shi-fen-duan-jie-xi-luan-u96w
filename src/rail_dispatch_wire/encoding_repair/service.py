"""Incremental UTF-8 & BOM state-machine decoder with exact offset tracking."""

from __future__ import annotations

from .contracts import CodepointSpan, DecodedBatch, DecoderStats, RepairIssue, RepairReason

REPLACEMENT_CHAR = "\ufffd"


class IncrementalUtf8RepairDecoder:
    """Chunk-boundary-invariant UTF-8 decoder handling split CJK and line noise.

    Implements WHATWG/RFC 3629 maximal-subpart error replacement byte-by-byte so
    1-byte feeds, random chunk splits, and whole-buffer feeds emit identical text,
    codepoint indices, byte offsets, and repair records.
    """

    def __init__(self, *, strip_leading_bom: bool = True, origin_offset: int = 0) -> None:
        self._strip_leading_bom = strip_leading_bom
        self._origin_offset = origin_offset
        self._pending = bytearray()
        self._pending_start_offset = origin_offset
        self._expected_len = 0
        self._lower_bound = 0x80
        self._upper_bound = 0xBF
        self._byte_cursor = origin_offset
        self._char_cursor = 0
        self._seen_any_char = False
        self._bom_stripped = False
        self._total_repairs = 0

    @property
    def origin_offset(self) -> int:
        """Absolute wire byte offset at which this decoder's logical stream begins."""
        return self._origin_offset

    @property
    def pending_bytes(self) -> int:
        """Number of lead bytes of a multibyte sequence awaiting continuation."""
        return len(self._pending)

    def set_origin(self, absolute_offset: int) -> None:
        """Move the byte-cursor origin onto an absolute stream offset.

        Preserves a dangling multibyte sequence (including its start offset) so a chunk
        boundary splitting a CJK character still produces contiguous absolute offsets.
        """
        self._origin_offset = int(absolute_offset)
        if self._expected_len == 0:
            self._byte_cursor = int(absolute_offset)
            self._pending_start_offset = int(absolute_offset)

    def reanchor(self, origin_offset: int) -> None:
        """Re-base the decoder onto an absolute stream offset after a replay reconnection."""
        self._origin_offset = origin_offset
        self._pending.clear()
        self._pending_start_offset = origin_offset
        self._expected_len = 0
        self._lower_bound = 0x80
        self._upper_bound = 0xBF
        self._byte_cursor = origin_offset
        self._char_cursor = 0
        self._seen_any_char = False
        self._bom_stripped = False
        self._total_repairs = 0

    def reset(self) -> None:
        """Reset decoder state to start of a fresh byte stream."""
        self.reanchor(self._origin_offset)

    def _emit_char(
        self,
        ch: str,
        byte_start: int,
        byte_end: int,
        spans: list[CodepointSpan],
        chars: list[str],
        *,
        repaired: bool = False,
    ) -> bool:
        """Emit one codepoint or strip initial BOM; returns True if BOM was stripped."""
        if (
            not self._seen_any_char
            and not repaired
            and self._strip_leading_bom
            and ch == "\ufeff"
            and byte_start == 0
        ):
            self._seen_any_char = True
            self._bom_stripped = True
            return True
        self._seen_any_char = True
        spans.append(
            CodepointSpan(
                char=ch,
                char_index=self._char_cursor,
                byte_start=byte_start,
                byte_end=byte_end,
                repaired=repaired,
            )
        )
        chars.append(ch)
        self._char_cursor += 1
        return False

    def _emit_repair(
        self,
        raw_bytes: bytes,
        byte_start: int,
        reason: RepairReason,
        spans: list[CodepointSpan],
        chars: list[str],
        issues: list[RepairIssue],
    ) -> None:
        issue = RepairIssue(
            byte_offset=byte_start,
            byte_length=len(raw_bytes),
            char_index=self._char_cursor,
            raw_hex=raw_bytes.hex(),
            reason=reason,
        )
        issues.append(issue)
        self._total_repairs += 1
        self._emit_char(
            REPLACEMENT_CHAR,
            byte_start,
            byte_start + len(raw_bytes),
            spans,
            chars,
            repaired=True,
        )

    def _start_sequence(
        self,
        byte_val: int,
        offset: int,
        spans: list[CodepointSpan],
        chars: list[str],
        issues: list[RepairIssue],
    ) -> bool:
        """Process a leading byte when no multibyte sequence is pending."""
        if byte_val <= 0x7F:
            return self._emit_char(chr(byte_val), offset, offset + 1, spans, chars)
        if 0xC2 <= byte_val <= 0xDF:
            self._pending = bytearray([byte_val])
            self._pending_start_offset = offset
            self._expected_len = 2
            self._lower_bound = 0x80
            self._upper_bound = 0xBF
            return False
        if byte_val == 0xE0:
            self._pending = bytearray([byte_val])
            self._pending_start_offset = offset
            self._expected_len = 3
            self._lower_bound = 0xA0
            self._upper_bound = 0xBF
            return False
        if (0xE1 <= byte_val <= 0xEC) or (0xEE <= byte_val <= 0xEF):
            self._pending = bytearray([byte_val])
            self._pending_start_offset = offset
            self._expected_len = 3
            self._lower_bound = 0x80
            self._upper_bound = 0xBF
            return False
        if byte_val == 0xED:
            self._pending = bytearray([byte_val])
            self._pending_start_offset = offset
            self._expected_len = 3
            self._lower_bound = 0x80
            self._upper_bound = 0x9F
            return False
        if byte_val == 0xF0:
            self._pending = bytearray([byte_val])
            self._pending_start_offset = offset
            self._expected_len = 4
            self._lower_bound = 0x90
            self._upper_bound = 0xBF
            return False
        if 0xF1 <= byte_val <= 0xF3:
            self._pending = bytearray([byte_val])
            self._pending_start_offset = offset
            self._expected_len = 4
            self._lower_bound = 0x80
            self._upper_bound = 0xBF
            return False
        if byte_val == 0xF4:
            self._pending = bytearray([byte_val])
            self._pending_start_offset = offset
            self._expected_len = 4
            self._lower_bound = 0x80
            self._upper_bound = 0x8F
            return False

        if 0x80 <= byte_val <= 0xBF:
            reason = RepairReason.UNEXPECTED_CONTINUATION
        elif byte_val in (0xC0, 0xC1):
            reason = RepairReason.OVERLONG_SEQUENCE
        else:
            reason = RepairReason.OUT_OF_RANGE_LEAD
        self._emit_repair(bytes([byte_val]), offset, reason, spans, chars, issues)
        return False

    def _classify_bound_violation(self, lead: int, byte_val: int) -> RepairReason:
        if lead == 0xED and 0xA0 <= byte_val <= 0xBF:
            return RepairReason.SURROGATE_CODEPOINT
        if (lead == 0xE0 and 0x80 <= byte_val < 0xA0) or (lead == 0xF0 and 0x80 <= byte_val < 0x90):
            return RepairReason.OVERLONG_SEQUENCE
        if lead == 0xF4 and 0x90 <= byte_val <= 0xBF:
            return RepairReason.OUT_OF_RANGE_LEAD
        return RepairReason.INVALID_CONTINUATION

    def feed(self, data: bytes) -> DecodedBatch:
        """Incrementally decode a raw byte chunk without losing split codepoints."""
        spans: list[CodepointSpan] = []
        chars: list[str] = []
        issues: list[RepairIssue] = []
        bom_stripped_now = False

        for byte_val in data:
            offset = self._byte_cursor
            self._byte_cursor += 1

            if self._expected_len == 0:
                if self._start_sequence(byte_val, offset, spans, chars, issues):
                    bom_stripped_now = True
                continue

            if self._lower_bound <= byte_val <= self._upper_bound:
                self._pending.append(byte_val)
                self._lower_bound = 0x80
                self._upper_bound = 0xBF
                if len(self._pending) == self._expected_len:
                    raw_seq = bytes(self._pending)
                    start_off = self._pending_start_offset
                    self._pending.clear()
                    self._expected_len = 0
                    ch = raw_seq.decode("utf-8")
                    if self._emit_char(ch, start_off, start_off + len(raw_seq), spans, chars):
                        bom_stripped_now = True
            else:
                lead = self._pending[0]
                reason = self._classify_bound_violation(lead, byte_val)
                broken = bytes(self._pending)
                start_off = self._pending_start_offset
                self._pending.clear()
                self._expected_len = 0
                self._lower_bound = 0x80
                self._upper_bound = 0xBF
                self._emit_repair(broken, start_off, reason, spans, chars, issues)
                if self._start_sequence(byte_val, offset, spans, chars, issues):
                    bom_stripped_now = True

        return DecodedBatch(
            text="".join(chars),
            spans=tuple(spans),
            issues=tuple(issues),
            bom_stripped=bom_stripped_now,
            pending_bytes=len(self._pending),
        )

    def flush(self) -> DecodedBatch:
        """Flush any trailing truncated multibyte sequence at wire EOF."""
        spans: list[CodepointSpan] = []
        chars: list[str] = []
        issues: list[RepairIssue] = []
        if self._pending:
            broken = bytes(self._pending)
            start_off = self._pending_start_offset
            self._pending.clear()
            self._expected_len = 0
            self._lower_bound = 0x80
            self._upper_bound = 0xBF
            self._emit_repair(
                broken,
                start_off,
                RepairReason.TRUNCATED_MULTIBYTE,
                spans,
                chars,
                issues,
            )
        return DecodedBatch(
            text="".join(chars),
            spans=tuple(spans),
            issues=tuple(issues),
            bom_stripped=False,
            pending_bytes=0,
        )

    def stats(self) -> DecoderStats:
        return DecoderStats(
            total_bytes_consumed=self._byte_cursor,
            total_chars_emitted=self._char_cursor,
            total_repairs=self._total_repairs,
            bom_stripped=self._bom_stripped,
            pending_bytes=len(self._pending),
        )
