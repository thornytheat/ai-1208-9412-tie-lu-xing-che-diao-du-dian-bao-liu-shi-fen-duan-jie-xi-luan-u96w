"""Stateful railway dispatch telegraph FSM validating sequence and frame integrity."""

from __future__ import annotations

from dataclasses import dataclass, field

from ..bureau_log.contracts import TimetableRulebook
from ..segment_lexer.contracts import SectionName, TelegraphToken, TokenKind
from .contracts import (
    FrameFault,
    FsmErrorCode,
    FsmEvent,
    FsmEventKind,
    FsmState,
    FsmStats,
    ParsedDispatchFrame,
    REQUIRED_SECTIONS,
)

CRITICAL_NO_REPAIR_SECTIONS = frozenset(
    {
        SectionName.CMD,
        SectionName.RULE,
        SectionName.TRACK,
        SectionName.WINDOW,
    }
)


@dataclass
class _WorkingFrame:
    seq_no: int
    byte_start: int
    byte_end: int
    sections: dict[SectionName, str] = field(default_factory=dict)
    text_lines: list[str] = field(default_factory=list)
    repaired_chars: int = 0
    critical_repairs: int = 0
    total_chars: int = 0
    preview_emitted: bool = False
    raw_fragments: list[str] = field(default_factory=list)

    def preview_text(self) -> str:
        joined = " | ".join(self.raw_fragments)
        return joined[:200]


class OrderWireFsm:
    """Protocol FSM assembling complete dispatch frames and isolating broken half-frames."""

    def __init__(
        self,
        wire_id: str,
        bureau_id: str,
        rulebook: TimetableRulebook,
        *,
        strict_monotonic_seq: bool = False,
    ) -> None:
        self._wire_id = wire_id
        self._bureau_id = bureau_id
        self._rulebook = rulebook
        self._strict_monotonic_seq = strict_monotonic_seq
        self._state = FsmState.IDLE
        self._working: _WorkingFrame | None = None
        self._last_seq = 0
        self._frames_started = 0
        self._frames_completed = 0
        self._frames_faulted = 0
        self._previews_emitted = 0
        self._seq_gaps_observed = 0

    @property
    def state(self) -> FsmState:
        return self._state

    @property
    def rulebook(self) -> TimetableRulebook:
        return self._rulebook

    def update_rulebook(self, rulebook: TimetableRulebook) -> None:
        """Propagate an updated bureau timetable rulebook into the live wire FSM.

        An already-open half-frame keeps the rulebook version under which it began
        (frame-level pinning); only subsequent frames validate against the new version.
        """
        self._rulebook = rulebook

    @property
    def has_open_frame(self) -> bool:
        return self._working is not None

    @property
    def open_frame_rulebook_version(self) -> str:
        """Rulebook version pinned by the in-flight frame, or the active version when idle."""
        if self._working is not None:
            pinned = self._working.sections.get(SectionName.RULE, "")
            if pinned:
                return pinned
        return self._rulebook.rulebook_version

    @property
    def open_frame_start_offset(self) -> int:
        return self._working.byte_start if self._working is not None else 0

    @property
    def open_frame_seq(self) -> int:
        return self._working.seq_no if self._working is not None else 0

    def restore_after_restart(
        self,
        *,
        last_seq: int,
        rulebook: TimetableRulebook,
    ) -> None:
        """Re-anchor monotonic-sequence bookkeeping after a service restart."""
        self._rulebook = rulebook
        self._last_seq = int(last_seq)
        self._state = FsmState.IDLE
        self._working = None

    def reset_to_resync(self) -> None:
        """Abort any partial frame buffer and wait for the next ZCZC header."""
        self._working = None
        self._state = FsmState.RESYNC

    def _make_fault(
        self,
        code: FsmErrorCode,
        reason: str,
        byte_start: int,
        byte_end: int,
        *,
        working: _WorkingFrame | None = None,
        raw_preview: str = "",
    ) -> FsmEvent:
        self._frames_faulted += 1
        seq_no = working.seq_no if working else None
        cmd_no = working.sections.get(SectionName.CMD, "") if working else ""
        rule_ver = (
            working.sections.get(SectionName.RULE, self._rulebook.rulebook_version)
            if working
            else self._rulebook.rulebook_version
        )
        preview = raw_preview or (working.preview_text() if working else "")
        return FsmEvent(
            kind=FsmEventKind.FRAME_FAULT,
            fault=FrameFault(
                wire_id=self._wire_id,
                bureau_id=self._bureau_id,
                error_code=code,
                reason=reason,
                byte_start=byte_start,
                byte_end=byte_end,
                rulebook_version=rule_ver,
                seq_no=seq_no,
                cmd_no=cmd_no,
                raw_preview=preview[:200],
            ),
        )

    def _build_frame(self, working: _WorkingFrame, *, complete: bool) -> ParsedDispatchFrame:
        seq_gap = 0
        if self._last_seq > 0 and working.seq_no > self._last_seq + 1:
            seq_gap = working.seq_no - self._last_seq - 1
        return ParsedDispatchFrame(
            wire_id=self._wire_id,
            bureau_id=self._bureau_id,
            seq_no=working.seq_no,
            cmd_no=working.sections.get(SectionName.CMD, ""),
            rulebook_version=working.sections.get(SectionName.RULE, ""),
            line_name=working.sections.get(SectionName.LINE, ""),
            track_raw=working.sections.get(SectionName.TRACK, ""),
            window_raw=working.sections.get(SectionName.WINDOW, ""),
            text_body="\n".join(working.text_lines),
            byte_start=working.byte_start,
            byte_end=working.byte_end,
            repaired_chars=working.repaired_chars,
            total_chars=max(1, working.total_chars),
            complete=complete,
            seq_gap=seq_gap,
        )

    def _handle_start_frame(self, token: TelegraphToken, events: list[FsmEvent]) -> None:
        # If a prior frame was never terminated with NNNN, quarantine it before starting the new one.
        if self._working is not None:
            prior = self._working
            self._working = None
            events.append(
                self._make_fault(
                    FsmErrorCode.ERR_MISSING_TERMINATOR,
                    f"new ZCZC arrived before NNNN closed frame seq={prior.seq_no}",
                    prior.byte_start,
                    prior.byte_end,
                    working=prior,
                )
            )

        self._frames_started += 1
        raw_seq = token.value.strip()
        if not raw_seq or not raw_seq.isdigit() or int(raw_seq) <= 0:
            self._state = FsmState.RESYNC
            events.append(
                self._make_fault(
                    FsmErrorCode.ERR_INVALID_SEQ_HEADER,
                    f"invalid ZCZC sequence token: {raw_seq!r}",
                    token.byte_start,
                    token.byte_end,
                    raw_preview=token.raw_line,
                )
            )
            return

        seq_no = int(raw_seq)
        if self._strict_monotonic_seq and self._last_seq > 0 and seq_no < self._last_seq:
            self._state = FsmState.RESYNC
            events.append(
                self._make_fault(
                    FsmErrorCode.ERR_SEQ_REGRESSION,
                    f"sequence regression: got {seq_no} after {self._last_seq}",
                    token.byte_start,
                    token.byte_end,
                    raw_preview=token.raw_line,
                )
            )
            return

        self._working = _WorkingFrame(
            seq_no=seq_no,
            byte_start=token.byte_start,
            byte_end=token.byte_end,
            repaired_chars=token.repaired_chars,
            critical_repairs=token.repaired_chars,
            total_chars=max(1, len(token.raw_line)),
            raw_fragments=[token.raw_line],
        )
        self._state = FsmState.HEADER

    def _handle_section_header(self, token: TelegraphToken, events: list[FsmEvent]) -> None:
        if self._working is None or self._state == FsmState.RESYNC:
            return
        section = token.section
        if section is None:
            return
        working = self._working
        working.byte_end = token.byte_end
        working.repaired_chars += token.repaired_chars
        working.total_chars += max(1, len(token.raw_line))
        working.raw_fragments.append(token.raw_line)
        if section in CRITICAL_NO_REPAIR_SECTIONS and token.repaired_chars > 0:
            working.critical_repairs += token.repaired_chars

        if self._state == FsmState.BODY and section != SectionName.TEXT:
            self._working = None
            self._state = FsmState.RESYNC
            events.append(
                self._make_fault(
                    FsmErrorCode.ERR_INVALID_SECTION_ORDER,
                    f"section {section.value} appeared after TEXT body started",
                    working.byte_start,
                    token.byte_end,
                    working=working,
                )
            )
            return

        if section != SectionName.TEXT and section in working.sections:
            self._working = None
            self._state = FsmState.RESYNC
            events.append(
                self._make_fault(
                    FsmErrorCode.ERR_DUPLICATE_SECTION,
                    f"duplicate section header {section.value} in seq={working.seq_no}",
                    working.byte_start,
                    token.byte_end,
                    working=working,
                )
            )
            return

        if section == SectionName.TEXT:
            self._state = FsmState.BODY
            if token.value:
                working.text_lines.append(token.value)
        else:
            self._state = FsmState.SECTIONS
            working.sections[section] = token.value

        if not working.preview_emitted and REQUIRED_SECTIONS.issubset(working.sections.keys()):
            working.preview_emitted = True
            self._previews_emitted += 1
            events.append(
                FsmEvent(
                    kind=FsmEventKind.FRAME_PREVIEW,
                    frame=self._build_frame(working, complete=False),
                )
            )

    def _handle_text_continuation(self, token: TelegraphToken, events: list[FsmEvent]) -> None:
        if self._working is None or self._state == FsmState.RESYNC:
            return
        working = self._working
        working.byte_end = token.byte_end
        working.repaired_chars += token.repaired_chars
        working.total_chars += max(1, len(token.raw_line))
        working.raw_fragments.append(token.raw_line)

        if self._state != FsmState.BODY:
            self._working = None
            self._state = FsmState.RESYNC
            events.append(
                self._make_fault(
                    FsmErrorCode.ERR_INVALID_SECTION_ORDER,
                    "free text line arrived before TEXT: section header",
                    working.byte_start,
                    token.byte_end,
                    working=working,
                )
            )
            return
        working.text_lines.append(token.value)

    def _handle_end_frame(self, token: TelegraphToken, events: list[FsmEvent]) -> None:
        if self._working is None:
            self._state = FsmState.IDLE
            return
        working = self._working
        self._working = None
        working.byte_end = token.byte_end
        working.repaired_chars += token.repaired_chars
        working.total_chars += max(1, len(token.raw_line))
        self._state = FsmState.IDLE

        missing = sorted(sec.value for sec in (REQUIRED_SECTIONS - set(working.sections.keys())))
        if missing:
            events.append(
                self._make_fault(
                    FsmErrorCode.ERR_INCOMPLETE_SECTIONS,
                    f"frame seq={working.seq_no} missing required sections: {', '.join(missing)}",
                    working.byte_start,
                    working.byte_end,
                    working=working,
                )
            )
            return

        frame = self._build_frame(working, complete=True)
        if working.critical_repairs > 0 or frame.repair_ratio > self._rulebook.max_repair_ratio:
            events.append(
                self._make_fault(
                    FsmErrorCode.ERR_GARBLED_ENCODING,
                    (
                        f"garbled bytes detected in frame seq={working.seq_no}: "
                        f"critical_repairs={working.critical_repairs}, "
                        f"ratio={frame.repair_ratio:.4f}, limit={self._rulebook.max_repair_ratio:.4f}"
                    ),
                    working.byte_start,
                    working.byte_end,
                    working=working,
                )
            )
            return
        # A frame validates against the rulebook it declared when it began, not a
        # timetable version that was activated while it was still in flight.
        if frame.rulebook_version != self._rulebook.rulebook_version:
            events.append(
                self._make_fault(
                    FsmErrorCode.ERR_STALE_RULEBOOK_VERSION,
                    (
                        f"frame rulebook {frame.rulebook_version} != active "
                        f"{self._rulebook.rulebook_version}"
                    ),
                    working.byte_start,
                    working.byte_end,
                    working=working,
                )
            )
            return

        if frame.seq_gap > 0:
            self._seq_gaps_observed += 1
        if working.seq_no > self._last_seq:
            self._last_seq = working.seq_no
        self._frames_completed += 1
        events.append(FsmEvent(kind=FsmEventKind.FRAME_COMPLETE, frame=frame))

    def feed_tokens(self, tokens: list[TelegraphToken]) -> list[FsmEvent]:
        """Feed a batch of lexer tokens through the FSM and return emitted events."""
        events: list[FsmEvent] = []
        for token in tokens:
            if token.kind == TokenKind.START_FRAME:
                self._handle_start_frame(token, events)
            elif token.kind == TokenKind.SECTION_HEADER:
                self._handle_section_header(token, events)
            elif token.kind == TokenKind.TEXT_CONTINUATION:
                self._handle_text_continuation(token, events)
            elif token.kind == TokenKind.END_FRAME:
                self._handle_end_frame(token, events)
            elif token.kind in (TokenKind.FRAME_OVERFLOW, TokenKind.LINE_OVERFLOW):
                prior = self._working
                self._working = None
                self._state = FsmState.RESYNC
                events.append(
                    self._make_fault(
                        FsmErrorCode.ERR_FRAME_OVERFLOW,
                        token.value,
                        prior.byte_start if prior else token.byte_start,
                        token.byte_end,
                        working=prior,
                        raw_preview=token.raw_line,
                    )
                )
            elif token.kind == TokenKind.STRAY_NOISE:
                events.append(
                    self._make_fault(
                        FsmErrorCode.ERR_STRAY_PREAMBLE,
                        f"stray bytes outside ZCZC..NNNN frame: {token.value[:48]}",
                        token.byte_start,
                        token.byte_end,
                        raw_preview=token.raw_line,
                    )
                )
        return events

    def finish(self) -> list[FsmEvent]:
        """Flush any unterminated frame at wire EOF into a truncation fault."""
        events: list[FsmEvent] = []
        if self._working is not None:
            prior = self._working
            self._working = None
            self._state = FsmState.IDLE
            events.append(
                self._make_fault(
                    FsmErrorCode.ERR_TRUNCATED_FRAME,
                    f"stream ended before NNNN closed frame seq={prior.seq_no}",
                    prior.byte_start,
                    prior.byte_end,
                    working=prior,
                )
            )
        return events

    def stats(self) -> FsmStats:
        return FsmStats(
            state=self._state,
            frames_started=self._frames_started,
            frames_completed=self._frames_completed,
            frames_faulted=self._frames_faulted,
            previews_emitted=self._previews_emitted,
            last_committed_seq=self._last_seq,
            active_rulebook_version=self._rulebook.rulebook_version,
            seq_gaps_observed=self._seq_gaps_observed,
        )
