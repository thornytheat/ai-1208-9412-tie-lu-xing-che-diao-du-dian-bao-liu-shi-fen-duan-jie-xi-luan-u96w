"""Contracts for the railway dispatch telegraph state machine."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum

from ..segment_lexer.contracts import SectionName


class FsmState(str, Enum):
    """Finite state machine states for a dispatch telegraph wire."""

    IDLE = "IDLE"
    HEADER = "HEADER"
    SECTIONS = "SECTIONS"
    BODY = "BODY"
    RESYNC = "RESYNC"


class FsmEventKind(str, Enum):
    """Event kinds emitted by OrderWireFsm."""

    FRAME_PREVIEW = "FRAME_PREVIEW"
    FRAME_COMPLETE = "FRAME_COMPLETE"
    FRAME_FAULT = "FRAME_FAULT"


class FsmErrorCode(str, Enum):
    """Typed structural and protocol fault codes for telegraph frames."""

    ERR_INVALID_SEQ_HEADER = "ERR_INVALID_SEQ_HEADER"
    ERR_SEQ_REGRESSION = "ERR_SEQ_REGRESSION"
    ERR_MISSING_TERMINATOR = "ERR_MISSING_TERMINATOR"
    ERR_TRUNCATED_FRAME = "ERR_TRUNCATED_FRAME"
    ERR_INCOMPLETE_SECTIONS = "ERR_INCOMPLETE_SECTIONS"
    ERR_DUPLICATE_SECTION = "ERR_DUPLICATE_SECTION"
    ERR_INVALID_SECTION_ORDER = "ERR_INVALID_SECTION_ORDER"
    ERR_FRAME_OVERFLOW = "ERR_FRAME_OVERFLOW"
    ERR_GARBLED_ENCODING = "ERR_GARBLED_ENCODING"
    ERR_STALE_RULEBOOK_VERSION = "ERR_STALE_RULEBOOK_VERSION"
    ERR_STRAY_PREAMBLE = "ERR_STRAY_PREAMBLE"


REQUIRED_SECTIONS: frozenset[SectionName] = frozenset(
    {
        SectionName.CMD,
        SectionName.RULE,
        SectionName.LINE,
        SectionName.TRACK,
        SectionName.WINDOW,
    }
)


@dataclass(frozen=True)
class ParsedDispatchFrame:
    """Structurally validated telegraph frame (preview or complete)."""

    wire_id: str
    bureau_id: str
    seq_no: int
    cmd_no: str
    rulebook_version: str
    line_name: str
    track_raw: str
    window_raw: str
    text_body: str
    byte_start: int
    byte_end: int
    repaired_chars: int
    total_chars: int
    complete: bool
    seq_gap: int = 0

    @property
    def repair_ratio(self) -> float:
        if self.total_chars <= 0:
            return 0.0
        return self.repaired_chars / float(self.total_chars)

    def to_dict(self) -> dict[str, object]:
        return {
            "wire_id": self.wire_id,
            "bureau_id": self.bureau_id,
            "seq_no": self.seq_no,
            "cmd_no": self.cmd_no,
            "rulebook_version": self.rulebook_version,
            "line_name": self.line_name,
            "track_raw": self.track_raw,
            "window_raw": self.window_raw,
            "text_body": self.text_body,
            "byte_start": self.byte_start,
            "byte_end": self.byte_end,
            "repaired_chars": self.repaired_chars,
            "repair_ratio": round(self.repair_ratio, 6),
            "complete": self.complete,
            "seq_gap": self.seq_gap,
        }


@dataclass(frozen=True)
class FrameFault:
    """Structured fault descriptor emitted when a telegraph frame breaks invariants."""

    wire_id: str
    bureau_id: str
    error_code: FsmErrorCode
    reason: str
    byte_start: int
    byte_end: int
    rulebook_version: str = ""
    seq_no: int | None = None
    cmd_no: str = ""
    raw_preview: str = ""

    def to_dict(self) -> dict[str, object]:
        return {
            "wire_id": self.wire_id,
            "bureau_id": self.bureau_id,
            "error_code": self.error_code.value,
            "reason": self.reason,
            "byte_start": self.byte_start,
            "byte_end": self.byte_end,
            "rulebook_version": self.rulebook_version,
            "seq_no": self.seq_no,
            "cmd_no": self.cmd_no,
            "raw_preview": self.raw_preview,
        }


@dataclass(frozen=True)
class FsmEvent:
    """Single output event from feeding tokens into OrderWireFsm."""

    kind: FsmEventKind
    frame: ParsedDispatchFrame | None = None
    fault: FrameFault | None = None


@dataclass
class FsmStats:
    """Operational telemetry counters for a wire FSM."""

    state: FsmState = FsmState.IDLE
    frames_started: int = 0
    frames_completed: int = 0
    frames_faulted: int = 0
    previews_emitted: int = 0
    last_committed_seq: int = 0
    active_rulebook_version: str = ""
    seq_gaps_observed: int = 0
    notes: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, object]:
        return {
            "state": self.state.value,
            "frames_started": self.frames_started,
            "frames_completed": self.frames_completed,
            "frames_faulted": self.frames_faulted,
            "previews_emitted": self.previews_emitted,
            "last_committed_seq": self.last_committed_seq,
            "active_rulebook_version": self.active_rulebook_version,
            "seq_gaps_observed": self.seq_gaps_observed,
        }
