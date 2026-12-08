"""Contracts for garbled half-frame quarantine and ZCZC resynchronization spooling."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class QuarantineSource(str, Enum):
    """Subsystem stage that originated a quarantine record."""

    FSM_PROTOCOL = "FSM_PROTOCOL"
    TRACK_VALIDATOR = "TRACK_VALIDATOR"
    ENCODING_BURST = "ENCODING_BURST"
    TIMETABLE_SWITCH = "TIMETABLE_SWITCH"


@dataclass(frozen=True)
class QuarantineRecord:
    """Isolated garbled half-frame, stale command, or conflicting order entry."""

    record_id: int
    wire_id: str
    bureau_id: str
    source: QuarantineSource
    error_code: str
    rulebook_version: str
    byte_start: int
    byte_end: int
    reason: str
    cmd_no: str = ""
    conflicting_cmd: str = ""
    raw_preview: str = ""
    resync_target: str = "NEXT_ZCZC"

    def to_dict(self) -> dict[str, object]:
        return {
            "record_id": self.record_id,
            "wire_id": self.wire_id,
            "bureau_id": self.bureau_id,
            "source": self.source.value,
            "error_code": self.error_code,
            "rulebook_version": self.rulebook_version,
            "byte_start": self.byte_start,
            "byte_end": self.byte_end,
            "reason": self.reason,
            "cmd_no": self.cmd_no,
            "conflicting_cmd": self.conflicting_cmd,
            "raw_preview": self.raw_preview,
            "resync_target": self.resync_target,
        }


@dataclass(frozen=True)
class ResyncAnchor:
    """Candidate ZCZC start-of-message offset discovered inside a noisy raw capture."""

    byte_offset: int
    header_preview: str
    preceded_by_noise_bytes: int

    def to_dict(self) -> dict[str, object]:
        return {
            "byte_offset": self.byte_offset,
            "header_preview": self.header_preview,
            "preceded_by_noise_bytes": self.preceded_by_noise_bytes,
        }


@dataclass(frozen=True)
class SpoolSummary:
    """Aggregated quarantine and resynchronization counters for a wire or hub."""

    total_quarantined: int
    resync_count: int
    encoding_issues_logged: int
    by_error_code: dict[str, int]
    by_source: dict[str, int]
    replay_duplicates_suppressed: int = 0

    def to_dict(self) -> dict[str, object]:
        return {
            "total_quarantined": self.total_quarantined,
            "resync_count": self.resync_count,
            "encoding_issues_logged": self.encoding_issues_logged,
            "by_error_code": dict(self.by_error_code),
            "by_source": dict(self.by_source),
            "replay_duplicates_suppressed": self.replay_duplicates_suppressed,
        }
