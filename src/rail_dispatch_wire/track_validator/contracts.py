"""Contracts for early-emit arbitration and railway track-block validation."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum

from ..bureau_log.contracts import CommittedOrder


class ValidationAction(str, Enum):
    """Arbitration verdict produced by TrackOrderValidator."""

    HOLD_PREVIEW = "HOLD_PREVIEW"
    COMMIT_EMIT = "COMMIT_EMIT"
    QUARANTINE = "QUARANTINE"


class ValidationErrorCode(str, Enum):
    """Typed domain validation error codes for railway track-block orders."""

    ERR_EARLY_EMIT_BLOCKED = "ERR_EARLY_EMIT_BLOCKED"
    ERR_STALE_RULEBOOK_VERSION = "ERR_STALE_RULEBOOK_VERSION"
    ERR_INVALID_CMD_FORMAT = "ERR_INVALID_CMD_FORMAT"
    ERR_INVALID_TRACK_CODE = "ERR_INVALID_TRACK_CODE"
    ERR_INVALID_WINDOW = "ERR_INVALID_WINDOW"
    ERR_TRACK_CONFLICT = "ERR_TRACK_CONFLICT"
    ERR_CMD_PAYLOAD_CONFLICT = "ERR_CMD_PAYLOAD_CONFLICT"
    ERR_REVISION_CONFLICT = "ERR_REVISION_CONFLICT"
    ERR_BUREAU_NOT_FOUND = "ERR_BUREAU_NOT_FOUND"


@dataclass(frozen=True)
class ParsedTrackSpec:
    """Validated station code and track identifier extracted from TRACK: section."""

    station_code: str
    track_id: str

    @property
    def track_key(self) -> str:
        return f"{self.station_code}/{self.track_id}"


@dataclass(frozen=True)
class ParsedWindowSpec:
    """Validated track-block time window with canonical UTC-like strings and duration."""

    window_start: str
    window_end: str
    duration_minutes: int


@dataclass(frozen=True)
class PreviewAdvisory:
    """Non-executable metadata preview buffered prior to NNNN frame completion."""

    wire_id: str
    bureau_id: str
    cmd_no: str
    seq_no: int
    rulebook_version: str
    precheck_ok: bool
    advisory_note: str

    def to_dict(self) -> dict[str, object]:
        return {
            "wire_id": self.wire_id,
            "bureau_id": self.bureau_id,
            "cmd_no": self.cmd_no,
            "seq_no": self.seq_no,
            "rulebook_version": self.rulebook_version,
            "precheck_ok": self.precheck_ok,
            "advisory_note": self.advisory_note,
        }


@dataclass(frozen=True)
class ValidationOutcome:
    """Result of validating and arbitrating a preview or completed dispatch frame."""

    action: ValidationAction
    wire_id: str
    bureau_id: str
    cmd_no: str
    rulebook_version: str
    byte_start: int
    byte_end: int
    committed_order: CommittedOrder | None = None
    idempotent_replay: bool = False
    preview: PreviewAdvisory | None = None
    error_code: ValidationErrorCode | None = None
    reason: str = ""
    conflicting_cmd: str = ""

    def to_dict(self) -> dict[str, object]:
        return {
            "action": self.action.value,
            "wire_id": self.wire_id,
            "bureau_id": self.bureau_id,
            "cmd_no": self.cmd_no,
            "rulebook_version": self.rulebook_version,
            "byte_start": self.byte_start,
            "byte_end": self.byte_end,
            "committed_order": self.committed_order.to_dict() if self.committed_order else None,
            "idempotent_replay": self.idempotent_replay,
            "preview": self.preview.to_dict() if self.preview else None,
            "error_code": self.error_code.value if self.error_code else None,
            "reason": self.reason,
            "conflicting_cmd": self.conflicting_cmd,
        }
