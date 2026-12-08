"""Contracts for SQLite WAL railway bureau timetable and track reservation store."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
import hashlib
import json


class OrderCommitStatus(str, Enum):
    """Lifecycle states of a persisted railway dispatch track-block order."""

    ACTIVE = "ACTIVE"
    RECALLED = "RECALLED"
    ROLLED_BACK = "ROLLED_BACK"


class BureauLogErrorCode(str, Enum):
    """Typed persistence and concurrency error codes for bureau storage."""

    ERR_BUREAU_NOT_FOUND = "ERR_BUREAU_NOT_FOUND"
    ERR_REVISION_CONFLICT = "ERR_REVISION_CONFLICT"
    ERR_STALE_RULEBOOK_VERSION = "ERR_STALE_RULEBOOK_VERSION"
    ERR_TRACK_CONFLICT = "ERR_TRACK_CONFLICT"
    ERR_CMD_PAYLOAD_CONFLICT = "ERR_CMD_PAYLOAD_CONFLICT"
    ERR_ORDER_NOT_FOUND = "ERR_ORDER_NOT_FOUND"
    ERR_INVALID_ARGUMENT = "ERR_INVALID_ARGUMENT"


class BureauLogError(Exception):
    """Typed exception raised by bureau_log persistence invariants."""

    def __init__(
        self,
        code: BureauLogErrorCode,
        message: str,
        *,
        conflicting_cmd: str = "",
        expected_revision: int | None = None,
        actual_revision: int | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.conflicting_cmd = conflicting_cmd
        self.expected_revision = expected_revision
        self.actual_revision = actual_revision

    def to_dict(self) -> dict[str, object]:
        return {
            "code": self.code.value,
            "message": self.message,
            "conflicting_cmd": self.conflicting_cmd,
            "expected_revision": self.expected_revision,
            "actual_revision": self.actual_revision,
        }


@dataclass(frozen=True)
class TimetableRulebook:
    """Active dispatch timetable and validation rulebook for a railway bureau."""

    bureau_id: str
    rulebook_version: str
    revision: int
    allowed_station_prefixes: tuple[str, ...]
    min_window_minutes: int = 5
    max_window_minutes: int = 360
    max_repair_ratio: float = 0.05
    updated_at: str = ""

    def to_dict(self) -> dict[str, object]:
        return {
            "bureau_id": self.bureau_id,
            "rulebook_version": self.rulebook_version,
            "revision": self.revision,
            "allowed_station_prefixes": list(self.allowed_station_prefixes),
            "min_window_minutes": self.min_window_minutes,
            "max_window_minutes": self.max_window_minutes,
            "max_repair_ratio": self.max_repair_ratio,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True)
class OrderCommitRequest:
    """Canonical track-block dispatch command ready for atomic persistence."""

    wire_id: str
    bureau_id: str
    cmd_no: str
    seq_no: int
    rulebook_version: str
    line_name: str
    station_code: str
    track_id: str
    window_start: str
    window_end: str
    text_body: str

    @property
    def track_key(self) -> str:
        return f"{self.station_code}/{self.track_id}"

    def payload_hash(self) -> str:
        canonical = json.dumps(
            {
                "bureau_id": self.bureau_id,
                "cmd_no": self.cmd_no,
                "rulebook_version": self.rulebook_version,
                "line_name": self.line_name,
                "station_code": self.station_code,
                "track_id": self.track_id,
                "window_start": self.window_start,
                "window_end": self.window_end,
                "text_body": self.text_body,
            },
            ensure_ascii=False,
            sort_keys=True,
        )
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class CommittedOrder:
    """Persisted railway dispatch order row."""

    order_id: int
    wire_id: str
    bureau_id: str
    cmd_no: str
    seq_no: int
    rulebook_version: str
    line_name: str
    station_code: str
    track_id: str
    track_key: str
    window_start: str
    window_end: str
    text_body: str
    payload_hash: str
    status: OrderCommitStatus
    bureau_revision: int
    committed_at: str

    def to_dict(self) -> dict[str, object]:
        return {
            "order_id": self.order_id,
            "wire_id": self.wire_id,
            "bureau_id": self.bureau_id,
            "cmd_no": self.cmd_no,
            "seq_no": self.seq_no,
            "rulebook_version": self.rulebook_version,
            "line_name": self.line_name,
            "station_code": self.station_code,
            "track_id": self.track_id,
            "track_key": self.track_key,
            "window_start": self.window_start,
            "window_end": self.window_end,
            "text_body": self.text_body,
            "payload_hash": self.payload_hash,
            "status": self.status.value,
            "bureau_revision": self.bureau_revision,
            "committed_at": self.committed_at,
        }


@dataclass(frozen=True)
class CommitResult:
    """Outcome of committing a dispatch order into bureau_log."""

    order: CommittedOrder
    idempotent_replay: bool
    bureau_revision: int

    def to_dict(self) -> dict[str, object]:
        return {
            "order": self.order.to_dict(),
            "idempotent_replay": self.idempotent_replay,
            "bureau_revision": self.bureau_revision,
        }


@dataclass(frozen=True)
class RollbackAuditRecord:
    """Audit record created on timetable switch or emergency dispatch recall."""

    audit_id: int
    bureau_id: str
    from_version: str
    to_version: str
    from_revision: int
    to_revision: int
    recalled_cmd_nos: tuple[str, ...]
    reason: str
    created_at: str

    def to_dict(self) -> dict[str, object]:
        return {
            "audit_id": self.audit_id,
            "bureau_id": self.bureau_id,
            "from_version": self.from_version,
            "to_version": self.to_version,
            "from_revision": self.from_revision,
            "to_revision": self.to_revision,
            "recalled_cmd_nos": list(self.recalled_cmd_nos),
            "reason": self.reason,
            "created_at": self.created_at,
        }
