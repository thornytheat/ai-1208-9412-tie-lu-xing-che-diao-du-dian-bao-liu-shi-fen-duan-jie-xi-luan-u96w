"""Contracts and bounded queue types for railway bureau telegraph wire intake."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
import time


class WireStatus(str, Enum):
    """Lifecycle states of a dispatch telegraph intake wire."""

    ACTIVE = "ACTIVE"
    PAUSED = "PAUSED"
    DRAINING = "DRAINING"
    CLOSED = "CLOSED"


class RxErrorCode(str, Enum):
    """Typed intake error codes for wire registration and chunk queueing."""

    ERR_WIRE_NOT_FOUND = "ERR_WIRE_NOT_FOUND"
    ERR_WIRE_ALREADY_EXISTS = "ERR_WIRE_ALREADY_EXISTS"
    ERR_WIRE_CLOSED = "ERR_WIRE_CLOSED"
    ERR_WIRE_PAUSED = "ERR_WIRE_PAUSED"
    ERR_RX_BACKPRESSURE = "ERR_RX_BACKPRESSURE"
    ERR_CHUNK_TOO_LARGE = "ERR_CHUNK_TOO_LARGE"
    ERR_INVALID_CONFIG = "ERR_INVALID_CONFIG"


class WireIntakeError(Exception):
    """Exception raised when wire registration or chunk admission fails."""

    def __init__(self, code: RxErrorCode, message: str, wire_id: str = "") -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.wire_id = wire_id

    def to_dict(self) -> dict[str, str]:
        return {
            "code": self.code.value,
            "message": self.message,
            "wire_id": self.wire_id,
        }


@dataclass(frozen=True)
class WireConfig:
    """Bounded intake parameters for a single railway bureau telegraph wire."""

    wire_id: str
    bureau_id: str
    max_queue_bytes: int = 65536
    max_chunk_bytes: int = 16384
    high_watermark_ratio: float = 0.8

    def validate(self) -> None:
        if not self.wire_id or not self.wire_id.strip():
            raise WireIntakeError(RxErrorCode.ERR_INVALID_CONFIG, "wire_id must be non-empty")
        if not self.bureau_id or not self.bureau_id.strip():
            raise WireIntakeError(RxErrorCode.ERR_INVALID_CONFIG, "bureau_id must be non-empty")
        if self.max_queue_bytes < 64:
            raise WireIntakeError(
                RxErrorCode.ERR_INVALID_CONFIG,
                "max_queue_bytes must be at least 64 bytes",
                self.wire_id,
            )
        if self.max_chunk_bytes < 1 or self.max_chunk_bytes > self.max_queue_bytes:
            raise WireIntakeError(
                RxErrorCode.ERR_INVALID_CONFIG,
                "max_chunk_bytes must be between 1 and max_queue_bytes",
                self.wire_id,
            )
        if not (0.1 <= self.high_watermark_ratio <= 1.0):
            raise WireIntakeError(
                RxErrorCode.ERR_INVALID_CONFIG,
                "high_watermark_ratio must be within [0.1, 1.0]",
                self.wire_id,
            )


@dataclass(frozen=True)
class RawChunk:
    """Immutable raw wire chunk stamped with stream byte offsets and sequence."""

    wire_id: str
    bureau_id: str
    chunk_seq: int
    byte_offset: int
    payload: bytes
    received_monotonic: float = field(default_factory=time.monotonic)
    is_eof: bool = False

    @property
    def byte_length(self) -> int:
        return len(self.payload)


@dataclass(frozen=True)
class BackpressureEvent:
    """Audit record emitted whenever a wire rejects bytes due to queue saturation."""

    wire_id: str
    bureau_id: str
    queued_bytes: int
    attempted_bytes: int
    max_queue_bytes: int
    occurred_monotonic: float

    def to_dict(self) -> dict[str, object]:
        return {
            "wire_id": self.wire_id,
            "bureau_id": self.bureau_id,
            "queued_bytes": self.queued_bytes,
            "attempted_bytes": self.attempted_bytes,
            "max_queue_bytes": self.max_queue_bytes,
        }


@dataclass
class RxMetrics:
    """Live intake telemetry for a bureau telegraph wire."""

    wire_id: str
    bureau_id: str
    status: WireStatus = WireStatus.ACTIVE
    chunks_accepted: int = 0
    chunks_drained: int = 0
    bytes_accepted: int = 0
    bytes_drained: int = 0
    queued_bytes: int = 0
    queued_chunks: int = 0
    peak_queued_bytes: int = 0
    backpressure_rejects: int = 0
    high_watermark_hits: int = 0

    def to_dict(self) -> dict[str, object]:
        return {
            "wire_id": self.wire_id,
            "bureau_id": self.bureau_id,
            "status": self.status.value,
            "chunks_accepted": self.chunks_accepted,
            "chunks_drained": self.chunks_drained,
            "bytes_accepted": self.bytes_accepted,
            "bytes_drained": self.bytes_drained,
            "queued_bytes": self.queued_bytes,
            "queued_chunks": self.queued_chunks,
            "peak_queued_bytes": self.peak_queued_bytes,
            "backpressure_rejects": self.backpressure_rejects,
            "high_watermark_hits": self.high_watermark_hits,
        }
