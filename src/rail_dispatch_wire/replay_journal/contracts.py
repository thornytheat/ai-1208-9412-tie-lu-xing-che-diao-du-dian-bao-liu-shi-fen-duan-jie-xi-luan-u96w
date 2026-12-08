"""Contracts for durable replay checkpoints and resend-boundary arbitration."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class ReplayDisposition(str, Enum):
    """Classification of an incoming byte span relative to the durable checkpoint."""

    NEW_BYTES = "NEW_BYTES"
    REPLAY_DUPLICATE = "REPLAY_DUPLICATE"
    REPLAY_HALF_FRAME = "REPLAY_HALF_FRAME"


@dataclass(frozen=True)
class ReplayBoundary:
    """Exact split of a resend chunk into replayed prefix and genuinely new suffix."""

    stream_offset: int
    chunk_length: int
    durable_offset: int
    replay_length: int
    new_length: int
    half_frame_offset: int
    half_frame_length: int
    disposition: ReplayDisposition
    gap_bytes: int = 0

    @property
    def new_offset(self) -> int:
        return self.stream_offset + self.replay_length

    def to_dict(self) -> dict[str, object]:
        return {
            "stream_offset": self.stream_offset,
            "chunk_length": self.chunk_length,
            "durable_offset": self.durable_offset,
            "replay_length": self.replay_length,
            "new_length": self.new_length,
            "half_frame_offset": self.half_frame_offset,
            "half_frame_length": self.half_frame_length,
            "disposition": self.disposition.value,
            "gap_bytes": self.gap_bytes,
            "new_offset": self.new_offset,
        }


@dataclass(frozen=True)
class WireCheckpoint:
    """Durable resumption state for one wire persisted in bureau_log SQLite WAL."""

    wire_id: str
    bureau_id: str
    durable_offset: int
    half_frame_prefix: bytes
    half_frame_offset: int
    frame_start_offset: int
    in_flight_rulebook_version: str
    in_flight_seq: int
    last_seq: int
    frames_completed: int
    frames_faulted: int

    @property
    def has_half_frame(self) -> bool:
        return bool(self.half_frame_prefix)

    def to_dict(self) -> dict[str, object]:
        return {
            "wire_id": self.wire_id,
            "bureau_id": self.bureau_id,
            "durable_offset": self.durable_offset,
            "half_frame_offset": self.half_frame_offset,
            "half_frame_length": len(self.half_frame_prefix),
            "frame_start_offset": self.frame_start_offset,
            "in_flight_rulebook_version": self.in_flight_rulebook_version,
            "in_flight_seq": self.in_flight_seq,
            "last_seq": self.last_seq,
            "frames_completed": self.frames_completed,
            "frames_faulted": self.frames_faulted,
        }
