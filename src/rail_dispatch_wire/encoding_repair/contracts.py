"""Contracts for incremental UTF-8/BOM decoding and invalid byte run isolation."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum


class RepairReason(str, Enum):
    """Reason classification for repaired byte runs during incremental UTF-8 decoding."""

    UNEXPECTED_CONTINUATION = "UNEXPECTED_CONTINUATION"
    OVERLONG_SEQUENCE = "OVERLONG_SEQUENCE"
    SURROGATE_CODEPOINT = "SURROGATE_CODEPOINT"
    OUT_OF_RANGE_LEAD = "OUT_OF_RANGE_LEAD"
    TRUNCATED_MULTIBYTE = "TRUNCATED_MULTIBYTE"
    INVALID_CONTINUATION = "INVALID_CONTINUATION"


@dataclass(frozen=True)
class RepairIssue:
    """Exact byte-offset record for a single invalid UTF-8 maximal subpart."""

    byte_offset: int
    byte_length: int
    char_index: int
    raw_hex: str
    reason: RepairReason

    def to_dict(self) -> dict[str, object]:
        return {
            "byte_offset": self.byte_offset,
            "byte_length": self.byte_length,
            "char_index": self.char_index,
            "raw_hex": self.raw_hex,
            "reason": self.reason.value,
        }


@dataclass(frozen=True)
class CodepointSpan:
    """Mapping from one decoded character back to its exact raw wire byte span."""

    char: str
    char_index: int
    byte_start: int
    byte_end: int
    repaired: bool = False


@dataclass(frozen=True)
class DecodedBatch:
    """Incremental decoding result emitted from a single byte feed or flush call."""

    text: str
    spans: tuple[CodepointSpan, ...]
    issues: tuple[RepairIssue, ...] = field(default_factory=tuple)
    bom_stripped: bool = False
    pending_bytes: int = 0

    @property
    def repaired_count(self) -> int:
        return len(self.issues)

    def to_dict(self) -> dict[str, object]:
        return {
            "text": self.text,
            "char_count": len(self.spans),
            "repaired_count": len(self.issues),
            "bom_stripped": self.bom_stripped,
            "pending_bytes": self.pending_bytes,
            "issues": [issue.to_dict() for issue in self.issues],
        }


@dataclass(frozen=True)
class DecoderStats:
    """Cumulative byte, codepoint, and repair counters for a wire decoder."""

    total_bytes_consumed: int
    total_chars_emitted: int
    total_repairs: int
    bom_stripped: bool
    pending_bytes: int

    def to_dict(self) -> dict[str, object]:
        return {
            "total_bytes_consumed": self.total_bytes_consumed,
            "total_chars_emitted": self.total_chars_emitted,
            "total_repairs": self.total_repairs,
            "bom_stripped": self.bom_stripped,
            "pending_bytes": self.pending_bytes,
        }
