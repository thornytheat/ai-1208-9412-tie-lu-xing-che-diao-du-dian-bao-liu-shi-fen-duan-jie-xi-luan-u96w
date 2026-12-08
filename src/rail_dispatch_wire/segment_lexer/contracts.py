"""Contracts for incremental railway telegraph frame lexing."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class TokenKind(str, Enum):
    """Token types emitted by the incremental telegraph wire lexer."""

    START_FRAME = "START_FRAME"
    SECTION_HEADER = "SECTION_HEADER"
    TEXT_CONTINUATION = "TEXT_CONTINUATION"
    END_FRAME = "END_FRAME"
    STRAY_NOISE = "STRAY_NOISE"
    FRAME_OVERFLOW = "FRAME_OVERFLOW"
    LINE_OVERFLOW = "LINE_OVERFLOW"


class SectionName(str, Enum):
    """Standard railway dispatch telegraph section header names."""

    CMD = "CMD"
    RULE = "RULE"
    LINE = "LINE"
    TRACK = "TRACK"
    WINDOW = "WINDOW"
    TEXT = "TEXT"


KNOWN_SECTION_HEADERS: dict[str, SectionName] = {
    "CMD:": SectionName.CMD,
    "RULE:": SectionName.RULE,
    "LINE:": SectionName.LINE,
    "TRACK:": SectionName.TRACK,
    "WINDOW:": SectionName.WINDOW,
    "TEXT:": SectionName.TEXT,
}


@dataclass(frozen=True)
class LexerLimits:
    """Bounded memory limits enforced by the incremental telegraph lexer."""

    max_line_bytes: int = 4096
    max_frame_bytes: int = 32768

    def validate(self) -> None:
        if self.max_line_bytes < 64:
            raise ValueError("max_line_bytes must be >= 64")
        if self.max_frame_bytes < self.max_line_bytes:
            raise ValueError("max_frame_bytes must be >= max_line_bytes")


@dataclass(frozen=True)
class TelegraphToken:
    """Single token emitted from the telegraph byte stream with exact byte offsets."""

    kind: TokenKind
    value: str
    byte_start: int
    byte_end: int
    section: SectionName | None = None
    repaired_chars: int = 0
    raw_line: str = ""

    def to_dict(self) -> dict[str, object]:
        return {
            "kind": self.kind.value,
            "section": self.section.value if self.section else None,
            "value": self.value,
            "byte_start": self.byte_start,
            "byte_end": self.byte_end,
            "repaired_chars": self.repaired_chars,
        }


@dataclass(frozen=True)
class LexerStats:
    """Telemetry snapshot of the incremental telegraph lexer."""

    lines_processed: int
    tokens_emitted: int
    overflows_detected: int
    stray_noise_tokens: int
    in_frame: bool
    buffered_line_chars: int

    def to_dict(self) -> dict[str, object]:
        return {
            "lines_processed": self.lines_processed,
            "tokens_emitted": self.tokens_emitted,
            "overflows_detected": self.overflows_detected,
            "stray_noise_tokens": self.stray_noise_tokens,
            "in_frame": self.in_frame,
            "buffered_line_chars": self.buffered_line_chars,
        }
