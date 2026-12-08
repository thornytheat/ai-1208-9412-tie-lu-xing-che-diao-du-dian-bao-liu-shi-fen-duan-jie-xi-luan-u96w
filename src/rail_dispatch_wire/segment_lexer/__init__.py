"""Public facade for incremental railway telegraph frame lexing."""

from .contracts import (
    KNOWN_SECTION_HEADERS,
    LexerLimits,
    LexerStats,
    SectionName,
    TelegraphToken,
    TokenKind,
)
from .service import IncrementalTelegraphLexer, unescape_telegraph_text

__all__ = [
    "IncrementalTelegraphLexer",
    "KNOWN_SECTION_HEADERS",
    "LexerLimits",
    "LexerStats",
    "SectionName",
    "TelegraphToken",
    "TokenKind",
    "unescape_telegraph_text",
]
