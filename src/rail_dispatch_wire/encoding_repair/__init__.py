"""Public facade for incremental UTF-8 / BOM repair decoding."""

from .contracts import CodepointSpan, DecodedBatch, DecoderStats, RepairIssue, RepairReason
from .service import IncrementalUtf8RepairDecoder, REPLACEMENT_CHAR

__all__ = [
    "CodepointSpan",
    "DecodedBatch",
    "DecoderStats",
    "IncrementalUtf8RepairDecoder",
    "REPLACEMENT_CHAR",
    "RepairIssue",
    "RepairReason",
]
