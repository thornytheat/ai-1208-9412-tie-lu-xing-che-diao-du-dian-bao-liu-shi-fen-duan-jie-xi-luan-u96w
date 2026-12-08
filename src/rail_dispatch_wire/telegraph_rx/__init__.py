"""Public facade for bounded multi-bureau railway telegraph wire intake."""

from .contracts import (
    BackpressureEvent,
    RawChunk,
    RxErrorCode,
    RxMetrics,
    WireConfig,
    WireIntakeError,
    WireStatus,
)
from .service import BureauWireQueue, TelegraphRxHub

__all__ = [
    "BackpressureEvent",
    "BureauWireQueue",
    "RawChunk",
    "RxErrorCode",
    "RxMetrics",
    "TelegraphRxHub",
    "WireConfig",
    "WireIntakeError",
    "WireStatus",
]
