"""Public facade for the railway dispatch telegraph state machine."""

from .contracts import (
    FrameFault,
    FsmErrorCode,
    FsmEvent,
    FsmEventKind,
    FsmState,
    FsmStats,
    ParsedDispatchFrame,
    REQUIRED_SECTIONS,
)
from .service import OrderWireFsm

__all__ = [
    "FrameFault",
    "FsmErrorCode",
    "FsmEvent",
    "FsmEventKind",
    "FsmState",
    "FsmStats",
    "OrderWireFsm",
    "ParsedDispatchFrame",
    "REQUIRED_SECTIONS",
]
