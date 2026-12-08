"""Public facade for garbled half-frame quarantine and resynchronization spooling."""

from .contracts import QuarantineRecord, QuarantineSource, ResyncAnchor, SpoolSummary
from .service import GarbledSpoolService

__all__ = [
    "GarbledSpoolService",
    "QuarantineRecord",
    "QuarantineSource",
    "ResyncAnchor",
    "SpoolSummary",
]
