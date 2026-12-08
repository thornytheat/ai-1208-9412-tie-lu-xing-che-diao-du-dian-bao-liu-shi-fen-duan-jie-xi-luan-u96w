"""Public facade for split-equivalence testing, benchmarking, and adversarial wire fuzzing."""

from .contracts import (
    BenchmarkReport,
    EquivalenceReport,
    FuzzReport,
    PipelineDigest,
    SplitStrategy,
)
from .service import STATION_CATALOG, WireFuzzerService, split_wire_bytes

__all__ = [
    "BenchmarkReport",
    "EquivalenceReport",
    "FuzzReport",
    "PipelineDigest",
    "STATION_CATALOG",
    "SplitStrategy",
    "WireFuzzerService",
    "split_wire_bytes",
]
