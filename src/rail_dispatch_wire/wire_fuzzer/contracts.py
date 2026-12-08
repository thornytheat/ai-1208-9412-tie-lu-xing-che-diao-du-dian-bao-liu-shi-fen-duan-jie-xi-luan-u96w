"""Contracts for split-equivalence testing, benchmarking, and adversarial wire fuzzing."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum


class SplitStrategy(str, Enum):
    """Chunking strategies verified for stream-parsing invariance."""

    WHOLE = "WHOLE"
    ONE_BYTE = "ONE_BYTE"
    RANDOM_CUT = "RANDOM_CUT"


@dataclass(frozen=True)
class PipelineDigest:
    """Canonical output signature produced by running a wire payload through all stages."""

    strategy: str
    chunks_fed: int
    committed_signatures: tuple[tuple[object, ...], ...]
    quarantine_signatures: tuple[tuple[object, ...], ...]
    repair_count: int

    def to_dict(self) -> dict[str, object]:
        return {
            "strategy": self.strategy,
            "chunks_fed": self.chunks_fed,
            "committed_count": len(self.committed_signatures),
            "quarantine_count": len(self.quarantine_signatures),
            "repair_count": self.repair_count,
        }


@dataclass(frozen=True)
class EquivalenceReport:
    """Result comparing WHOLE, ONE_BYTE, and RANDOM_CUT runs on the same wire bytes."""

    wire_bytes: int
    strategies_checked: tuple[str, ...]
    equivalent: bool
    committed_orders: int
    quarantined_items: int
    mismatches: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, object]:
        return {
            "wire_bytes": self.wire_bytes,
            "strategies_checked": list(self.strategies_checked),
            "equivalent": self.equivalent,
            "committed_orders": self.committed_orders,
            "quarantined_items": self.quarantined_items,
            "mismatches": list(self.mismatches),
        }


@dataclass(frozen=True)
class BenchmarkReport:
    """Throughput, latency percentile, and tracemalloc memory profile for scaled streams."""

    items: int
    total_bytes: int
    chunks_processed: int
    committed_orders: int
    elapsed_ms: float
    items_per_sec: float
    bytes_per_sec: float
    p50_chunk_us: float
    p95_chunk_us: float
    peak_memory_bytes: int
    bounded_memory_ok: bool

    def to_dict(self) -> dict[str, object]:
        return {
            "items": self.items,
            "total_bytes": self.total_bytes,
            "chunks_processed": self.chunks_processed,
            "committed_orders": self.committed_orders,
            "elapsed_ms": round(self.elapsed_ms, 3),
            "items_per_sec": round(self.items_per_sec, 2),
            "bytes_per_sec": round(self.bytes_per_sec, 2),
            "p50_chunk_us": round(self.p50_chunk_us, 2),
            "p95_chunk_us": round(self.p95_chunk_us, 2),
            "peak_memory_bytes": self.peak_memory_bytes,
            "bounded_memory_ok": self.bounded_memory_ok,
        }


@dataclass(frozen=True)
class FuzzReport:
    """Adversarial wire fuzz summary covering garbled half-frames and resync invariance."""

    rounds: int
    seed: int
    valid_orders_recovered: int
    total_quarantined: int
    resync_count: int
    split_equivalence_passed: bool
    all_invariants_passed: bool
    error_code_histogram: dict[str, int]
    failure_details: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, object]:
        return {
            "rounds": self.rounds,
            "seed": self.seed,
            "valid_orders_recovered": self.valid_orders_recovered,
            "total_quarantined": self.total_quarantined,
            "resync_count": self.resync_count,
            "split_equivalence_passed": self.split_equivalence_passed,
            "all_invariants_passed": self.all_invariants_passed,
            "error_code_histogram": dict(self.error_code_histogram),
            "failure_details": list(self.failure_details),
        }
