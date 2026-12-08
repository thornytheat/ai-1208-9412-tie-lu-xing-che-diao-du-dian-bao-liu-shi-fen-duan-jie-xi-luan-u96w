"""Chunk-split equivalence verifier, tracemalloc benchmarker, and garbled-wire fuzzer."""

from __future__ import annotations

from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path
import random
import tempfile
import time
import tracemalloc

from ..bureau_log import BureauLogStore
from ..encoding_repair import IncrementalUtf8RepairDecoder
from ..garbled_spool import GarbledSpoolService
from ..order_wire_fsm import FsmEventKind, OrderWireFsm
from ..segment_lexer import IncrementalTelegraphLexer, LexerLimits
from ..telegraph_rx import TelegraphRxHub, WireConfig
from ..track_validator import TrackOrderValidator, ValidationAction
from .contracts import (
    BenchmarkReport,
    EquivalenceReport,
    FuzzReport,
    PipelineDigest,
    SplitStrategy,
)

STATION_CATALOG: tuple[tuple[str, str, str], ...] = (
    ("BJN", "京沪高铁/北京南站-廊坊站", "G01"),
    ("ZZD", "京广高铁/郑州东站-许昌东站", "G03"),
    ("SHH", "沪宁城际/上海虹桥站-昆山南站", "UP2"),
    ("SYB", "京哈线/沈阳北站-铁岭西站", "DN4"),
    ("WHN", "武广高铁/武汉站-咸宁北站", "G06"),
)


def split_wire_bytes(
    raw: bytes,
    strategy: SplitStrategy,
    *,
    seed: int = 0,
    max_chunk: int = 19,
) -> list[bytes]:
    """Partition raw bytes according to the requested chunk-splitting strategy."""
    if not raw:
        return []
    if strategy == SplitStrategy.WHOLE:
        return [raw]
    if strategy == SplitStrategy.ONE_BYTE:
        return [raw[i : i + 1] for i in range(len(raw))]
    rng = random.Random(seed)
    chunks: list[bytes] = []
    pos = 0
    total = len(raw)
    while pos < total:
        step = rng.randint(1, max(1, max_chunk))
        chunks.append(raw[pos : pos + step])
        pos += step
    return chunks


def _percentile(sorted_values: list[float], pct: float) -> float:
    if not sorted_values:
        return 0.0
    idx = min(len(sorted_values) - 1, max(0, int(round((pct / 100.0) * (len(sorted_values) - 1)))))
    return sorted_values[idx]


class WireFuzzerService:
    """Executes chunk-split invariance checks, benchmarks, and garbled-frame fuzz suites."""

    def __init__(self, *, bureau_id: str = "BJ-BUREAU", rulebook_version: str = "TT-2026Q4-V1") -> None:
        self._bureau_id = bureau_id
        self._rulebook_version = rulebook_version
        self._prefixes = ("BJ", "ZZ", "SH", "SY", "WH")

    def build_synthetic_wire(
        self,
        frame_count: int,
        *,
        include_bom: bool = True,
        mixed_eol: bool = True,
        start_seq: int = 1,
    ) -> bytes:
        """Build a valid multi-frame dispatch telegraph wire with CJK names and escapes."""
        base_dt = datetime(2026, 11, 1, 0, 0)
        parts: list[bytes] = []
        if include_bom:
            parts.append(b"\xef\xbb\xbf")
        for idx in range(frame_count):
            seq_no = start_seq + idx
            station, line_name, track_base = STATION_CATALOG[idx % len(STATION_CATALOG)]
            track_id = f"{track_base}-{idx % 12}"
            slot_offset = (idx // len(STATION_CATALOG)) * 30
            win_start = base_dt + timedelta(minutes=slot_offset)
            win_end = win_start + timedelta(minutes=20)
            eol = "\r\n" if (not mixed_eol or idx % 2 == 0) else "\n"
            cmd_no = f"CMD-{seq_no:05d}"
            escaped_line = line_name.replace("/", "\\/")
            frame_text = (
                f"ZCZC {seq_no:04d}{eol}"
                f"CMD: {cmd_no}{eol}"
                f"RULE: {self._rulebook_version}{eol}"
                f"LINE: {escaped_line}{eol}"
                f"TRACK: {station}/{track_id}{eol}"
                f"WINDOW: {win_start.strftime('%Y-%m-%d %H:%M')}..{win_end.strftime('%Y-%m-%d %H:%M')}{eol}"
                f"TEXT: 封锁{station}站{track_id}股道\\/接触网巡检\\\\作业单{seq_no}{eol}"
                f"接触网停电确认完成{eol}"
                f"NNNN{eol}"
            )
            parts.append(frame_text.encode("utf-8"))
        return b"".join(parts)

    def _run_chunks(
        self,
        chunks: list[bytes],
        label: str,
        *,
        max_queue_bytes: int = 262144,
        max_frame_bytes: int = 32768,
    ) -> PipelineDigest:
        with tempfile.TemporaryDirectory(prefix="rail_fuzz_") as tmp_dir:
            store = BureauLogStore(Path(tmp_dir) / "bureau.sqlite3")
            try:
                rulebook = store.register_timetable(
                    self._bureau_id,
                    self._rulebook_version,
                    self._prefixes,
                )
                rx = TelegraphRxHub()
                wire_id = "wire-harness"
                max_chunk = max((len(c) for c in chunks), default=1)
                queue_limit = max(max_queue_bytes, max_chunk + 64)
                rx.register_wire(
                    WireConfig(
                        wire_id=wire_id,
                        bureau_id=self._bureau_id,
                        max_queue_bytes=queue_limit,
                        max_chunk_bytes=max(1, max_chunk),
                    )
                )
                decoder = IncrementalUtf8RepairDecoder(strip_leading_bom=True)
                lexer = IncrementalTelegraphLexer(
                    LexerLimits(max_line_bytes=4096, max_frame_bytes=max_frame_bytes)
                )
                fsm = OrderWireFsm(wire_id, self._bureau_id, rulebook)
                validator = TrackOrderValidator(store)
                spool = GarbledSpoolService(store)

                def _consume_events(events: list[object]) -> None:
                    for ev in events:
                        if ev.kind == FsmEventKind.FRAME_PREVIEW and ev.frame is not None:
                            validator.arbitrate_preview(ev.frame)
                        elif ev.kind == FsmEventKind.FRAME_COMPLETE and ev.frame is not None:
                            outcome = validator.validate_and_commit(ev.frame)
                            if outcome.action == ValidationAction.QUARANTINE:
                                spool.isolate_validation_rejection(outcome)
                        elif ev.kind == FsmEventKind.FRAME_FAULT and ev.fault is not None:
                            spool.isolate_fsm_fault(ev.fault)

                for raw_chunk in chunks:
                    rx.push(wire_id, raw_chunk)
                    for queued in rx.drain(wire_id):
                        decoded = decoder.feed(queued.payload)
                        spool.record_encoding_issues(
                            wire_id,
                            self._bureau_id,
                            rulebook.rulebook_version,
                            decoded.issues,
                            burst_threshold=999999,
                        )
                        tokens = lexer.feed(decoded)
                        _consume_events(fsm.feed_tokens(tokens))

                flushed = decoder.flush()
                _consume_events(fsm.feed_tokens(lexer.feed(flushed)))
                _consume_events(fsm.feed_tokens(lexer.finish()))
                _consume_events(fsm.finish())

                committed_sigs = tuple(
                    (
                        o.cmd_no,
                        o.seq_no,
                        o.rulebook_version,
                        o.line_name,
                        o.track_key,
                        o.window_start,
                        o.window_end,
                        o.text_body,
                    )
                    for o in store.list_orders(wire_id=wire_id)
                )
                quarantine_sigs = tuple(
                    (q.error_code, q.byte_start, q.byte_end, q.cmd_no)
                    for q in spool.list_records(wire_id=wire_id)
                )
                return PipelineDigest(
                    strategy=label,
                    chunks_fed=len(chunks),
                    committed_signatures=committed_sigs,
                    quarantine_signatures=quarantine_sigs,
                    repair_count=decoder.stats().total_repairs,
                )
            finally:
                store.close()

    def verify_split_equivalence(
        self,
        raw_wire: bytes,
        *,
        seeds: tuple[int, ...] = (7, 19, 42),
    ) -> EquivalenceReport:
        """Verify WHOLE == ONE_BYTE == RANDOM_CUT(seeds) across all pipeline outputs."""
        baseline = self._run_chunks(split_wire_bytes(raw_wire, SplitStrategy.WHOLE), "WHOLE")
        strategies = ["WHOLE"]
        mismatches: list[str] = []

        one_byte = self._run_chunks(split_wire_bytes(raw_wire, SplitStrategy.ONE_BYTE), "ONE_BYTE")
        strategies.append("ONE_BYTE")
        if one_byte.committed_signatures != baseline.committed_signatures:
            mismatches.append("ONE_BYTE committed orders diverged from WHOLE")
        if one_byte.quarantine_signatures != baseline.quarantine_signatures:
            mismatches.append("ONE_BYTE quarantine records diverged from WHOLE")
        if one_byte.repair_count != baseline.repair_count:
            mismatches.append(
                f"ONE_BYTE repair_count {one_byte.repair_count} != WHOLE {baseline.repair_count}"
            )

        for seed in seeds:
            label = f"RANDOM_CUT(seed={seed})"
            strategies.append(label)
            digest = self._run_chunks(
                split_wire_bytes(raw_wire, SplitStrategy.RANDOM_CUT, seed=seed, max_chunk=17),
                label,
            )
            if digest.committed_signatures != baseline.committed_signatures:
                mismatches.append(f"{label} committed orders diverged from WHOLE")
            if digest.quarantine_signatures != baseline.quarantine_signatures:
                mismatches.append(f"{label} quarantine records diverged from WHOLE")
            if digest.repair_count != baseline.repair_count:
                mismatches.append(
                    f"{label} repair_count {digest.repair_count} != WHOLE {baseline.repair_count}"
                )

        return EquivalenceReport(
            wire_bytes=len(raw_wire),
            strategies_checked=tuple(strategies),
            equivalent=not mismatches,
            committed_orders=len(baseline.committed_signatures),
            quarantined_items=len(baseline.quarantine_signatures),
            mismatches=tuple(mismatches),
        )

    def run_benchmark(self, *, items: int = 1500, chunk_size: int = 256) -> BenchmarkReport:
        """Measure throughput, P50/P95 chunk latency, and tracemalloc peak memory."""
        raw_wire = self.build_synthetic_wire(items, include_bom=True, mixed_eol=True)
        chunks = [raw_wire[i : i + chunk_size] for i in range(0, len(raw_wire), chunk_size)]
        latencies_us: list[float] = []

        tracemalloc.start()
        t_start = time.perf_counter()
        committed_count = 0
        try:
            with tempfile.TemporaryDirectory(prefix="rail_bench_") as tmp_dir:
                store = BureauLogStore(Path(tmp_dir) / "bench.sqlite3")
                try:
                    rulebook = store.register_timetable(
                        self._bureau_id,
                        self._rulebook_version,
                        self._prefixes,
                    )
                    rx = TelegraphRxHub()
                    wire_id = "wire-bench"
                    rx.register_wire(
                        WireConfig(
                            wire_id=wire_id,
                            bureau_id=self._bureau_id,
                            max_queue_bytes=max(4096, chunk_size * 4),
                            max_chunk_bytes=max(256, chunk_size),
                        )
                    )
                    decoder = IncrementalUtf8RepairDecoder(strip_leading_bom=True)
                    lexer = IncrementalTelegraphLexer()
                    fsm = OrderWireFsm(wire_id, self._bureau_id, rulebook)
                    validator = TrackOrderValidator(store)

                    for chunk in chunks:
                        c0 = time.perf_counter()
                        rx.push(wire_id, chunk)
                        for queued in rx.drain(wire_id):
                            decoded = decoder.feed(queued.payload)
                            tokens = lexer.feed(decoded)
                            for ev in fsm.feed_tokens(tokens):
                                if ev.kind == FsmEventKind.FRAME_PREVIEW and ev.frame is not None:
                                    validator.arbitrate_preview(ev.frame)
                                elif ev.kind == FsmEventKind.FRAME_COMPLETE and ev.frame is not None:
                                    out = validator.validate_and_commit(ev.frame)
                                    if out.action == ValidationAction.COMMIT_EMIT:
                                        committed_count += 1
                        latencies_us.append((time.perf_counter() - c0) * 1_000_000.0)

                    flushed = decoder.flush()
                    for ev in fsm.feed_tokens(lexer.feed(flushed)) + fsm.feed_tokens(lexer.finish()) + fsm.finish():
                        if ev.kind == FsmEventKind.FRAME_COMPLETE and ev.frame is not None:
                            out = validator.validate_and_commit(ev.frame)
                            if out.action == ValidationAction.COMMIT_EMIT:
                                committed_count += 1
                finally:
                    store.close()
        finally:
            _, peak_bytes = tracemalloc.get_traced_memory()
            tracemalloc.stop()

        elapsed_s = max(1e-6, time.perf_counter() - t_start)
        latencies_us.sort()
        # Bounded memory budget: peak memory must stay well under 32 MiB for compact bench.
        bounded_ok = peak_bytes < 32 * 1024 * 1024
        return BenchmarkReport(
            items=items,
            total_bytes=len(raw_wire),
            chunks_processed=len(chunks),
            committed_orders=committed_count,
            elapsed_ms=elapsed_s * 1000.0,
            items_per_sec=items / elapsed_s,
            bytes_per_sec=len(raw_wire) / elapsed_s,
            p50_chunk_us=_percentile(latencies_us, 50.0),
            p95_chunk_us=_percentile(latencies_us, 95.0),
            peak_memory_bytes=peak_bytes,
            bounded_memory_ok=bounded_ok,
        )

    def build_adversarial_wire(self, *, rounds: int = 8, seed: int = 2026) -> bytes:
        """Assemble a noisy telegraph stream mixing valid orders and injected faults."""
        rng = random.Random(seed)
        parts: list[bytes] = [b"\xef\xbb\xbf", b"\xff\xfeNOISE-PREAMBLE\r\n"]
        seq = 1
        base_dt = datetime(2026, 12, 1, 8, 0)

        for r in range(rounds):
            station, line_name, track_base = STATION_CATALOG[r % len(STATION_CATALOG)]
            start_dt = base_dt + timedelta(hours=r)
            end_dt = start_dt + timedelta(minutes=30)

            # 1. Valid frame with CJK station names and escaped slashes.
            escaped_line = line_name.replace("/", "\\/")
            valid = (
                f"ZCZC {seq:04d}\r\n"
                f"CMD: ADV-OK-{r:03d}\r\n"
                f"RULE: {self._rulebook_version}\r\n"
                f"LINE: {escaped_line}\r\n"
                f"TRACK: {station}/{track_base}\r\n"
                f"WINDOW: {start_dt.strftime('%Y-%m-%d %H:%M')}..{end_dt.strftime('%Y-%m-%d %H:%M')}\r\n"
                f"TEXT: 正常封锁命令{r}\\/区段安全确认\r\n"
                f"NNNN\r\n"
            ).encode("utf-8")
            parts.append(valid)
            seq += 1

            # 2. Half-frame missing NNNN interrupted immediately by next ZCZC.
            half_frame = (
                f"ZCZC {seq:04d}\r\n"
                f"CMD: ADV-HALF-{r:03d}\r\n"
                f"RULE: {self._rulebook_version}\r\n"
                f"LINE: 线路中断半包\r\n"
            ).encode("utf-8")
            parts.append(half_frame)
            seq += 1

            # 3. Conflicting track occupation overlapping valid order above.
            conflict = (
                f"ZCZC {seq:04d}\n"
                f"CMD: ADV-CONF-{r:03d}\n"
                f"RULE: {self._rulebook_version}\n"
                f"LINE: {line_name}\n"
                f"TRACK: {station}/{track_base}\n"
                f"WINDOW: {(start_dt + timedelta(minutes=10)).strftime('%Y-%m-%d %H:%M')}.."
                f"{(end_dt + timedelta(minutes=10)).strftime('%Y-%m-%d %H:%M')}\n"
                f"TEXT: 冲突股道封锁\n"
                f"NNNN\n"
            ).encode("utf-8")
            parts.append(conflict)
            seq += 1

            # 4. Garbled UTF-8 bytes in critical TRACK/CMD section + stale rulebook frame.
            bad_bytes = bytes(rng.choice([0x80, 0xC0, 0xED, 0xF5, 0xFF]) for _ in range(4))
            garbled = (
                f"ZCZC {seq:04d}\r\n"
                f"CMD: ADV-BAD-{r:03d}\r\n".encode("utf-8")
                + b"RULE: "
                + self._rulebook_version.encode("utf-8")
                + b"\r\nLINE: "
                + bad_bytes
                + b"\r\nTRACK: "
                + station.encode("utf-8")
                + b"/"
                + bad_bytes[:2]
                + b"G9\r\nWINDOW: "
                + start_dt.strftime("%Y-%m-%d %H:%M").encode("utf-8")
                + b".."
                + end_dt.strftime("%Y-%m-%d %H:%M").encode("utf-8")
                + b"\r\nTEXT: garbled\r\nNNNN\r\n"
            )
            parts.append(garbled)
            seq += 1

            stale = (
                f"ZCZC {seq:04d}\r\n"
                f"CMD: ADV-STALE-{r:03d}\r\n"
                f"RULE: TT-OLD-V0\r\n"
                f"LINE: {line_name}\r\n"
                f"TRACK: {station}/G99\r\n"
                f"WINDOW: {start_dt.strftime('%Y-%m-%d %H:%M')}..{end_dt.strftime('%Y-%m-%d %H:%M')}\r\n"
                f"TEXT: 过期运行图命令\r\n"
                f"NNNN\r\n"
            ).encode("utf-8")
            parts.append(stale)
            seq += 1

        # 5. Trailing truncated frame at EOF without NNNN.
        parts.append(
            f"ZCZC {seq:04d}\r\nCMD: ADV-EOF\r\nRULE: {self._rulebook_version}\r\n".encode("utf-8")
        )
        return b"".join(parts)

    def run_adversarial_fuzz(self, *, rounds: int = 8, seed: int = 2026) -> FuzzReport:
        """Run garbled-wire resilience checks and verify 1-byte/random-cut equivalence."""
        raw_wire = self.build_adversarial_wire(rounds=rounds, seed=seed)
        eq = self.verify_split_equivalence(raw_wire, seeds=(seed, seed + 11))
        digest = self._run_chunks(split_wire_bytes(raw_wire, SplitStrategy.RANDOM_CUT, seed=seed), "FUZZ")
        histogram = Counter(item[0] for item in digest.quarantine_signatures)

        failures: list[str] = []
        if not eq.equivalent:
            failures.extend(eq.mismatches)
        if len(digest.committed_signatures) != rounds:
            failures.append(
                f"expected {rounds} recovered valid orders, got {len(digest.committed_signatures)}"
            )
        expected_codes = (
            "ERR_MISSING_TERMINATOR",
            "ERR_TRACK_CONFLICT",
            "ERR_GARBLED_ENCODING",
            "ERR_STALE_RULEBOOK_VERSION",
            "ERR_TRUNCATED_FRAME",
        )
        for code in expected_codes:
            if histogram.get(code, 0) < 1:
                failures.append(f"missing expected quarantine code {code}")

        resync_codes = {
            "ERR_MISSING_TERMINATOR",
            "ERR_TRUNCATED_FRAME",
            "ERR_GARBLED_ENCODING",
            "ERR_STRAY_PREAMBLE",
        }
        resync_count = sum(cnt for code, cnt in histogram.items() if code in resync_codes)
        return FuzzReport(
            rounds=rounds,
            seed=seed,
            valid_orders_recovered=len(digest.committed_signatures),
            total_quarantined=len(digest.quarantine_signatures),
            resync_count=resync_count,
            split_equivalence_passed=eq.equivalent,
            all_invariants_passed=not failures,
            error_code_histogram=dict(sorted(histogram.items())),
            failure_details=tuple(failures),
        )
