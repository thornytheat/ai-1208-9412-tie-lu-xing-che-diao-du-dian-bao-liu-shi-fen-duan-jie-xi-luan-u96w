"""Unit tests for wire_fuzzer split equivalence, benchmarking, and adversarial fuzzing."""

from __future__ import annotations

import unittest

from rail_dispatch_wire.wire_fuzzer import (
    SplitStrategy,
    WireFuzzerService,
    split_wire_bytes,
)


class TestWireFuzzer(unittest.TestCase):
    """Verifies 1-byte/random-cut/whole equivalence, tracemalloc bench, and garbled fuzzing."""

    def test_split_wire_bytes_reconstructs_exact_payload(self) -> None:
        raw = "ZCZC 0001\r\nLINE: 北京南站-上海虹桥站\r\nNNNN\r\n".encode("utf-8")
        self.assertEqual(b"".join(split_wire_bytes(raw, SplitStrategy.WHOLE)), raw)
        one = split_wire_bytes(raw, SplitStrategy.ONE_BYTE)
        self.assertEqual(len(one), len(raw))
        self.assertEqual(b"".join(one), raw)
        rand_chunks = split_wire_bytes(raw, SplitStrategy.RANDOM_CUT, seed=17, max_chunk=9)
        self.assertEqual(b"".join(rand_chunks), raw)

    def test_valid_multi_frame_wire_passes_split_equivalence(self) -> None:
        fuzzer = WireFuzzerService()
        raw = fuzzer.build_synthetic_wire(12, include_bom=True, mixed_eol=True)
        eq = fuzzer.verify_split_equivalence(raw, seeds=(3, 11, 29))
        self.assertTrue(eq.equivalent, eq.mismatches)
        self.assertEqual(eq.committed_orders, 12)
        self.assertEqual(eq.quarantined_items, 0)

    def test_adversarial_garbled_wire_passes_split_equivalence(self) -> None:
        fuzzer = WireFuzzerService()
        raw = fuzzer.build_adversarial_wire(rounds=4, seed=101)
        eq = fuzzer.verify_split_equivalence(raw, seeds=(5, 23))
        self.assertTrue(eq.equivalent, eq.mismatches)
        self.assertEqual(eq.committed_orders, 4)
        self.assertGreater(eq.quarantined_items, 12)

    def test_run_adversarial_fuzz_verifies_all_invariants(self) -> None:
        fuzzer = WireFuzzerService()
        report = fuzzer.run_adversarial_fuzz(rounds=5, seed=2026)
        self.assertTrue(report.all_invariants_passed, report.failure_details)
        self.assertTrue(report.split_equivalence_passed)
        self.assertEqual(report.valid_orders_recovered, 5)
        self.assertGreaterEqual(report.resync_count, 10)
        self.assertIn("ERR_MISSING_TERMINATOR", report.error_code_histogram)
        self.assertIn("ERR_TRACK_CONFLICT", report.error_code_histogram)
        self.assertIn("ERR_STALE_RULEBOOK_VERSION", report.error_code_histogram)

    def test_run_benchmark_reports_throughput_p95_and_bounded_memory(self) -> None:
        fuzzer = WireFuzzerService()
        bench = fuzzer.run_benchmark(items=120, chunk_size=128)
        self.assertEqual(bench.committed_orders, 120)
        self.assertGreater(bench.items_per_sec, 0.0)
        self.assertGreater(bench.p95_chunk_us, 0.0)
        self.assertGreater(bench.peak_memory_bytes, 0)
        self.assertTrue(bench.bounded_memory_ok)

    def test_synthetic_wire_contains_escaped_slashes_and_cjk(self) -> None:
        fuzzer = WireFuzzerService()
        raw = fuzzer.build_synthetic_wire(3, include_bom=False)
        text = raw.decode("utf-8")
        self.assertIn("\\/", text)
        self.assertIn("北京南站", text)
        self.assertEqual(text.count("NNNN"), 3)


if __name__ == "__main__":
    unittest.main()
