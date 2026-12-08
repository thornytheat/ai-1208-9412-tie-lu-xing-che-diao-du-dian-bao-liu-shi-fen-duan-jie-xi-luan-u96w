"""Unit tests for telegraph_rx bounded multi-bureau wire intake and backpressure."""

from __future__ import annotations

import unittest

from rail_dispatch_wire.telegraph_rx import (
    BureauWireQueue,
    RxErrorCode,
    TelegraphRxHub,
    WireConfig,
    WireIntakeError,
    WireStatus,
)


class TestTelegraphRx(unittest.TestCase):
    """Covers bounded queue limits, backpressure telemetry, pause/resume, and draining."""

    def test_register_and_fifo_byte_offset_tracking(self) -> None:
        hub = TelegraphRxHub()
        hub.register_wire(WireConfig(wire_id="wire-bj-1", bureau_id="BJ", max_queue_bytes=256, max_chunk_bytes=128))
        c1 = hub.push("wire-bj-1", b"ZCZC 0001\r\n")
        c2 = hub.push("wire-bj-1", b"CMD: BJ-1\r\n")
        self.assertEqual(c1.chunk_seq, 1)
        self.assertEqual(c1.byte_offset, 0)
        self.assertEqual(c2.chunk_seq, 2)
        self.assertEqual(c2.byte_offset, len(b"ZCZC 0001\r\n"))

        drained = hub.drain("wire-bj-1")
        self.assertEqual(len(drained), 2)
        self.assertEqual(drained[0].payload + drained[1].payload, b"ZCZC 0001\r\nCMD: BJ-1\r\n")

    def test_backpressure_rejects_when_queue_saturated(self) -> None:
        q = BureauWireQueue(
            WireConfig(wire_id="wire-bp", bureau_id="SH", max_queue_bytes=128, max_chunk_bytes=96)
        )
        q.push_bytes(b"A" * 90)
        with self.assertRaises(WireIntakeError) as ctx:
            q.push_bytes(b"B" * 50)
        self.assertEqual(ctx.exception.code, RxErrorCode.ERR_RX_BACKPRESSURE)
        metrics = q.metrics()
        self.assertEqual(metrics.backpressure_rejects, 1)
        self.assertEqual(metrics.queued_bytes, 90)
        self.assertEqual(len(q.recent_backpressure_events()), 1)

        # Draining frees capacity so subsequent pushes succeed cleanly.
        q.drain()
        c3 = q.push_bytes(b"B" * 50)
        self.assertEqual(c3.byte_length, 50)

    def test_chunk_exceeding_max_chunk_bytes_rejected(self) -> None:
        q = BureauWireQueue(
            WireConfig(wire_id="wire-limit", bureau_id="ZZ", max_queue_bytes=512, max_chunk_bytes=64)
        )
        with self.assertRaises(WireIntakeError) as ctx:
            q.push_bytes(b"X" * 65)
        self.assertEqual(ctx.exception.code, RxErrorCode.ERR_CHUNK_TOO_LARGE)

    def test_high_watermark_and_peak_bytes_tracked(self) -> None:
        q = BureauWireQueue(
            WireConfig(
                wire_id="wire-wm",
                bureau_id="SY",
                max_queue_bytes=100,
                max_chunk_bytes=100,
                high_watermark_ratio=0.75,
            )
        )
        q.push_bytes(b"1" * 40)
        self.assertEqual(q.metrics().high_watermark_hits, 0)
        q.push_bytes(b"2" * 40)
        self.assertEqual(q.metrics().high_watermark_hits, 1)
        self.assertEqual(q.metrics().peak_queued_bytes, 80)
        q.drain(max_bytes=50)
        self.assertEqual(q.metrics().queued_bytes, 40)
        self.assertEqual(q.metrics().peak_queued_bytes, 80)

    def test_pause_resume_and_eof_close_lifecycle(self) -> None:
        q = BureauWireQueue(WireConfig(wire_id="wire-lc", bureau_id="WH", max_queue_bytes=256, max_chunk_bytes=128))
        q.pause()
        self.assertEqual(q.status, WireStatus.PAUSED)
        with self.assertRaises(WireIntakeError) as ctx:
            q.push_bytes(b"hello")
        self.assertEqual(ctx.exception.code, RxErrorCode.ERR_WIRE_PAUSED)

        q.resume()
        self.assertEqual(q.status, WireStatus.ACTIVE)
        q.push_bytes(b"ZCZC 1\n", is_eof=True)
        self.assertEqual(q.status, WireStatus.DRAINING)
        with self.assertRaises(WireIntakeError) as ctx2:
            q.push_bytes(b"more")
        self.assertEqual(ctx2.exception.code, RxErrorCode.ERR_WIRE_CLOSED)

        q.drain()
        self.assertEqual(q.status, WireStatus.CLOSED)

    def test_hub_rejects_duplicate_wire_and_enforces_max_wires(self) -> None:
        hub = TelegraphRxHub(max_wires=2)
        hub.register_wire(WireConfig(wire_id="w1", bureau_id="BJ"))
        with self.assertRaises(WireIntakeError) as dup:
            hub.register_wire(WireConfig(wire_id="w1", bureau_id="BJ"))
        self.assertEqual(dup.exception.code, RxErrorCode.ERR_WIRE_ALREADY_EXISTS)

        hub.register_wire(WireConfig(wire_id="w2", bureau_id="SH"))
        with self.assertRaises(WireIntakeError) as full:
            hub.register_wire(WireConfig(wire_id="w3", bureau_id="ZZ"))
        self.assertEqual(full.exception.code, RxErrorCode.ERR_RX_BACKPRESSURE)
        self.assertEqual(hub.list_wire_ids(), ["w1", "w2"])

    def test_invalid_config_rejected(self) -> None:
        with self.assertRaises(WireIntakeError) as ctx:
            WireConfig(wire_id="w-bad", bureau_id="BJ", max_queue_bytes=32, max_chunk_bytes=16).validate()
        self.assertEqual(ctx.exception.code, RxErrorCode.ERR_INVALID_CONFIG)


if __name__ == "__main__":
    unittest.main()
