"""Bounded multi-bureau dispatch wire intake queue and backpressure hub."""

from __future__ import annotations

from collections import deque
import threading
import time

from .contracts import (
    BackpressureEvent,
    RawChunk,
    RxErrorCode,
    RxMetrics,
    WireConfig,
    WireIntakeError,
    WireStatus,
)


class BureauWireQueue:
    """Single-wire FIFO byte queue with strict byte capacity and backpressure."""

    def __init__(self, config: WireConfig) -> None:
        config.validate()
        self._config = config
        self._lock = threading.Lock()
        self._queue: deque[RawChunk] = deque()
        self._status = WireStatus.ACTIVE
        self._next_chunk_seq = 1
        self._stream_byte_offset = 0
        self._queued_bytes = 0
        self._peak_queued_bytes = 0
        self._chunks_accepted = 0
        self._chunks_drained = 0
        self._bytes_accepted = 0
        self._bytes_drained = 0
        self._backpressure_rejects = 0
        self._high_watermark_hits = 0
        self._backpressure_log: deque[BackpressureEvent] = deque(maxlen=64)

    @property
    def config(self) -> WireConfig:
        return self._config

    @property
    def status(self) -> WireStatus:
        with self._lock:
            return self._status

    def high_watermark_bytes(self) -> int:
        return int(self._config.max_queue_bytes * self._config.high_watermark_ratio)

    def push_bytes(self, data: bytes, *, is_eof: bool = False) -> RawChunk:
        """Accept raw bytes onto the bounded queue or raise backpressure error."""
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise WireIntakeError(
                RxErrorCode.ERR_INVALID_CONFIG,
                "chunk payload must be bytes-like",
                self._config.wire_id,
            )
        payload = bytes(data)
        size = len(payload)
        with self._lock:
            if self._status == WireStatus.CLOSED:
                raise WireIntakeError(
                    RxErrorCode.ERR_WIRE_CLOSED,
                    f"wire {self._config.wire_id} is closed",
                    self._config.wire_id,
                )
            if self._status == WireStatus.PAUSED:
                raise WireIntakeError(
                    RxErrorCode.ERR_WIRE_PAUSED,
                    f"wire {self._config.wire_id} is paused",
                    self._config.wire_id,
                )
            if self._status == WireStatus.DRAINING and not is_eof:
                raise WireIntakeError(
                    RxErrorCode.ERR_WIRE_CLOSED,
                    f"wire {self._config.wire_id} is draining and rejects new data",
                    self._config.wire_id,
                )
            if size > self._config.max_chunk_bytes:
                raise WireIntakeError(
                    RxErrorCode.ERR_CHUNK_TOO_LARGE,
                    f"chunk size {size} exceeds max_chunk_bytes {self._config.max_chunk_bytes}",
                    self._config.wire_id,
                )
            if self._queued_bytes + size > self._config.max_queue_bytes:
                self._backpressure_rejects += 1
                self._backpressure_log.append(
                    BackpressureEvent(
                        wire_id=self._config.wire_id,
                        bureau_id=self._config.bureau_id,
                        queued_bytes=self._queued_bytes,
                        attempted_bytes=size,
                        max_queue_bytes=self._config.max_queue_bytes,
                        occurred_monotonic=time.monotonic(),
                    )
                )
                raise WireIntakeError(
                    RxErrorCode.ERR_RX_BACKPRESSURE,
                    (
                        f"wire {self._config.wire_id} queue saturated: "
                        f"queued={self._queued_bytes}, incoming={size}, "
                        f"limit={self._config.max_queue_bytes}"
                    ),
                    self._config.wire_id,
                )

            chunk = RawChunk(
                wire_id=self._config.wire_id,
                bureau_id=self._config.bureau_id,
                chunk_seq=self._next_chunk_seq,
                byte_offset=self._stream_byte_offset,
                payload=payload,
                is_eof=is_eof,
            )
            self._next_chunk_seq += 1
            self._stream_byte_offset += size
            self._queue.append(chunk)
            self._queued_bytes += size
            self._chunks_accepted += 1
            self._bytes_accepted += size
            if self._queued_bytes > self._peak_queued_bytes:
                self._peak_queued_bytes = self._queued_bytes
            if self._queued_bytes >= self.high_watermark_bytes():
                self._high_watermark_hits += 1
            if is_eof:
                self._status = WireStatus.DRAINING
            return chunk

    def pop_chunk(self) -> RawChunk | None:
        """Pop the oldest chunk from the queue if available."""
        with self._lock:
            if not self._queue:
                return None
            chunk = self._queue.popleft()
            self._queued_bytes -= chunk.byte_length
            self._chunks_drained += 1
            self._bytes_drained += chunk.byte_length
            if chunk.is_eof and not self._queue:
                self._status = WireStatus.CLOSED
            return chunk

    def drain(self, *, max_bytes: int | None = None, max_chunks: int | None = None) -> list[RawChunk]:
        """Drain queued chunks up to optional byte and chunk budgets."""
        drained: list[RawChunk] = []
        total_bytes = 0
        with self._lock:
            while self._queue:
                if max_chunks is not None and len(drained) >= max_chunks:
                    break
                nxt = self._queue[0]
                if max_bytes is not None and drained and total_bytes + nxt.byte_length > max_bytes:
                    break
                chunk = self._queue.popleft()
                self._queued_bytes -= chunk.byte_length
                self._chunks_drained += 1
                self._bytes_drained += chunk.byte_length
                total_bytes += chunk.byte_length
                drained.append(chunk)
                if chunk.is_eof and not self._queue:
                    self._status = WireStatus.CLOSED
        return drained

    def pause(self) -> None:
        with self._lock:
            if self._status == WireStatus.ACTIVE:
                self._status = WireStatus.PAUSED

    def resume(self) -> None:
        with self._lock:
            if self._status == WireStatus.PAUSED:
                self._status = WireStatus.ACTIVE

    def close(self) -> None:
        with self._lock:
            self._status = WireStatus.CLOSED

    def metrics(self) -> RxMetrics:
        with self._lock:
            return RxMetrics(
                wire_id=self._config.wire_id,
                bureau_id=self._config.bureau_id,
                status=self._status,
                chunks_accepted=self._chunks_accepted,
                chunks_drained=self._chunks_drained,
                bytes_accepted=self._bytes_accepted,
                bytes_drained=self._bytes_drained,
                queued_bytes=self._queued_bytes,
                queued_chunks=len(self._queue),
                peak_queued_bytes=self._peak_queued_bytes,
                backpressure_rejects=self._backpressure_rejects,
                high_watermark_hits=self._high_watermark_hits,
            )

    def recent_backpressure_events(self) -> list[BackpressureEvent]:
        with self._lock:
            return list(self._backpressure_log)


class TelegraphRxHub:
    """Registry managing bounded intake queues for multiple railway bureau wires."""

    def __init__(self, *, max_wires: int = 128) -> None:
        if max_wires < 1:
            raise WireIntakeError(RxErrorCode.ERR_INVALID_CONFIG, "max_wires must be >= 1")
        self._max_wires = max_wires
        self._lock = threading.Lock()
        self._wires: dict[str, BureauWireQueue] = {}

    def register_wire(self, config: WireConfig) -> BureauWireQueue:
        config.validate()
        with self._lock:
            if config.wire_id in self._wires:
                raise WireIntakeError(
                    RxErrorCode.ERR_WIRE_ALREADY_EXISTS,
                    f"wire {config.wire_id} already registered",
                    config.wire_id,
                )
            if len(self._wires) >= self._max_wires:
                raise WireIntakeError(
                    RxErrorCode.ERR_RX_BACKPRESSURE,
                    f"wire registry full ({self._max_wires} wires)",
                    config.wire_id,
                )
            queue = BureauWireQueue(config)
            self._wires[config.wire_id] = queue
            return queue

    def get_wire(self, wire_id: str) -> BureauWireQueue:
        with self._lock:
            queue = self._wires.get(wire_id)
        if queue is None:
            raise WireIntakeError(
                RxErrorCode.ERR_WIRE_NOT_FOUND,
                f"wire {wire_id} not found",
                wire_id,
            )
        return queue

    def reopen_wire(self, config: WireConfig) -> BureauWireQueue:
        """Re-arm a wire queue after an EOF/close so a reconnect can accept bytes again."""
        config.validate()
        with self._lock:
            existing = self._wires.get(config.wire_id)
            if existing is None:
                queue = BureauWireQueue(config)
                self._wires[config.wire_id] = queue
                return queue
            if existing.status == WireStatus.ACTIVE:
                return existing
            queue = BureauWireQueue(config)
            self._wires[config.wire_id] = queue
            return queue

    def push(self, wire_id: str, data: bytes, *, is_eof: bool = False) -> RawChunk:
        return self.get_wire(wire_id).push_bytes(data, is_eof=is_eof)

    def drain(
        self,
        wire_id: str,
        *,
        max_bytes: int | None = None,
        max_chunks: int | None = None,
    ) -> list[RawChunk]:
        return self.get_wire(wire_id).drain(max_bytes=max_bytes, max_chunks=max_chunks)

    def list_wire_ids(self) -> list[str]:
        with self._lock:
            return sorted(self._wires.keys())

    def snapshot_metrics(self) -> dict[str, dict[str, object]]:
        with self._lock:
            items = list(self._wires.items())
        return {wid: q.metrics().to_dict() for wid, q in items}
