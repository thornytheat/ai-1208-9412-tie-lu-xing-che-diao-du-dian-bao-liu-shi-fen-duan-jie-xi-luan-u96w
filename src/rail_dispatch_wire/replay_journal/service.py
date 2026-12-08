"""Replay coordinator: durable checkpoints, resend-boundary arbitration, half-frame ledger."""

from __future__ import annotations

import threading
from typing import Any

from ..bureau_log.service import BureauLogStore
from .contracts import ReplayBoundary, ReplayDisposition, WireCheckpoint


class ReplayCoordinator:
    """Tracks one safe frame boundary per wire and classifies every resend span.

    Invariants
    ----------
    * ``durable_offset`` always sits on a *frame boundary*: the end of the last frame
      whose outcome (commit or quarantine) is durably journaled. Bytes of an open
      half-frame are NOT part of the durable boundary.
    * The open half-frame raw prefix is persisted separately so a restart can rebuild
      decoder/lexer/FSM state and stitch the resend suffix into the original command.
    * All authoritative state lives in SQLite WAL; the in-memory cache holds one bounded
      entry per open wire (no per-chunk history), so repeated reconnects never grow memory.
    """

    def __init__(self, store: BureauLogStore) -> None:
        self._store = store
        self._lock = threading.RLock()
        self._state: dict[str, dict[str, Any]] = {}
        self._persisted_signature: dict[str, tuple[object, ...]] = {}

    # ----- lifecycle --------------------------------------------------------------

    def attach_wire(self, wire_id: str, bureau_id: str) -> WireCheckpoint | None:
        """Load (or initialize) the durable checkpoint when a wire (re)connects."""
        with self._lock:
            row = self._store.load_wire_checkpoint(wire_id)
            if row is None:
                self._state[wire_id] = self._fresh_state(bureau_id)
                return None
            checkpoint = self._to_checkpoint(row)
            self._state[wire_id] = {
                "bureau_id": bureau_id,
                "durable_offset": checkpoint.durable_offset,
                "abs_consumed": checkpoint.durable_offset + len(checkpoint.half_frame_prefix),
                "half": bytearray(checkpoint.half_frame_prefix),
                "frame_open": checkpoint.has_half_frame,
                "frame_start_offset": checkpoint.frame_start_offset,
                "pending_rebuild": checkpoint.has_half_frame,
                "in_flight_rulebook_version": checkpoint.in_flight_rulebook_version,
                "in_flight_seq": checkpoint.in_flight_seq,
                "last_seq": checkpoint.last_seq,
                "frames_completed": checkpoint.frames_completed,
                "frames_faulted": checkpoint.frames_faulted,
            }
            self._persisted_signature[wire_id] = self._signature(self._state[wire_id])
            return checkpoint

    def _fresh_state(self, bureau_id: str) -> dict[str, Any]:
        return {
            "bureau_id": bureau_id,
            "durable_offset": 0,
            "abs_consumed": 0,
            "half": bytearray(),
            "frame_open": False,
            "frame_start_offset": 0,
            # True only after a process-restart re-anchor silently rebuilt the half frame;
            # its prefix must be suppressed on the next resend, then the flag clears.
            "pending_rebuild": False,
            "in_flight_rulebook_version": "",
            "in_flight_seq": 0,
            "last_seq": 0,
            "frames_completed": 0,
            "frames_faulted": 0,
        }

    def _require(self, wire_id: str) -> dict[str, Any]:
        st = self._state.get(wire_id)
        if st is None:
            self.attach_wire(wire_id, "")
            return self._state[wire_id]
        return st

    # ----- boundary arbitration ---------------------------------------------------

    def classify(self, wire_id: str, stream_offset: int, payload: bytes) -> ReplayBoundary:
        """Split a resend chunk into already-acked prefix vs. bytes that must be parsed."""
        with self._lock:
            st = self._require(wire_id)
            length = len(payload)
            end = stream_offset + length
            durable = int(st["durable_offset"])
            frame_open = bool(st["frame_open"])
            frame_start = int(st["frame_start_offset"]) if frame_open else durable
            half_len = len(st["half"])
            gap = max(0, stream_offset - int(st["abs_consumed"]))

            if frame_open:
                # The open frame's already-consumed prefix lives in the live parser state
                # (rebuilt silently after a restart, or naturally in-process). The resume
                # point is therefore right after it; replaying those bytes would duplicate
                # tokens inside the open frame. Safe frame boundary stays in durable_offset.
                safe = int(st["abs_consumed"])
            else:
                safe = durable

            if stream_offset >= safe:
                replay_len = 0
                new_len = length
                disposition = ReplayDisposition.NEW_BYTES
            elif end <= safe:
                replay_len = length
                new_len = 0
                disposition = (
                    ReplayDisposition.REPLAY_HALF_FRAME
                    if frame_open
                    else ReplayDisposition.REPLAY_DUPLICATE
                )
            else:
                replay_len = safe - stream_offset
                new_len = end - safe
                disposition = (
                    ReplayDisposition.REPLAY_HALF_FRAME
                    if frame_open
                    else ReplayDisposition.REPLAY_DUPLICATE
                )

            return ReplayBoundary(
                stream_offset=stream_offset,
                chunk_length=length,
                durable_offset=durable,
                replay_length=replay_len,
                new_length=new_len,
                half_frame_offset=frame_start,
                half_frame_length=half_len,
                disposition=disposition,
                gap_bytes=gap,
            )

    # ----- frame / half-frame ledger ----------------------------------------------

    def begin_frame(
        self,
        wire_id: str,
        frame_start_offset: int,
        seq_no: int,
        rulebook_version: str,
    ) -> None:
        """Record the start of an in-flight frame and pin its originating rulebook.

        Does not touch an existing half buffer: callers drive accumulation separately and
        call :meth:`finalize_frame` (or :meth:`truncate_open_frame`) to release it.
        """
        with self._lock:
            st = self._require(wire_id)
            st["frame_open"] = True
            st["frame_start_offset"] = int(frame_start_offset)
            st["pending_rebuild"] = False
            st["in_flight_seq"] = int(seq_no)
            st["in_flight_rulebook_version"] = rulebook_version

    def clear_pending_rebuild(self, wire_id: str) -> None:
        """Mark the silently rebuilt prefix as consumed by the first post-restart chunk."""
        with self._lock:
            st = self._require(wire_id)
            st["pending_rebuild"] = False

    def reset_half(self, wire_id: str) -> None:
        """Clear the open frame's accumulated half prefix (invoked at each new frame start)."""
        with self._lock:
            st = self._require(wire_id)
            st["half"] = bytearray()

    def append_half(self, wire_id: str, data: bytes) -> None:
        """Append an already-clipped raw segment to the open frame's half prefix."""
        with self._lock:
            st = self._require(wire_id)
            if st["frame_open"] and data:
                st["half"].extend(data)

    def finalize_frame(
        self,
        wire_id: str,
        *,
        completed: bool,
        frame_end_offset: int | None = None,
        frame_start_offset: int | None = None,
        last_seq: int | None = None,
    ) -> None:
        """Close the in-flight frame at a boundary and promote it to the durable offset.

        When a newer frame already opened inside the same chunk, only the durable boundary
        advances to the just-finished frame's end; the newer open frame is left untouched.
        """
        with self._lock:
            st = self._require(wire_id)
            # A frame is the currently open one when no start was supplied, or its start
            # matches the ledger's open frame. A finalized frame whose start differs means
            # a newer frame already opened in the same chunk; its counters are still booked.
            same_frame = (
                frame_start_offset is None
                or int(frame_start_offset) == int(st["frame_start_offset"])
            )
            # The durable boundary is the end of the finished frame including its line
            # terminator. When a newer frame is already open its start offset is exactly the
            # boundary; otherwise fall back to the consumed cursor.
            if frame_end_offset is not None and st["frame_open"] and not same_frame:
                boundary = int(st["frame_start_offset"])
            elif frame_end_offset is not None:
                boundary = int(st["abs_consumed"])
            else:
                boundary = int(st["abs_consumed"])
            st["durable_offset"] = max(int(st["durable_offset"]), boundary)
            if completed:
                st["frames_completed"] += 1
                if last_seq is not None:
                    st["last_seq"] = max(int(st["last_seq"]), int(last_seq))
            else:
                st["frames_faulted"] += 1
            if same_frame:
                st["frame_open"] = False
                st["half"] = bytearray()
                st["in_flight_rulebook_version"] = ""
                st["in_flight_seq"] = 0
                st["frame_start_offset"] = 0
                st["pending_rebuild"] = False

    def advance_consumed(self, wire_id: str, new_byte_count: int) -> int:
        """Advance the absolute consumed (ingested) offset by newly parsed bytes."""
        with self._lock:
            st = self._require(wire_id)
            st["abs_consumed"] += int(new_byte_count)
            if not st["frame_open"]:
                st["durable_offset"] = int(st["abs_consumed"])
            return int(st["abs_consumed"])

    def truncate_open_frame(self, wire_id: str) -> None:
        """Discard a half-frame at EOF truncation and roll the boundary back to frame start."""
        with self._lock:
            st = self._require(wire_id)
            if st["frame_open"]:
                st["frame_open"] = False
                st["half"] = bytearray()
                st["abs_consumed"] = int(st["frame_start_offset"])
                st["durable_offset"] = int(st["frame_start_offset"])
                st["frame_start_offset"] = 0
                st["in_flight_rulebook_version"] = ""
                st["in_flight_seq"] = 0
                st["frames_faulted"] += 1

    def set_bureau(self, wire_id: str, bureau_id: str) -> None:
        with self._lock:
            st = self._state.get(wire_id)
            if st is None:
                self._state[wire_id] = self._fresh_state(bureau_id)
            else:
                st["bureau_id"] = bureau_id

    def _signature(self, st: dict[str, Any]) -> tuple[object, ...]:
        return (
            st["bureau_id"],
            st["durable_offset"],
            bytes(st["half"]),
            st["frame_start_offset"],
            st["frame_open"],
            st["in_flight_rulebook_version"],
            st["in_flight_seq"],
            st["last_seq"],
            st["frames_completed"],
            st["frames_faulted"],
        )

    def persist(self, wire_id: str, *, force: bool = False) -> bool:
        """Write the checkpoint to WAL only when its content changed.

        Returns True when a row was written. Pure replay chunks leave the checkpoint
        untouched, so repeated reconnects issue no redundant SQL and hold no extra memory.
        """
        with self._lock:
            st = self._require(wire_id)
            signature = self._signature(st)
            if not force and self._persisted_signature.get(wire_id) == signature:
                return False
            self._store.save_wire_checkpoint(
                {
                    "wire_id": wire_id,
                    "bureau_id": st["bureau_id"],
                    "durable_offset": int(st["durable_offset"]),
                    "half_frame_prefix": bytes(st["half"]),
                    "half_frame_offset": int(st["frame_start_offset"]) if st["frame_open"] else 0,
                    "frame_start_offset": int(st["frame_start_offset"]) if st["frame_open"] else 0,
                    "in_flight_rulebook_version": st["in_flight_rulebook_version"],
                    "in_flight_seq": int(st["in_flight_seq"]),
                    "last_seq": int(st["last_seq"]),
                    "frames_completed": int(st["frames_completed"]),
                    "frames_faulted": int(st["frames_faulted"]),
                }
            )
            self._persisted_signature[wire_id] = signature
            return True

    def snapshot(self, wire_id: str) -> WireCheckpoint | None:
        with self._lock:
            row = self._store.load_wire_checkpoint(wire_id)
            return self._to_checkpoint(row) if row else None

    def live_view(self, wire_id: str) -> WireCheckpoint:
        """Build a checkpoint view from in-memory state without touching SQLite."""
        with self._lock:
            st = self._require(wire_id)
            return WireCheckpoint(
                wire_id=wire_id,
                bureau_id=str(st["bureau_id"]),
                durable_offset=int(st["durable_offset"]),
                half_frame_prefix=bytes(st["half"]),
                half_frame_offset=int(st["frame_start_offset"]) if st["frame_open"] else 0,
                frame_start_offset=int(st["frame_start_offset"]) if st["frame_open"] else 0,
                in_flight_rulebook_version=str(st["in_flight_rulebook_version"]),
                in_flight_seq=int(st["in_flight_seq"]),
                last_seq=int(st["last_seq"]),
                frames_completed=int(st["frames_completed"]),
                frames_faulted=int(st["frames_faulted"]),
            )

    def _to_checkpoint(self, row: dict[str, Any]) -> WireCheckpoint:
        return WireCheckpoint(
            wire_id=row["wire_id"],
            bureau_id=row["bureau_id"],
            durable_offset=row["durable_offset"],
            half_frame_prefix=row["half_frame_prefix"],
            half_frame_offset=row["half_frame_offset"],
            frame_start_offset=row["frame_start_offset"],
            in_flight_rulebook_version=row["in_flight_rulebook_version"],
            in_flight_seq=row["in_flight_seq"],
            last_seq=row["last_seq"],
            frames_completed=row["frames_completed"],
            frames_faulted=row["frames_faulted"],
        )

    def in_flight_rulebook(self, wire_id: str) -> str:
        with self._lock:
            st = self._require(wire_id)
            return str(st["in_flight_rulebook_version"])

    def state_summary(self, wire_id: str) -> dict[str, object]:
        with self._lock:
            st = self._require(wire_id)
            return {
                "durable_offset": int(st["durable_offset"]),
                "abs_consumed": int(st["abs_consumed"]),
                "frame_open": bool(st["frame_open"]),
                "frame_start_offset": int(st["frame_start_offset"]),
                "half_frame_bytes": len(st["half"]),
                "in_flight_rulebook_version": st["in_flight_rulebook_version"],
                "in_flight_seq": int(st["in_flight_seq"]),
                "last_seq": int(st["last_seq"]),
                "frames_completed": int(st["frames_completed"]),
                "frames_faulted": int(st["frames_faulted"]),
            }
