"""Top-level railway dispatch wire engine coordinating all eight domain subsystems."""

from __future__ import annotations

from dataclasses import dataclass
import os
from pathlib import Path
import threading

from .bureau_log import BureauLogError, BureauLogStore, CommittedOrder, RollbackAuditRecord, TimetableRulebook
from .encoding_repair import IncrementalUtf8RepairDecoder
from .garbled_spool import GarbledSpoolService, QuarantineRecord
from .order_wire_fsm import FsmEvent, FsmEventKind, OrderWireFsm
from .replay_journal import ReplayCoordinator, WireCheckpoint
from .segment_lexer import IncrementalTelegraphLexer, LexerLimits, TokenKind
from .telegraph_rx import TelegraphRxHub, WireConfig
from .track_validator import TrackOrderValidator, ValidationAction, ValidationOutcome


def default_data_dir() -> Path:
    """Resolve writable runtime data directory compatible with read-only mounts."""
    env_dir = os.environ.get("APP_DATA_DIR", "").strip()
    if env_dir:
        return Path(env_dir)
    return Path("/tmp/rail_dispatch_wire_data")


@dataclass
class _WireSession:
    wire_id: str
    bureau_id: str
    decoder: IncrementalUtf8RepairDecoder
    lexer: IncrementalTelegraphLexer
    fsm: OrderWireFsm
    lock: threading.Lock
    config: WireConfig
    reanchored: bool = False


class RailDispatchEngine:
    """Coordinates streaming telegraph intake, decoding, lexing, FSM, validation, and SQLite WAL."""

    def __init__(
        self,
        *,
        data_dir: str | Path | None = None,
        db_filename: str = "rail_dispatch.sqlite3",
        max_wires: int = 128,
    ) -> None:
        self._data_dir = Path(data_dir) if data_dir is not None else default_data_dir()
        self._data_dir.mkdir(parents=True, exist_ok=True)
        self._store = BureauLogStore(self._data_dir / db_filename)
        self._rx = TelegraphRxHub(max_wires=max_wires)
        self._validator = TrackOrderValidator(self._store)
        self._spool = GarbledSpoolService(self._store)
        self._replay = ReplayCoordinator(self._store)
        self._lock = threading.RLock()
        self._sessions: dict[str, _WireSession] = {}

    @property
    def store(self) -> BureauLogStore:
        return self._store

    @property
    def rx(self) -> TelegraphRxHub:
        return self._rx

    @property
    def validator(self) -> TrackOrderValidator:
        return self._validator

    @property
    def spool(self) -> GarbledSpoolService:
        return self._spool

    @property
    def replay(self) -> ReplayCoordinator:
        return self._replay

    @property
    def store(self) -> BureauLogStore:
        return self._store

    @property
    def rx(self) -> TelegraphRxHub:
        return self._rx

    @property
    def validator(self) -> TrackOrderValidator:
        return self._validator

    @property
    def spool(self) -> GarbledSpoolService:
        return self._spool

    def close(self) -> None:
        self._store.close()

    def register_timetable(
        self,
        bureau_id: str,
        rulebook_version: str,
        allowed_station_prefixes: list[str] | tuple[str, ...],
        *,
        min_window_minutes: int = 5,
        max_window_minutes: int = 360,
        max_repair_ratio: float = 0.05,
    ) -> TimetableRulebook:
        return self._store.register_timetable(
            bureau_id,
            rulebook_version,
            allowed_station_prefixes,
            min_window_minutes=min_window_minutes,
            max_window_minutes=max_window_minutes,
            max_repair_ratio=max_repair_ratio,
        )

    def get_timetable(self, bureau_id: str) -> TimetableRulebook:
        return self._store.get_timetable(bureau_id)

    def switch_timetable(
        self,
        bureau_id: str,
        new_version: str,
        expected_revision: int,
        *,
        allowed_station_prefixes: list[str] | tuple[str, ...] | None = None,
        min_window_minutes: int | None = None,
        max_window_minutes: int | None = None,
        recall_active_orders: bool = False,
        reason: str = "timetable_switch",
    ) -> dict[str, object]:
        """Atomically switch timetable version and propagate across FSM, validator, and spool."""
        updated, audit = self._store.switch_timetable(
            bureau_id,
            new_version,
            expected_revision,
            allowed_station_prefixes=allowed_station_prefixes,
            min_window_minutes=min_window_minutes,
            max_window_minutes=max_window_minutes,
            recall_active_orders=recall_active_orders,
            reason=reason,
        )
        # Propagate active rulebook version across every live wire session of this bureau.
        with self._lock:
            bureau_sessions = [s for s in self._sessions.values() if s.bureau_id == bureau_id]
        for session in bureau_sessions:
            with session.lock:
                session.fsm.update_rulebook(updated)
        evicted_previews = self._validator.invalidate_previews_for_version(
            bureau_id,
            updated.rulebook_version,
        )
        quarantined_previews = self._spool.isolate_stale_previews(
            evicted_previews,
            updated.rulebook_version,
        )
        return {
            "timetable": updated.to_dict(),
            "rollback_audit": audit.to_dict(),
            "wires_notified": [s.wire_id for s in bureau_sessions],
            "stale_previews_quarantined": [q.to_dict() for q in quarantined_previews],
        }

    def recall_order(
        self,
        bureau_id: str,
        cmd_no: str,
        *,
        expected_revision: int | None = None,
        reason: str = "emergency_recall",
    ) -> RollbackAuditRecord:
        return self._store.recall_order(
            bureau_id,
            cmd_no,
            expected_revision=expected_revision,
            reason=reason,
        )

    def open_wire(
        self,
        wire_id: str,
        bureau_id: str,
        *,
        max_queue_bytes: int = 65536,
        max_chunk_bytes: int = 16384,
        max_line_bytes: int = 4096,
        max_frame_bytes: int = 32768,
        strict_monotonic_seq: bool = False,
        default_rulebook_version: str = "TT-2026Q4-V1",
        default_prefixes: tuple[str, ...] = ("BJ", "SH", "ZZ", "SY", "WH", "GZ", "CD"),
    ) -> dict[str, object]:
        """Register a bounded dispatch telegraph wire bound to a bureau rulebook."""
        try:
            rulebook = self._store.get_timetable(bureau_id)
        except BureauLogError:
            rulebook = self._store.register_timetable(
                bureau_id,
                default_rulebook_version,
                default_prefixes,
            )

        cfg = WireConfig(
            wire_id=wire_id,
            bureau_id=bureau_id,
            max_queue_bytes=max_queue_bytes,
            max_chunk_bytes=max_chunk_bytes,
        )
        self._rx.register_wire(cfg)
        session = _WireSession(
            wire_id=wire_id,
            bureau_id=bureau_id,
            decoder=IncrementalUtf8RepairDecoder(strip_leading_bom=True),
            lexer=IncrementalTelegraphLexer(
                LexerLimits(max_line_bytes=max_line_bytes, max_frame_bytes=max_frame_bytes)
            ),
            fsm=OrderWireFsm(
                wire_id,
                bureau_id,
                rulebook,
                strict_monotonic_seq=strict_monotonic_seq,
            ),
            lock=threading.Lock(),
            config=cfg,
        )
        with self._lock:
            self._sessions[wire_id] = session
        # Bind replay ledger. On a fresh wire this initializes offset 0; on a process
        # restart against an existing DB the durable checkpoint is re-anchored below.
        self._replay.set_bureau(wire_id, bureau_id)
        checkpoint = self._replay.attach_wire(wire_id, bureau_id)
        if checkpoint is not None:
            self._reanchor_session(session, checkpoint)
        return {
            "wire_id": wire_id,
            "bureau_id": bureau_id,
            "rulebook": rulebook.to_dict(),
            "max_queue_bytes": max_queue_bytes,
            "max_chunk_bytes": max_chunk_bytes,
            "resumed_from_checkpoint": checkpoint is not None,
            "checkpoint": checkpoint.to_dict() if checkpoint is not None else None,
        }

    def resume_wire(self, wire_id: str, bureau_id: str, **open_kwargs: object) -> dict[str, object]:
        """Explicitly reconnect a wire after a channel drop or process restart."""
        with self._lock:
            exists = wire_id in self._sessions
        if not exists:
            return self.open_wire(wire_id, bureau_id, **open_kwargs)  # type: ignore[arg-type]
        session = self._get_session(wire_id)
        with session.lock:
            # Re-arm the bounded intake queue if a prior EOF had closed it.
            self._rx.reopen_wire(session.config)
            checkpoint = self._replay.attach_wire(wire_id, bureau_id)
            if checkpoint is not None:
                self._reanchor_session(session, checkpoint)
        return {
            "wire_id": wire_id,
            "bureau_id": bureau_id,
            "resumed_from_checkpoint": checkpoint is not None,
            "checkpoint": checkpoint.to_dict() if checkpoint is not None else None,
        }

    def _reanchor_session(self, session: _WireSession, cp: WireCheckpoint) -> None:
        """Rebuild decoder/lexer/FSM state by replaying the persisted half-frame prefix.

        The prefix is replayed in *silent* mode: it reconstructs every parser stage's exact
        in-flight state (including the FSM open frame) but emits no events, commits, or
        quarantine rows, so the resend suffix stitches onto the original half command.
        """
        rulebook = self._store.get_timetable(cp.bureau_id)
        session.fsm.restore_after_restart(last_seq=cp.last_seq, rulebook=rulebook)
        origin = cp.frame_start_offset if cp.has_half_frame else cp.durable_offset
        session.decoder.reanchor(origin)
        session.lexer.reset()
        if cp.has_half_frame:
            decoded = session.decoder.feed(cp.half_frame_prefix)
            tokens = session.lexer.feed(decoded)
            # Drive the FSM silently so its working frame mirrors the persisted half frame.
            session.fsm.feed_tokens(tokens)
            if not session.fsm.has_open_frame:
                # Prefix ended exactly on a line boundary; ensure lexer keeps frame context.
                session.lexer.feed(session.decoder.flush())
        session.reanchored = True

    def _get_session(self, wire_id: str) -> _WireSession:
        with self._lock:
            session = self._sessions.get(wire_id)
        if session is None:
            # Trigger typed ERR_WIRE_NOT_FOUND from rx hub.
            self._rx.get_wire(wire_id)
            raise KeyError(wire_id)
        return session

    def _dispatch_events(
        self,
        session: _WireSession,
        events: list[FsmEvent],
        committed: list[CommittedOrder],
        replayed: list[CommittedOrder],
        previews: list[ValidationOutcome],
        quarantined: list[QuarantineRecord],
    ) -> None:
        for ev in events:
            if ev.kind == FsmEventKind.FRAME_PREVIEW and ev.frame is not None:
                outcome = self._validator.arbitrate_preview(ev.frame)
                if outcome.action == ValidationAction.HOLD_PREVIEW:
                    previews.append(outcome)
                elif outcome.action == ValidationAction.QUARANTINE:
                    quarantined.append(self._spool.isolate_validation_rejection(outcome))
            elif ev.kind == FsmEventKind.FRAME_COMPLETE and ev.frame is not None:
                # The FSM/validator compare the frame's declared RULE against the currently
                # active rulebook. An old-version in-flight frame therefore stays quarantined
                # as stale after a diagram update and is never re-submitted as a new command.
                outcome = self._validator.validate_and_commit(ev.frame)
                if outcome.action == ValidationAction.COMMIT_EMIT and outcome.committed_order is not None:
                    committed.append(outcome.committed_order)
                    if outcome.idempotent_replay:
                        replayed.append(outcome.committed_order)
                elif outcome.action == ValidationAction.QUARANTINE:
                    quarantined.append(self._spool.isolate_validation_rejection(outcome))
            elif ev.kind == FsmEventKind.FRAME_FAULT and ev.fault is not None:
                quarantined.append(self._spool.isolate_fsm_fault(ev.fault))

    def _drive_pipeline(
        self,
        session: _WireSession,
        payload: bytes,
        base_offset: int,
        committed: list[CommittedOrder],
        replayed: list[CommittedOrder],
        previews: list[ValidationOutcome],
        quarantined: list[QuarantineRecord],
    ) -> None:
        """Run one byte span through decoder -> lexer -> FSM -> validator/storage."""
        wire_id = session.wire_id
        already_open = session.fsm.has_open_frame
        # Re-base the decoder so token byte offsets are absolute wire offsets. The decoder
        # retains any pending multibyte sequence across chunks; reanchoring only changes the
        # cursor origin when no multibyte sequence is dangling (chunk boundaries normally
        # align, and a dangling sequence keeps its previously recorded start offset).
        if session.decoder.pending_bytes == 0:
            session.decoder.set_origin(base_offset)
        # Detect frame starts from the raw token stream and ledger their boundary.
        decoded = session.decoder.feed(payload)
        burst = self._spool.record_encoding_issues(
            wire_id,
            session.bureau_id,
            session.fsm.rulebook.rulebook_version,
            decoded.issues,
        )
        if burst is not None:
            quarantined.append(burst)
        tokens = session.lexer.feed(decoded)
        origin = session.decoder.origin_offset
        # token.byte_start is an absolute wire offset (the decoder is re-based on
        # reconnection). The in-payload index of a token is therefore byte_start - origin.
        starts = [
            (tok.byte_start, int(tok.value.strip()))
            for tok in tokens
            if tok.kind == TokenKind.START_FRAME and tok.value.strip().isdigit()
        ]

        if starts:
            # Bytes preceding the first new marker finish the frame that was already open.
            if already_open:
                lead_cut = starts[0][0] - origin
                if lead_cut > 0:
                    self._replay.append_half(wire_id, payload[:lead_cut])
            # Each frame start resets its half buffer; accumulate that frame's own span,
            # i.e. up to the next frame marker or the end of this chunk if it stays open.
            for idx, (abs_start, seq_no) in enumerate(starts):
                self._replay.begin_frame(
                    wire_id,
                    abs_start,
                    seq_no,
                    session.fsm.rulebook.rulebook_version,
                )
                self._replay.reset_half(wire_id)
                rel_start = abs_start - origin
                rel_end = (starts[idx + 1][0] - origin) if idx + 1 < len(starts) else len(payload)
                if rel_end > rel_start:
                    self._replay.append_half(wire_id, payload[rel_start:rel_end])
        elif already_open:
            # No frame boundary here; the whole chunk continues the already-open frame.
            self._replay.append_half(wire_id, payload)

        events = session.fsm.feed_tokens(tokens)
        self._dispatch_events(session, events, committed, replayed, previews, quarantined)
        self._sync_frame_lifecycle(session, events)

    def _sync_frame_lifecycle(self, session: _WireSession, events: list[FsmEvent]) -> None:
        """Reflect FSM frame boundaries (complete/fault) into the durable half-frame ledger."""
        for ev in events:
            if ev.kind == FsmEventKind.FRAME_COMPLETE and ev.frame is not None:
                self._replay.finalize_frame(
                    session.wire_id,
                    completed=True,
                    frame_end_offset=ev.frame.byte_end,
                    frame_start_offset=ev.frame.byte_start,
                    last_seq=ev.frame.seq_no,
                )
            elif ev.kind == FsmEventKind.FRAME_FAULT and ev.fault is not None:
                self._replay.finalize_frame(
                    session.wire_id,
                    completed=False,
                    frame_end_offset=ev.fault.byte_end,
                    frame_start_offset=ev.fault.byte_start,
                )

    def ingest_chunk(
        self,
        wire_id: str,
        payload: bytes,
        *,
        is_eof: bool = False,
        stream_offset: int | None = None,
    ) -> dict[str, object]:
        """Push raw wire bytes, arbitrating the resend boundary before any parsing.

        ``stream_offset`` is the absolute wire byte offset where ``payload`` begins. When
        omitted it is derived from the durable checkpoint so callers may simply resend.
        Already-acknowledged spans are suppressed (deduplicated); only the suffix past the
        checkpoint is parsed, and an open half-frame prefix is stitched back together.
        """
        session = self._get_session(wire_id)
        data = bytes(payload)
        committed: list[CommittedOrder] = []
        replayed: list[CommittedOrder] = []
        previews: list[ValidationOutcome] = []
        quarantined: list[QuarantineRecord] = []

        with session.lock:
            if stream_offset is None:
                # Default: the caller streams the next bytes contiguously, so resume right
                # after every byte consumed so far (including any open half-frame prefix).
                stream_offset = int(self._replay.state_summary(wire_id)["abs_consumed"])
            boundary = self._replay.classify(wire_id, stream_offset, data)

            new_bytes = data[boundary.replay_length :] if boundary.replay_length else data
            new_offset = boundary.new_offset

            # Only genuinely new bytes enter the bounded RX queue and the pipeline;
            # replayed already-acked bytes are never re-parsed, so ledgers stay exact-once.
            if new_bytes:
                self._rx.push(wire_id, new_bytes, is_eof=is_eof)
                drained = self._rx.drain(wire_id)
                for item in drained:
                    self._drive_pipeline(
                        session,
                        item.payload,
                        new_offset,
                        committed,
                        replayed,
                        previews,
                        quarantined,
                    )
                    new_offset += item.byte_length
                self._replay.advance_consumed(wire_id, len(new_bytes))
                self._replay.clear_pending_rebuild(wire_id)

            if is_eof:
                self._flush_wire_eof(session, committed, replayed, previews, quarantined)

            self._replay.persist(wire_id)
            checkpoint = self._replay.live_view(wire_id)

        return {
            "wire_id": wire_id,
            "stream_offset": stream_offset,
            "byte_length": len(data),
            "is_eof": is_eof,
            "replay_boundary": boundary.to_dict(),
            "new_bytes_processed": boundary.new_length,
            "replayed_bytes_suppressed": boundary.replay_length,
            "committed_orders": [o.to_dict() for o in committed],
            "idempotent_replays": [o.to_dict() for o in replayed],
            "held_previews": [p.to_dict() for p in previews],
            "quarantined": [q.to_dict() for q in quarantined],
            "fsm_state": session.fsm.state.value,
            "checkpoint": checkpoint.to_dict() if checkpoint is not None else None,
        }

    def _flush_wire_eof(
        self,
        session: _WireSession,
        committed: list[CommittedOrder],
        replayed: list[CommittedOrder],
        previews: list[ValidationOutcome],
        quarantined: list[QuarantineRecord],
    ) -> None:
        flushed = session.decoder.flush()
        if flushed.issues:
            burst = self._spool.record_encoding_issues(
                session.wire_id,
                session.bureau_id,
                session.fsm.rulebook.rulebook_version,
                flushed.issues,
            )
            if burst is not None:
                quarantined.append(burst)
        tail_tokens = session.lexer.feed(flushed) + session.lexer.finish()
        tail_events = session.fsm.feed_tokens(tail_tokens) + session.fsm.finish()
        truncation_events = {
            id(ev)
            for ev in tail_events
            if ev.kind == FsmEventKind.FRAME_FAULT
            and ev.fault is not None
            and ev.fault.error_code.value == "ERR_TRUNCATED_FRAME"
        }
        # Persist quarantine outcomes first (idempotent), but keep frame-boundary bookkeeping
        # for truncations separate so the durable offset can roll back to the frame start.
        self._dispatch_events(session, tail_events, committed, replayed, previews, quarantined)
        non_truncation = [
            ev
            for ev in tail_events
            if id(ev) not in truncation_events
        ]
        self._sync_frame_lifecycle(session, non_truncation)
        if truncation_events:
            # A truncated half-frame never reached a safe boundary; roll the checkpoint
            # back to its start so a later reconnect can resend the full frame cleanly.
            self._replay.truncate_open_frame(session.wire_id)

    def finish_wire(self, wire_id: str) -> dict[str, object]:
        """Signal EOF on a wire, flushing pending UTF-8 bytes and truncating open frames."""
        return self.ingest_chunk(wire_id, b"", is_eof=True)

    def wire_orders_snapshot(self, wire_id: str) -> dict[str, object]:
        """Return committed orders, pending previews, quarantines, and live metrics for a wire."""
        session = self._get_session(wire_id)
        with session.lock:
            decoder_stats = session.decoder.stats().to_dict()
            lexer_stats = session.lexer.stats().to_dict()
            fsm_stats = session.fsm.stats().to_dict()
        orders = self._store.list_orders(wire_id=wire_id)
        quarantines = self._spool.list_records(wire_id=wire_id)
        previews = self._validator.pending_previews(wire_id=wire_id)
        return {
            "wire_id": wire_id,
            "bureau_id": session.bureau_id,
            "orders": [o.to_dict() for o in orders],
            "pending_previews": [p.to_dict() for p in previews],
            "quarantined": [q.to_dict() for q in quarantines],
            "spool_summary": self._spool.summary(wire_id=wire_id).to_dict(),
            "replay": self._replay.state_summary(wire_id),
            "telemetry": {
                "rx": self._rx.get_wire(wire_id).metrics().to_dict(),
                "decoder": decoder_stats,
                "lexer": lexer_stats,
                "fsm": fsm_stats,
            },
        }

    def list_wires(self) -> list[dict[str, object]]:
        with self._lock:
            sessions = list(self._sessions.values())
        return [
            {
                "wire_id": s.wire_id,
                "bureau_id": s.bureau_id,
                "rulebook_version": s.fsm.rulebook.rulebook_version,
                "fsm_state": s.fsm.state.value,
                "rx": self._rx.get_wire(s.wire_id).metrics().to_dict(),
            }
            for s in sorted(sessions, key=lambda item: item.wire_id)
        ]

    def health_snapshot(self) -> dict[str, object]:
        return {
            "status": "ok",
            "journal_mode": self._store.journal_mode(),
            "active_wires": len(self._rx.list_wire_ids()),
            "validator_stats": self._validator.stats(),
            "spool_summary": self._spool.summary().to_dict(),
        }
