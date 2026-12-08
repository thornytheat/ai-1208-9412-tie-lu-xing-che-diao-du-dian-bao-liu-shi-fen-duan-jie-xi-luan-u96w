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
from .segment_lexer import IncrementalTelegraphLexer, LexerLimits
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
        )
        with self._lock:
            self._sessions[wire_id] = session
        return {
            "wire_id": wire_id,
            "bureau_id": bureau_id,
            "rulebook": rulebook.to_dict(),
            "max_queue_bytes": max_queue_bytes,
            "max_chunk_bytes": max_chunk_bytes,
        }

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
        events: list[FsmEvent],
        committed: list[CommittedOrder],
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
                outcome = self._validator.validate_and_commit(ev.frame)
                if outcome.action == ValidationAction.COMMIT_EMIT and outcome.committed_order is not None:
                    committed.append(outcome.committed_order)
                elif outcome.action == ValidationAction.QUARANTINE:
                    quarantined.append(self._spool.isolate_validation_rejection(outcome))
            elif ev.kind == FsmEventKind.FRAME_FAULT and ev.fault is not None:
                quarantined.append(self._spool.isolate_fsm_fault(ev.fault))

    def ingest_chunk(
        self,
        wire_id: str,
        payload: bytes,
        *,
        is_eof: bool = False,
    ) -> dict[str, object]:
        """Push raw wire bytes into bounded RX queue and drive incremental parsing."""
        session = self._get_session(wire_id)
        chunk = self._rx.push(wire_id, payload, is_eof=is_eof)
        committed: list[CommittedOrder] = []
        previews: list[ValidationOutcome] = []
        quarantined: list[QuarantineRecord] = []

        with session.lock:
            drained = self._rx.drain(wire_id)
            for item in drained:
                decoded = session.decoder.feed(item.payload)
                burst = self._spool.record_encoding_issues(
                    wire_id,
                    session.bureau_id,
                    session.fsm.rulebook.rulebook_version,
                    decoded.issues,
                )
                if burst is not None:
                    quarantined.append(burst)
                tokens = session.lexer.feed(decoded)
                events = session.fsm.feed_tokens(tokens)
                self._dispatch_events(events, committed, previews, quarantined)

                if item.is_eof:
                    flushed = session.decoder.flush()
                    if flushed.issues:
                        self._spool.record_encoding_issues(
                            wire_id,
                            session.bureau_id,
                            session.fsm.rulebook.rulebook_version,
                            flushed.issues,
                        )
                    tail_tokens = session.lexer.feed(flushed) + session.lexer.finish()
                    tail_events = session.fsm.feed_tokens(tail_tokens) + session.fsm.finish()
                    self._dispatch_events(tail_events, committed, previews, quarantined)

        return {
            "wire_id": wire_id,
            "chunk_seq": chunk.chunk_seq,
            "byte_offset": chunk.byte_offset,
            "byte_length": chunk.byte_length,
            "is_eof": is_eof,
            "committed_orders": [o.to_dict() for o in committed],
            "held_previews": [p.to_dict() for p in previews],
            "quarantined": [q.to_dict() for q in quarantined],
            "fsm_state": session.fsm.state.value,
        }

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
