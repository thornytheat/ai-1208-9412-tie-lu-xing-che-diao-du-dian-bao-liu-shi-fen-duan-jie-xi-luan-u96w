"""Quarantine spool and ZCZC resynchronization coordinator."""

from __future__ import annotations

from collections import Counter, deque
import threading

from ..bureau_log.service import BureauLogStore
from ..encoding_repair.contracts import RepairIssue
from ..order_wire_fsm.contracts import FrameFault, FsmErrorCode
from ..track_validator.contracts import PreviewAdvisory, ValidationOutcome
from .contracts import QuarantineRecord, QuarantineSource, ResyncAnchor, SpoolSummary

RESYNC_FAULT_CODES = frozenset(
    {
        FsmErrorCode.ERR_MISSING_TERMINATOR,
        FsmErrorCode.ERR_TRUNCATED_FRAME,
        FsmErrorCode.ERR_INVALID_SEQ_HEADER,
        FsmErrorCode.ERR_FRAME_OVERFLOW,
        FsmErrorCode.ERR_GARBLED_ENCODING,
        FsmErrorCode.ERR_STRAY_PREAMBLE,
    }
)


class GarbledSpoolService:
    """Isolates garbled half-frames, conflicts, and stale commands while tracking resyncs."""

    def __init__(self, store: BureauLogStore, *, max_memory_records: int = 512) -> None:
        self._store = store
        self._max_memory_records = max(16, max_memory_records)
        self._lock = threading.Lock()
        self._records_by_wire: dict[str, deque[QuarantineRecord]] = {}
        self._encoding_issues_by_wire: dict[str, deque[RepairIssue]] = {}
        self._resync_counts: Counter[str] = Counter()
        self._total_encoding_issues: Counter[str] = Counter()
        self._total_by_code: Counter[str] = Counter()
        self._total_by_source: Counter[str] = Counter()
        self._wire_by_code: dict[str, Counter[str]] = {}
        self._wire_by_source: dict[str, Counter[str]] = {}
        self._suppressed_duplicates: Counter[str] = Counter()

    def _append_record(self, rec: QuarantineRecord, *, triggered_resync: bool) -> QuarantineRecord:
        with self._lock:
            buf = self._records_by_wire.get(rec.wire_id)
            if buf is None:
                buf = deque(maxlen=self._max_memory_records)
                self._records_by_wire[rec.wire_id] = buf
            buf.append(rec)
            self._total_by_code[rec.error_code] += 1
            self._total_by_source[rec.source.value] += 1
            self._wire_by_code.setdefault(rec.wire_id, Counter())[rec.error_code] += 1
            self._wire_by_source.setdefault(rec.wire_id, Counter())[rec.source.value] += 1
            if triggered_resync:
                self._resync_counts[rec.wire_id] += 1
        return rec

    def _note_suppressed(self, wire_id: str) -> None:
        with self._lock:
            self._suppressed_duplicates[wire_id] += 1

    def isolate_fsm_fault(self, fault: FrameFault) -> QuarantineRecord:
        """Persist and spool a protocol/half-frame fault emitted by OrderWireFSM.

        Replaying the same already-journaled fault returns the original record without
        inserting a duplicate ledger row or growing in-memory counters.
        """
        # Stale-rulebook faults carry a command id and must collapse with the preview-stage
        # quarantine written during a timetable switch for the same logical command.
        if fault.error_code.value == "ERR_STALE_RULEBOOK_VERSION" and fault.cmd_no:
            dedup_key = self._store.build_command_dedup_key(
                wire_id=fault.wire_id,
                error_code=fault.error_code.value,
                cmd_no=fault.cmd_no,
            )
        else:
            dedup_key = self._store.build_quarantine_dedup_key(
                error_code=fault.error_code.value,
                rulebook_version=fault.rulebook_version,
                byte_start=fault.byte_start,
                byte_end=fault.byte_end,
                cmd_no=fault.cmd_no,
            )
        audit_id, inserted = self._store.record_quarantine_ex(
            wire_id=fault.wire_id,
            bureau_id=fault.bureau_id,
            error_code=fault.error_code.value,
            rulebook_version=fault.rulebook_version,
            byte_start=fault.byte_start,
            byte_end=fault.byte_end,
            reason=fault.reason,
            raw_preview=fault.raw_preview,
            dedup_key=dedup_key,
            cmd_no=fault.cmd_no,
        )
        triggered_resync = fault.error_code in RESYNC_FAULT_CODES
        record = QuarantineRecord(
            record_id=audit_id,
            wire_id=fault.wire_id,
            bureau_id=fault.bureau_id,
            source=QuarantineSource.FSM_PROTOCOL,
            error_code=fault.error_code.value,
            rulebook_version=fault.rulebook_version,
            byte_start=fault.byte_start,
            byte_end=fault.byte_end,
            reason=fault.reason,
            cmd_no=fault.cmd_no,
            raw_preview=fault.raw_preview,
            resync_target="NEXT_ZCZC" if triggered_resync else "FRAME_DISCARDED",
        )
        # Replay of an already-journaled fault: keep ledger and counters unchanged.
        if not inserted:
            self._note_suppressed(fault.wire_id)
            return record
        return self._append_record(record, triggered_resync=triggered_resync)

    def isolate_validation_rejection(self, outcome: ValidationOutcome) -> QuarantineRecord:
        """Persist and spool a domain/conflict rejection from TrackOrderValidator."""
        err_code = outcome.error_code.value if outcome.error_code else "ERR_VALIDATION_REJECTED"
        if outcome.cmd_no:
            # Command-level rejections (stale rulebook, conflict, bad payload...) dedup on
            # the command identity so preview-stage and completion-stage logs collapse to one.
            dedup_key = self._store.build_command_dedup_key(
                wire_id=outcome.wire_id,
                error_code=err_code,
                cmd_no=outcome.cmd_no,
            )
        else:
            dedup_key = self._store.build_quarantine_dedup_key(
                error_code=err_code,
                rulebook_version=outcome.rulebook_version,
                byte_start=outcome.byte_start,
                byte_end=outcome.byte_end,
                cmd_no=outcome.cmd_no,
            )
        audit_id, inserted = self._store.record_quarantine_ex(
            wire_id=outcome.wire_id,
            bureau_id=outcome.bureau_id,
            error_code=err_code,
            rulebook_version=outcome.rulebook_version,
            byte_start=outcome.byte_start,
            byte_end=outcome.byte_end,
            reason=outcome.reason,
            raw_preview=f"CMD={outcome.cmd_no} CONFLICT={outcome.conflicting_cmd}".strip(),
            dedup_key=dedup_key,
            cmd_no=outcome.cmd_no,
        )
        record = QuarantineRecord(
            record_id=audit_id,
            wire_id=outcome.wire_id,
            bureau_id=outcome.bureau_id,
            source=QuarantineSource.TRACK_VALIDATOR,
            error_code=err_code,
            rulebook_version=outcome.rulebook_version,
            byte_start=outcome.byte_start,
            byte_end=outcome.byte_end,
            reason=outcome.reason,
            cmd_no=outcome.cmd_no,
            conflicting_cmd=outcome.conflicting_cmd,
            raw_preview=f"CMD={outcome.cmd_no}",
            resync_target="NEXT_ZCZC",
        )
        if not inserted:
            self._note_suppressed(outcome.wire_id)
            return record
        return self._append_record(record, triggered_resync=False)

    def record_encoding_issues(
        self,
        wire_id: str,
        bureau_id: str,
        rulebook_version: str,
        issues: tuple[RepairIssue, ...],
        *,
        burst_threshold: int = 8,
    ) -> QuarantineRecord | None:
        """Log incremental UTF-8 repair diagnostics and quarantine severe noise bursts."""
        if not issues:
            return None
        with self._lock:
            buf = self._encoding_issues_by_wire.get(wire_id)
            if buf is None:
                buf = deque(maxlen=self._max_memory_records)
                self._encoding_issues_by_wire[wire_id] = buf
            buf.extend(issues)
            self._total_encoding_issues[wire_id] += len(issues)

        if len(issues) < burst_threshold:
            return None

        byte_start = issues[0].byte_offset
        byte_end = issues[-1].byte_offset + issues[-1].byte_length
        raw_preview = " ".join(i.raw_hex for i in issues[:12])
        reason = f"high-density UTF-8 interference burst ({len(issues)} invalid runs)"
        dedup_key = self._store.build_quarantine_dedup_key(
            error_code="ERR_ENCODING_BURST",
            rulebook_version=rulebook_version,
            byte_start=byte_start,
            byte_end=byte_end,
        )
        audit_id, inserted = self._store.record_quarantine_ex(
            wire_id=wire_id,
            bureau_id=bureau_id,
            error_code="ERR_ENCODING_BURST",
            rulebook_version=rulebook_version,
            byte_start=byte_start,
            byte_end=byte_end,
            reason=reason,
            raw_preview=raw_preview,
            dedup_key=dedup_key,
        )
        record = QuarantineRecord(
            record_id=audit_id,
            wire_id=wire_id,
            bureau_id=bureau_id,
            source=QuarantineSource.ENCODING_BURST,
            error_code="ERR_ENCODING_BURST",
            rulebook_version=rulebook_version,
            byte_start=byte_start,
            byte_end=byte_end,
            reason=reason,
            raw_preview=raw_preview,
            resync_target="NEXT_ZCZC",
        )
        if not inserted:
            self._note_suppressed(wire_id)
            return record
        return self._append_record(record, triggered_resync=True)

    def isolate_stale_previews(
        self,
        evicted_previews: list[PreviewAdvisory],
        new_rulebook_version: str,
    ) -> list[QuarantineRecord]:
        """Quarantine in-flight previews invalidated by a timetable version switch."""
        created: list[QuarantineRecord] = []
        for adv in evicted_previews:
            reason = (
                f"in-flight preview CMD={adv.cmd_no} superseded by timetable switch "
                f"from {adv.rulebook_version} to {new_rulebook_version}"
            )
            raw_preview = f"PREVIEW seq={adv.seq_no} CMD={adv.cmd_no}"
            # One logical stale command is journaled once whether it is caught at preview
            # eviction during a switch or at full-frame validation after reconnection.
            dedup_key = self._store.build_command_dedup_key(
                wire_id=adv.wire_id,
                error_code="ERR_STALE_RULEBOOK_VERSION",
                cmd_no=adv.cmd_no,
            )
            audit_id, inserted = self._store.record_quarantine_ex(
                wire_id=adv.wire_id,
                bureau_id=adv.bureau_id,
                error_code="ERR_STALE_RULEBOOK_VERSION",
                rulebook_version=adv.rulebook_version,
                byte_start=0,
                byte_end=0,
                reason=reason,
                raw_preview=raw_preview,
                dedup_key=dedup_key,
                cmd_no=adv.cmd_no,
            )
            rec = QuarantineRecord(
                record_id=audit_id,
                wire_id=adv.wire_id,
                bureau_id=adv.bureau_id,
                source=QuarantineSource.TIMETABLE_SWITCH,
                error_code="ERR_STALE_RULEBOOK_VERSION",
                rulebook_version=adv.rulebook_version,
                byte_start=0,
                byte_end=0,
                reason=reason,
                cmd_no=adv.cmd_no,
                raw_preview=raw_preview,
                resync_target="NEXT_ZCZC",
            )
            if not inserted:
                self._note_suppressed(adv.wire_id)
                continue
            created.append(self._append_record(rec, triggered_resync=True))
        return created

    def scan_raw_resync_anchors(self, raw_wire: bytes) -> list[ResyncAnchor]:
        """Locate all ZCZC frame resynchronization anchors inside raw noisy wire bytes."""
        anchors: list[ResyncAnchor] = []
        marker = b"ZCZC"
        search_pos = 0
        last_boundary = 0
        total_len = len(raw_wire)
        while search_pos < total_len:
            idx = raw_wire.find(marker, search_pos)
            if idx == -1:
                break
            after = idx + 4
            valid_sep = after == total_len or raw_wire[after : after + 1] in (b" ", b"\t", b"\r", b"\n")
            if valid_sep:
                eol = raw_wire.find(b"\n", idx)
                end = eol if eol != -1 else min(total_len, idx + 48)
                preview = raw_wire[idx:end].decode("utf-8", errors="replace").strip()
                noise_gap = max(0, idx - last_boundary)
                anchors.append(
                    ResyncAnchor(
                        byte_offset=idx,
                        header_preview=preview,
                        preceded_by_noise_bytes=noise_gap,
                    )
                )
                nnnn_idx = raw_wire.find(b"NNNN", after)
                last_boundary = nnnn_idx + 4 if nnnn_idx != -1 else end
            search_pos = idx + 4
        return anchors

    def list_records(self, wire_id: str | None = None) -> list[QuarantineRecord]:
        with self._lock:
            if wire_id is not None:
                return list(self._records_by_wire.get(wire_id, ()))
            out: list[QuarantineRecord] = []
            for buf in self._records_by_wire.values():
                out.extend(buf)
        out.sort(key=lambda r: r.record_id)
        return out

    def list_encoding_issues(self, wire_id: str) -> list[RepairIssue]:
        with self._lock:
            return list(self._encoding_issues_by_wire.get(wire_id, ()))

    def summary(self, wire_id: str | None = None) -> SpoolSummary:
        with self._lock:
            if wire_id is not None:
                by_code = dict(self._wire_by_code.get(wire_id, Counter()))
                by_source = dict(self._wire_by_source.get(wire_id, Counter()))
                return SpoolSummary(
                    total_quarantined=sum(by_code.values()),
                    resync_count=self._resync_counts.get(wire_id, 0),
                    encoding_issues_logged=self._total_encoding_issues.get(wire_id, 0),
                    by_error_code=by_code,
                    by_source=by_source,
                    replay_duplicates_suppressed=self._suppressed_duplicates.get(wire_id, 0),
                )
            return SpoolSummary(
                total_quarantined=sum(self._total_by_code.values()),
                resync_count=sum(self._resync_counts.values()),
                encoding_issues_logged=sum(self._total_encoding_issues.values()),
                by_error_code=dict(self._total_by_code),
                by_source=dict(self._total_by_source),
                replay_duplicates_suppressed=sum(self._suppressed_duplicates.values()),
            )
