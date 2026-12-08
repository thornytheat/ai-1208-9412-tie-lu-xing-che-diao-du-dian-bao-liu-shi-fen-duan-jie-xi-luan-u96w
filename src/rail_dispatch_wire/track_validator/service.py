"""Early-emit vs full-order buffering arbiter and railway track-block validator."""

from __future__ import annotations

from datetime import datetime
import re
import threading

from ..bureau_log.contracts import (
    BureauLogError,
    BureauLogErrorCode,
    OrderCommitRequest,
    TimetableRulebook,
)
from ..bureau_log.service import BureauLogStore
from ..order_wire_fsm.contracts import ParsedDispatchFrame
from .contracts import (
    ParsedTrackSpec,
    ParsedWindowSpec,
    PreviewAdvisory,
    ValidationAction,
    ValidationErrorCode,
    ValidationOutcome,
)

CMD_NO_RE = re.compile(r"^[A-Z0-9][A-Z0-9_-]{2,31}$")
STATION_RE = re.compile(r"^[A-Z]{2,6}$")
TRACK_ID_RE = re.compile(r"^[A-Z0-9][A-Z0-9_-]{0,15}$")
WINDOW_FMT = "%Y-%m-%d %H:%M"


class TrackOrderValidator:
    """Validates track-block intervals, station codes, conflicts, and commit safety.

    Enforces strict full-order buffering before execution: incomplete metadata previews
    are held as non-executable advisories and only NNNN-terminated frames that pass
    rulebook version, track code, time window, and occupation checks are committed.
    """

    def __init__(self, store: BureauLogStore) -> None:
        self._store = store
        self._lock = threading.Lock()
        self._pending_previews: dict[tuple[str, str], PreviewAdvisory] = {}
        self._stats = {
            "previews_held": 0,
            "orders_committed": 0,
            "idempotent_replays": 0,
            "orders_quarantined": 0,
            "stale_previews_invalidated": 0,
        }

    def parse_track(
        self,
        raw_track: str,
        rulebook: TimetableRulebook,
    ) -> tuple[ParsedTrackSpec | None, str]:
        """Parse and validate `STATION/TRACK` against active bureau station prefixes."""
        cleaned = raw_track.strip().upper()
        if "/" not in cleaned:
            return None, f"track code missing '/': {raw_track!r}"
        parts = cleaned.split("/")
        if len(parts) != 2:
            return None, f"track code must have exactly one '/': {raw_track!r}"
        station_code, track_id = parts[0].strip(), parts[1].strip()
        if not STATION_RE.match(station_code):
            return None, f"invalid station code format: {station_code!r}"
        if not TRACK_ID_RE.match(track_id):
            return None, f"invalid track id format: {track_id!r}"
        if rulebook.allowed_station_prefixes:
            if not any(station_code.startswith(pref.upper()) for pref in rulebook.allowed_station_prefixes):
                return (
                    None,
                    (
                        f"station {station_code} not authorized under bureau "
                        f"{rulebook.bureau_id} rulebook {rulebook.rulebook_version}"
                    ),
                )
        return ParsedTrackSpec(station_code=station_code, track_id=track_id), ""

    def parse_window(
        self,
        raw_window: str,
        rulebook: TimetableRulebook,
    ) -> tuple[ParsedWindowSpec | None, str]:
        """Parse and validate `YYYY-MM-DD HH:MM..YYYY-MM-DD HH:MM` track-block interval."""
        cleaned = raw_window.strip()
        if ".." not in cleaned:
            return None, f"window missing '..' delimiter: {raw_window!r}"
        parts = cleaned.split("..")
        if len(parts) != 2:
            return None, f"window must have exactly start..end: {raw_window!r}"
        start_s, end_s = parts[0].strip(), parts[1].strip()
        try:
            start_dt = datetime.strptime(start_s, WINDOW_FMT)
            end_dt = datetime.strptime(end_s, WINDOW_FMT)
        except ValueError as exc:
            return None, f"invalid timestamp format in window {raw_window!r}: {exc}"
        if end_dt <= start_dt:
            return None, f"window end {end_s} must be strictly after start {start_s}"
        duration_min = int((end_dt - start_dt).total_seconds() // 60)
        if duration_min < rulebook.min_window_minutes:
            return (
                None,
                f"window duration {duration_min}m < minimum {rulebook.min_window_minutes}m",
            )
        if duration_min > rulebook.max_window_minutes:
            return (
                None,
                f"window duration {duration_min}m > maximum {rulebook.max_window_minutes}m",
            )
        return (
            ParsedWindowSpec(
                window_start=start_dt.strftime(WINDOW_FMT),
                window_end=end_dt.strftime(WINDOW_FMT),
                duration_minutes=duration_min,
            ),
            "",
        )

    def _quarantine_outcome(
        self,
        frame: ParsedDispatchFrame,
        code: ValidationErrorCode,
        reason: str,
        *,
        conflicting_cmd: str = "",
    ) -> ValidationOutcome:
        with self._lock:
            self._stats["orders_quarantined"] += 1
        return ValidationOutcome(
            action=ValidationAction.QUARANTINE,
            wire_id=frame.wire_id,
            bureau_id=frame.bureau_id,
            cmd_no=frame.cmd_no,
            rulebook_version=frame.rulebook_version,
            byte_start=frame.byte_start,
            byte_end=frame.byte_end,
            error_code=code,
            reason=reason,
            conflicting_cmd=conflicting_cmd,
        )

    def arbitrate_preview(self, frame: ParsedDispatchFrame) -> ValidationOutcome:
        """Buffer an incomplete frame preview without executing or committing it."""
        if frame.complete:
            return self.validate_and_commit(frame)
        try:
            rulebook = self._store.get_timetable(frame.bureau_id)
        except BureauLogError as exc:
            return self._quarantine_outcome(
                frame,
                ValidationErrorCode.ERR_BUREAU_NOT_FOUND,
                exc.message,
            )

        notes: list[str] = []
        if frame.rulebook_version != rulebook.rulebook_version:
            notes.append(
                f"stale version {frame.rulebook_version} != active {rulebook.rulebook_version}"
            )
        _, track_err = self.parse_track(frame.track_raw, rulebook)
        if track_err:
            notes.append(track_err)
        _, win_err = self.parse_window(frame.window_raw, rulebook)
        if win_err:
            notes.append(win_err)

        advisory = PreviewAdvisory(
            wire_id=frame.wire_id,
            bureau_id=frame.bureau_id,
            cmd_no=frame.cmd_no,
            seq_no=frame.seq_no,
            rulebook_version=frame.rulebook_version,
            precheck_ok=not notes,
            advisory_note="; ".join(notes) if notes else "awaiting NNNN terminator",
        )
        with self._lock:
            self._pending_previews[(frame.wire_id, frame.cmd_no)] = advisory
            self._stats["previews_held"] += 1

        return ValidationOutcome(
            action=ValidationAction.HOLD_PREVIEW,
            wire_id=frame.wire_id,
            bureau_id=frame.bureau_id,
            cmd_no=frame.cmd_no,
            rulebook_version=frame.rulebook_version,
            byte_start=frame.byte_start,
            byte_end=frame.byte_end,
            preview=advisory,
            reason=advisory.advisory_note,
        )

    def validate_and_commit(
        self,
        frame: ParsedDispatchFrame,
        *,
        expected_revision: int | None = None,
    ) -> ValidationOutcome:
        """Strictly validate a completed frame and atomically commit its track block."""
        if not frame.complete:
            return self._quarantine_outcome(
                frame,
                ValidationErrorCode.ERR_EARLY_EMIT_BLOCKED,
                "refused to commit incomplete frame prior to NNNN terminator",
            )

        with self._lock:
            self._pending_previews.pop((frame.wire_id, frame.cmd_no), None)

        try:
            rulebook = self._store.get_timetable(frame.bureau_id)
        except BureauLogError as exc:
            return self._quarantine_outcome(
                frame,
                ValidationErrorCode.ERR_BUREAU_NOT_FOUND,
                exc.message,
            )

        if frame.rulebook_version != rulebook.rulebook_version:
            return self._quarantine_outcome(
                frame,
                ValidationErrorCode.ERR_STALE_RULEBOOK_VERSION,
                f"frame rulebook {frame.rulebook_version} != active {rulebook.rulebook_version}",
            )

        cmd_no = frame.cmd_no.strip().upper()
        if not CMD_NO_RE.match(cmd_no):
            return self._quarantine_outcome(
                frame,
                ValidationErrorCode.ERR_INVALID_CMD_FORMAT,
                f"invalid command number format: {frame.cmd_no!r}",
            )

        track_spec, track_err = self.parse_track(frame.track_raw, rulebook)
        if track_spec is None:
            return self._quarantine_outcome(
                frame,
                ValidationErrorCode.ERR_INVALID_TRACK_CODE,
                track_err,
            )

        window_spec, win_err = self.parse_window(frame.window_raw, rulebook)
        if window_spec is None:
            return self._quarantine_outcome(
                frame,
                ValidationErrorCode.ERR_INVALID_WINDOW,
                win_err,
            )

        req = OrderCommitRequest(
            wire_id=frame.wire_id,
            bureau_id=frame.bureau_id,
            cmd_no=cmd_no,
            seq_no=frame.seq_no,
            rulebook_version=frame.rulebook_version,
            line_name=frame.line_name.strip(),
            station_code=track_spec.station_code,
            track_id=track_spec.track_id,
            window_start=window_spec.window_start,
            window_end=window_spec.window_end,
            text_body=frame.text_body,
        )

        try:
            result = self._store.commit_order(req, expected_revision=expected_revision)
        except BureauLogError as exc:
            mapping = {
                BureauLogErrorCode.ERR_TRACK_CONFLICT: ValidationErrorCode.ERR_TRACK_CONFLICT,
                BureauLogErrorCode.ERR_CMD_PAYLOAD_CONFLICT: ValidationErrorCode.ERR_CMD_PAYLOAD_CONFLICT,
                BureauLogErrorCode.ERR_STALE_RULEBOOK_VERSION: ValidationErrorCode.ERR_STALE_RULEBOOK_VERSION,
                BureauLogErrorCode.ERR_REVISION_CONFLICT: ValidationErrorCode.ERR_REVISION_CONFLICT,
                BureauLogErrorCode.ERR_BUREAU_NOT_FOUND: ValidationErrorCode.ERR_BUREAU_NOT_FOUND,
            }
            vcode = mapping.get(exc.code, ValidationErrorCode.ERR_REVISION_CONFLICT)
            return self._quarantine_outcome(
                frame,
                vcode,
                exc.message,
                conflicting_cmd=exc.conflicting_cmd,
            )

        with self._lock:
            self._stats["orders_committed"] += 1
            if result.idempotent_replay:
                self._stats["idempotent_replays"] += 1

        return ValidationOutcome(
            action=ValidationAction.COMMIT_EMIT,
            wire_id=frame.wire_id,
            bureau_id=frame.bureau_id,
            cmd_no=cmd_no,
            rulebook_version=frame.rulebook_version,
            byte_start=frame.byte_start,
            byte_end=frame.byte_end,
            committed_order=result.order,
            idempotent_replay=result.idempotent_replay,
            reason="idempotent_replay" if result.idempotent_replay else "committed",
        )

    def invalidate_previews_for_version(
        self,
        bureau_id: str,
        active_version: str,
    ) -> list[PreviewAdvisory]:
        """Evict buffered previews belonging to superseded timetable versions."""
        evicted: list[PreviewAdvisory] = []
        with self._lock:
            stale_keys = [
                key
                for key, adv in self._pending_previews.items()
                if adv.bureau_id == bureau_id and adv.rulebook_version != active_version
            ]
            for key in stale_keys:
                evicted.append(self._pending_previews.pop(key))
            self._stats["stale_previews_invalidated"] += len(evicted)
        return evicted

    def pending_previews(self, wire_id: str | None = None) -> list[PreviewAdvisory]:
        with self._lock:
            items = list(self._pending_previews.values())
        if wire_id is not None:
            return [a for a in items if a.wire_id == wire_id]
        return items

    def stats(self) -> dict[str, int]:
        with self._lock:
            return dict(self._stats)
