"""SQLite WAL persistence for timetable versions, track occupations, and rollback audits."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
import threading

from .contracts import (
    BureauLogError,
    BureauLogErrorCode,
    CommitResult,
    CommittedOrder,
    OrderCommitRequest,
    OrderCommitStatus,
    RollbackAuditRecord,
    TimetableRulebook,
)


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


class BureauLogStore:
    """Thread-safe SQLite WAL store for railway bureau rules and dispatch orders."""

    def __init__(self, db_path: str | Path) -> None:
        self._db_path = Path(db_path)
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(
            str(self._db_path),
            timeout=10.0,
            isolation_level=None,
            check_same_thread=False,
        )
        self._conn.row_factory = sqlite3.Row
        self._initialize_schema()

    @property
    def db_path(self) -> Path:
        return self._db_path

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def _initialize_schema(self) -> None:
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.execute("PRAGMA synchronous=NORMAL;")
            self._conn.execute("PRAGMA foreign_keys=ON;")
            self._conn.execute("PRAGMA busy_timeout=5000;")
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS bureau_timetables (
                    bureau_id TEXT PRIMARY KEY,
                    rulebook_version TEXT NOT NULL,
                    revision INTEGER NOT NULL DEFAULT 1,
                    allowed_station_prefixes TEXT NOT NULL,
                    min_window_minutes INTEGER NOT NULL DEFAULT 5,
                    max_window_minutes INTEGER NOT NULL DEFAULT 360,
                    max_repair_ratio REAL NOT NULL DEFAULT 0.05,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS dispatch_orders (
                    order_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    wire_id TEXT NOT NULL,
                    bureau_id TEXT NOT NULL,
                    cmd_no TEXT NOT NULL,
                    seq_no INTEGER NOT NULL,
                    rulebook_version TEXT NOT NULL,
                    line_name TEXT NOT NULL,
                    station_code TEXT NOT NULL,
                    track_id TEXT NOT NULL,
                    track_key TEXT NOT NULL,
                    window_start TEXT NOT NULL,
                    window_end TEXT NOT NULL,
                    text_body TEXT NOT NULL,
                    payload_hash TEXT NOT NULL,
                    status TEXT NOT NULL,
                    bureau_revision INTEGER NOT NULL,
                    committed_at TEXT NOT NULL,
                    UNIQUE (bureau_id, cmd_no)
                );

                CREATE INDEX IF NOT EXISTS idx_orders_track_status
                    ON dispatch_orders (bureau_id, track_key, status);

                CREATE INDEX IF NOT EXISTS idx_orders_wire
                    ON dispatch_orders (wire_id, order_id);

                CREATE TABLE IF NOT EXISTS quarantine_audit (
                    audit_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    wire_id TEXT NOT NULL,
                    bureau_id TEXT NOT NULL,
                    error_code TEXT NOT NULL,
                    rulebook_version TEXT NOT NULL,
                    byte_start INTEGER NOT NULL,
                    byte_end INTEGER NOT NULL,
                    reason TEXT NOT NULL,
                    raw_preview TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS rollback_audit (
                    audit_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    bureau_id TEXT NOT NULL,
                    from_version TEXT NOT NULL,
                    to_version TEXT NOT NULL,
                    from_revision INTEGER NOT NULL,
                    to_revision INTEGER NOT NULL,
                    recalled_cmd_nos TEXT NOT NULL,
                    reason TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                """
            )

    def journal_mode(self) -> str:
        with self._lock:
            row = self._conn.execute("PRAGMA journal_mode;").fetchone()
            return str(row[0]).lower() if row else ""

    def _row_to_timetable(self, row: sqlite3.Row) -> TimetableRulebook:
        prefixes = tuple(json.loads(row["allowed_station_prefixes"]))
        return TimetableRulebook(
            bureau_id=row["bureau_id"],
            rulebook_version=row["rulebook_version"],
            revision=int(row["revision"]),
            allowed_station_prefixes=prefixes,
            min_window_minutes=int(row["min_window_minutes"]),
            max_window_minutes=int(row["max_window_minutes"]),
            max_repair_ratio=float(row["max_repair_ratio"]),
            updated_at=row["updated_at"],
        )

    def _row_to_order(self, row: sqlite3.Row) -> CommittedOrder:
        return CommittedOrder(
            order_id=int(row["order_id"]),
            wire_id=row["wire_id"],
            bureau_id=row["bureau_id"],
            cmd_no=row["cmd_no"],
            seq_no=int(row["seq_no"]),
            rulebook_version=row["rulebook_version"],
            line_name=row["line_name"],
            station_code=row["station_code"],
            track_id=row["track_id"],
            track_key=row["track_key"],
            window_start=row["window_start"],
            window_end=row["window_end"],
            text_body=row["text_body"],
            payload_hash=row["payload_hash"],
            status=OrderCommitStatus(row["status"]),
            bureau_revision=int(row["bureau_revision"]),
            committed_at=row["committed_at"],
        )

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
        """Create initial timetable rulebook for a bureau or return existing if identical."""
        if not bureau_id or not rulebook_version:
            raise BureauLogError(
                BureauLogErrorCode.ERR_INVALID_ARGUMENT,
                "bureau_id and rulebook_version must be non-empty",
            )
        prefixes_json = json.dumps(list(allowed_station_prefixes), ensure_ascii=False)
        now = _utc_now()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                existing = self._conn.execute(
                    "SELECT * FROM bureau_timetables WHERE bureau_id = ?;",
                    (bureau_id,),
                ).fetchone()
                if existing is not None:
                    self._conn.execute("COMMIT;")
                    return self._row_to_timetable(existing)
                self._conn.execute(
                    """
                    INSERT INTO bureau_timetables (
                        bureau_id, rulebook_version, revision, allowed_station_prefixes,
                        min_window_minutes, max_window_minutes, max_repair_ratio, updated_at
                    ) VALUES (?, ?, 1, ?, ?, ?, ?, ?);
                    """,
                    (
                        bureau_id,
                        rulebook_version,
                        prefixes_json,
                        min_window_minutes,
                        max_window_minutes,
                        max_repair_ratio,
                        now,
                    ),
                )
                row = self._conn.execute(
                    "SELECT * FROM bureau_timetables WHERE bureau_id = ?;",
                    (bureau_id,),
                ).fetchone()
                self._conn.execute("COMMIT;")
                return self._row_to_timetable(row)
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise

    def get_timetable(self, bureau_id: str) -> TimetableRulebook:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM bureau_timetables WHERE bureau_id = ?;",
                (bureau_id,),
            ).fetchone()
        if row is None:
            raise BureauLogError(
                BureauLogErrorCode.ERR_BUREAU_NOT_FOUND,
                f"timetable rulebook not found for bureau {bureau_id}",
            )
        return self._row_to_timetable(row)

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
    ) -> tuple[TimetableRulebook, RollbackAuditRecord]:
        """Atomically advance timetable version with optimistic lock and optional recall."""
        now = _utc_now()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                row = self._conn.execute(
                    "SELECT * FROM bureau_timetables WHERE bureau_id = ?;",
                    (bureau_id,),
                ).fetchone()
                if row is None:
                    raise BureauLogError(
                        BureauLogErrorCode.ERR_BUREAU_NOT_FOUND,
                        f"bureau {bureau_id} does not exist",
                    )
                actual_rev = int(row["revision"])
                if actual_rev != expected_revision:
                    raise BureauLogError(
                        BureauLogErrorCode.ERR_REVISION_CONFLICT,
                        f"bureau {bureau_id} revision mismatch: expected {expected_revision}, got {actual_rev}",
                        expected_revision=expected_revision,
                        actual_revision=actual_rev,
                    )
                old_version = row["rulebook_version"]
                new_rev = actual_rev + 1
                prefixes_json = (
                    json.dumps(list(allowed_station_prefixes), ensure_ascii=False)
                    if allowed_station_prefixes is not None
                    else row["allowed_station_prefixes"]
                )
                min_win = min_window_minutes if min_window_minutes is not None else int(row["min_window_minutes"])
                max_win = max_window_minutes if max_window_minutes is not None else int(row["max_window_minutes"])

                recalled: list[str] = []
                if recall_active_orders:
                    active_rows = self._conn.execute(
                        """
                        SELECT cmd_no FROM dispatch_orders
                        WHERE bureau_id = ? AND status = ? AND rulebook_version = ?;
                        """,
                        (bureau_id, OrderCommitStatus.ACTIVE.value, old_version),
                    ).fetchall()
                    recalled = [r["cmd_no"] for r in active_rows]
                    if recalled:
                        self._conn.execute(
                            """
                            UPDATE dispatch_orders
                            SET status = ?
                            WHERE bureau_id = ? AND status = ? AND rulebook_version = ?;
                            """,
                            (
                                OrderCommitStatus.RECALLED.value,
                                bureau_id,
                                OrderCommitStatus.ACTIVE.value,
                                old_version,
                            ),
                        )

                cur = self._conn.execute(
                    """
                    UPDATE bureau_timetables
                    SET rulebook_version = ?, revision = ?, allowed_station_prefixes = ?,
                        min_window_minutes = ?, max_window_minutes = ?, updated_at = ?
                    WHERE bureau_id = ? AND revision = ?;
                    """,
                    (
                        new_version,
                        new_rev,
                        prefixes_json,
                        min_win,
                        max_win,
                        now,
                        bureau_id,
                        expected_revision,
                    ),
                )
                if cur.rowcount != 1:
                    raise BureauLogError(
                        BureauLogErrorCode.ERR_REVISION_CONFLICT,
                        f"optimistic lock failed for bureau {bureau_id}",
                        expected_revision=expected_revision,
                    )

                audit_cur = self._conn.execute(
                    """
                    INSERT INTO rollback_audit (
                        bureau_id, from_version, to_version, from_revision, to_revision,
                        recalled_cmd_nos, reason, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?);
                    """,
                    (
                        bureau_id,
                        old_version,
                        new_version,
                        actual_rev,
                        new_rev,
                        json.dumps(recalled, ensure_ascii=False),
                        reason,
                        now,
                    ),
                )
                audit_id = int(audit_cur.lastrowid)
                updated_row = self._conn.execute(
                    "SELECT * FROM bureau_timetables WHERE bureau_id = ?;",
                    (bureau_id,),
                ).fetchone()
                self._conn.execute("COMMIT;")
                return (
                    self._row_to_timetable(updated_row),
                    RollbackAuditRecord(
                        audit_id=audit_id,
                        bureau_id=bureau_id,
                        from_version=old_version,
                        to_version=new_version,
                        from_revision=actual_rev,
                        to_revision=new_rev,
                        recalled_cmd_nos=tuple(recalled),
                        reason=reason,
                        created_at=now,
                    ),
                )
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise

    def commit_order(
        self,
        req: OrderCommitRequest,
        *,
        expected_revision: int | None = None,
    ) -> CommitResult:
        """Atomically persist a validated dispatch order with idempotency and conflict checks."""
        payload_digest = req.payload_hash()
        now = _utc_now()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                tb_row = self._conn.execute(
                    "SELECT * FROM bureau_timetables WHERE bureau_id = ?;",
                    (req.bureau_id,),
                ).fetchone()
                if tb_row is None:
                    raise BureauLogError(
                        BureauLogErrorCode.ERR_BUREAU_NOT_FOUND,
                        f"bureau {req.bureau_id} not registered",
                    )
                active_version = tb_row["rulebook_version"]
                actual_rev = int(tb_row["revision"])

                existing = self._conn.execute(
                    "SELECT * FROM dispatch_orders WHERE bureau_id = ? AND cmd_no = ?;",
                    (req.bureau_id, req.cmd_no),
                ).fetchone()
                if existing is not None:
                    if existing["payload_hash"] == payload_digest:
                        self._conn.execute("COMMIT;")
                        return CommitResult(
                            order=self._row_to_order(existing),
                            idempotent_replay=True,
                            bureau_revision=actual_rev,
                        )
                    raise BureauLogError(
                        BureauLogErrorCode.ERR_CMD_PAYLOAD_CONFLICT,
                        f"command {req.cmd_no} already committed with different payload",
                        conflicting_cmd=req.cmd_no,
                    )

                if req.rulebook_version != active_version:
                    raise BureauLogError(
                        BureauLogErrorCode.ERR_STALE_RULEBOOK_VERSION,
                        f"order version {req.rulebook_version} != active {active_version}",
                    )
                if expected_revision is not None and actual_rev != expected_revision:
                    raise BureauLogError(
                        BureauLogErrorCode.ERR_REVISION_CONFLICT,
                        f"expected revision {expected_revision}, actual {actual_rev}",
                        expected_revision=expected_revision,
                        actual_revision=actual_rev,
                    )

                overlap = self._conn.execute(
                    """
                    SELECT cmd_no, window_start, window_end FROM dispatch_orders
                    WHERE bureau_id = ?
                      AND track_key = ?
                      AND status = ?
                      AND window_start < ?
                      AND ? < window_end
                    LIMIT 1;
                    """,
                    (
                        req.bureau_id,
                        req.track_key,
                        OrderCommitStatus.ACTIVE.value,
                        req.window_end,
                        req.window_start,
                    ),
                ).fetchone()
                if overlap is not None:
                    raise BureauLogError(
                        BureauLogErrorCode.ERR_TRACK_CONFLICT,
                        (
                            f"track {req.track_key} overlaps existing command {overlap['cmd_no']} "
                            f"({overlap['window_start']}..{overlap['window_end']})"
                        ),
                        conflicting_cmd=overlap["cmd_no"],
                    )

                new_rev = actual_rev + 1
                self._conn.execute(
                    """
                    UPDATE bureau_timetables
                    SET revision = ?, updated_at = ?
                    WHERE bureau_id = ? AND revision = ?;
                    """,
                    (new_rev, now, req.bureau_id, actual_rev),
                )
                cur = self._conn.execute(
                    """
                    INSERT INTO dispatch_orders (
                        wire_id, bureau_id, cmd_no, seq_no, rulebook_version,
                        line_name, station_code, track_id, track_key,
                        window_start, window_end, text_body, payload_hash,
                        status, bureau_revision, committed_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                    """,
                    (
                        req.wire_id,
                        req.bureau_id,
                        req.cmd_no,
                        req.seq_no,
                        req.rulebook_version,
                        req.line_name,
                        req.station_code,
                        req.track_id,
                        req.track_key,
                        req.window_start,
                        req.window_end,
                        req.text_body,
                        payload_digest,
                        OrderCommitStatus.ACTIVE.value,
                        new_rev,
                        now,
                    ),
                )
                row = self._conn.execute(
                    "SELECT * FROM dispatch_orders WHERE order_id = ?;",
                    (cur.lastrowid,),
                ).fetchone()
                self._conn.execute("COMMIT;")
                return CommitResult(
                    order=self._row_to_order(row),
                    idempotent_replay=False,
                    bureau_revision=new_rev,
                )
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise

    def recall_order(
        self,
        bureau_id: str,
        cmd_no: str,
        *,
        expected_revision: int | None = None,
        reason: str = "emergency_recall",
    ) -> RollbackAuditRecord:
        """Roll back a committed dispatch order and release its track occupation."""
        now = _utc_now()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                tb_row = self._conn.execute(
                    "SELECT * FROM bureau_timetables WHERE bureau_id = ?;",
                    (bureau_id,),
                ).fetchone()
                if tb_row is None:
                    raise BureauLogError(
                        BureauLogErrorCode.ERR_BUREAU_NOT_FOUND,
                        f"bureau {bureau_id} not found",
                    )
                actual_rev = int(tb_row["revision"])
                if expected_revision is not None and actual_rev != expected_revision:
                    raise BureauLogError(
                        BureauLogErrorCode.ERR_REVISION_CONFLICT,
                        f"expected revision {expected_revision}, actual {actual_rev}",
                        expected_revision=expected_revision,
                        actual_revision=actual_rev,
                    )
                order_row = self._conn.execute(
                    "SELECT * FROM dispatch_orders WHERE bureau_id = ? AND cmd_no = ?;",
                    (bureau_id, cmd_no),
                ).fetchone()
                if order_row is None:
                    raise BureauLogError(
                        BureauLogErrorCode.ERR_ORDER_NOT_FOUND,
                        f"command {cmd_no} not found in bureau {bureau_id}",
                    )
                new_rev = actual_rev + 1
                self._conn.execute(
                    """
                    UPDATE dispatch_orders SET status = ?
                    WHERE bureau_id = ? AND cmd_no = ?;
                    """,
                    (OrderCommitStatus.ROLLED_BACK.value, bureau_id, cmd_no),
                )
                self._conn.execute(
                    """
                    UPDATE bureau_timetables SET revision = ?, updated_at = ?
                    WHERE bureau_id = ? AND revision = ?;
                    """,
                    (new_rev, now, bureau_id, actual_rev),
                )
                cur = self._conn.execute(
                    """
                    INSERT INTO rollback_audit (
                        bureau_id, from_version, to_version, from_revision, to_revision,
                        recalled_cmd_nos, reason, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?);
                    """,
                    (
                        bureau_id,
                        tb_row["rulebook_version"],
                        tb_row["rulebook_version"],
                        actual_rev,
                        new_rev,
                        json.dumps([cmd_no], ensure_ascii=False),
                        reason,
                        now,
                    ),
                )
                audit_id = int(cur.lastrowid)
                self._conn.execute("COMMIT;")
                return RollbackAuditRecord(
                    audit_id=audit_id,
                    bureau_id=bureau_id,
                    from_version=tb_row["rulebook_version"],
                    to_version=tb_row["rulebook_version"],
                    from_revision=actual_rev,
                    to_revision=new_rev,
                    recalled_cmd_nos=(cmd_no,),
                    reason=reason,
                    created_at=now,
                )
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise

    def list_active_reservations(
        self,
        bureau_id: str,
        *,
        track_key: str | None = None,
    ) -> list[CommittedOrder]:
        with self._lock:
            if track_key is not None:
                rows = self._conn.execute(
                    """
                    SELECT * FROM dispatch_orders
                    WHERE bureau_id = ? AND track_key = ? AND status = ?
                    ORDER BY window_start ASC;
                    """,
                    (bureau_id, track_key, OrderCommitStatus.ACTIVE.value),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    """
                    SELECT * FROM dispatch_orders
                    WHERE bureau_id = ? AND status = ?
                    ORDER BY order_id ASC;
                    """,
                    (bureau_id, OrderCommitStatus.ACTIVE.value),
                ).fetchall()
        return [self._row_to_order(r) for r in rows]

    def list_orders(
        self,
        *,
        wire_id: str | None = None,
        bureau_id: str | None = None,
    ) -> list[CommittedOrder]:
        clauses: list[str] = []
        params: list[object] = []
        if wire_id is not None:
            clauses.append("wire_id = ?")
            params.append(wire_id)
        if bureau_id is not None:
            clauses.append("bureau_id = ?")
            params.append(bureau_id)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._lock:
            rows = self._conn.execute(
                f"SELECT * FROM dispatch_orders {where} ORDER BY order_id ASC;",
                params,
            ).fetchall()
        return [self._row_to_order(r) for r in rows]

    def record_quarantine(
        self,
        *,
        wire_id: str,
        bureau_id: str,
        error_code: str,
        rulebook_version: str,
        byte_start: int,
        byte_end: int,
        reason: str,
        raw_preview: str,
    ) -> int:
        now = _utc_now()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                cur = self._conn.execute(
                    """
                    INSERT INTO quarantine_audit (
                        wire_id, bureau_id, error_code, rulebook_version,
                        byte_start, byte_end, reason, raw_preview, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);
                    """,
                    (
                        wire_id,
                        bureau_id,
                        error_code,
                        rulebook_version,
                        byte_start,
                        byte_end,
                        reason,
                        raw_preview[:240],
                        now,
                    ),
                )
                audit_id = int(cur.lastrowid)
                self._conn.execute("COMMIT;")
                return audit_id
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise

    def list_quarantines(
        self,
        *,
        wire_id: str | None = None,
        bureau_id: str | None = None,
    ) -> list[dict[str, object]]:
        clauses: list[str] = []
        params: list[object] = []
        if wire_id is not None:
            clauses.append("wire_id = ?")
            params.append(wire_id)
        if bureau_id is not None:
            clauses.append("bureau_id = ?")
            params.append(bureau_id)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._lock:
            rows = self._conn.execute(
                f"SELECT * FROM quarantine_audit {where} ORDER BY audit_id ASC;",
                params,
            ).fetchall()
        return [dict(r) for r in rows]

    def list_rollback_audits(self, bureau_id: str | None = None) -> list[RollbackAuditRecord]:
        with self._lock:
            if bureau_id is not None:
                rows = self._conn.execute(
                    "SELECT * FROM rollback_audit WHERE bureau_id = ? ORDER BY audit_id ASC;",
                    (bureau_id,),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM rollback_audit ORDER BY audit_id ASC;",
                ).fetchall()
        return [
            RollbackAuditRecord(
                audit_id=int(r["audit_id"]),
                bureau_id=r["bureau_id"],
                from_version=r["from_version"],
                to_version=r["to_version"],
                from_revision=int(r["from_revision"]),
                to_revision=int(r["to_revision"]),
                recalled_cmd_nos=tuple(json.loads(r["recalled_cmd_nos"])),
                reason=r["reason"],
                created_at=r["created_at"],
            )
            for r in rows
        ]
