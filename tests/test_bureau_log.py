"""Unit tests for bureau_log SQLite WAL persistence, optimistic locking, and idempotency."""

from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from rail_dispatch_wire.bureau_log import (
    BureauLogError,
    BureauLogErrorCode,
    BureauLogStore,
    OrderCommitRequest,
    OrderCommitStatus,
)


class TestBureauLog(unittest.TestCase):
    """Tests WAL mode, optimistic locking, idempotent replay, conflicts, and rollback audit."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="rail_db_")
        self.store = BureauLogStore(Path(self._tmp.name) / "bureau.sqlite3")
        self.store.register_timetable("BJ", "TT-V1", ["BJ", "ZZ"])

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def _order_req(
        self,
        *,
        cmd_no: str = "BJ-001",
        rulebook_version: str = "TT-V1",
        track_id: str = "G01",
        window_start: str = "2026-11-18 01:00",
        window_end: str = "2026-11-18 02:00",
        text_body: str = "封锁检修",
    ) -> OrderCommitRequest:
        return OrderCommitRequest(
            wire_id="wire-1",
            bureau_id="BJ",
            cmd_no=cmd_no,
            seq_no=1,
            rulebook_version=rulebook_version,
            line_name="京沪高铁",
            station_code="BJN",
            track_id=track_id,
            window_start=window_start,
            window_end=window_end,
            text_body=text_body,
        )

    def test_sqlite_wal_mode_is_enabled(self) -> None:
        self.assertEqual(self.store.journal_mode(), "wal")

    def test_idempotent_replay_and_payload_conflict_detection(self) -> None:
        req = self._order_req(cmd_no="BJ-IDEM-1")
        r1 = self.store.commit_order(req)
        self.assertFalse(r1.idempotent_replay)
        self.assertEqual(r1.bureau_revision, 2)

        # Replaying identical command returns original committed row without advancing revision.
        r2 = self.store.commit_order(req)
        self.assertTrue(r2.idempotent_replay)
        self.assertEqual(r2.order.order_id, r1.order.order_id)
        self.assertEqual(r2.bureau_revision, 2)

        # Reusing cmd_no with tampered payload raises ERR_CMD_PAYLOAD_CONFLICT.
        tampered = self._order_req(cmd_no="BJ-IDEM-1", text_body="篡改后的正文")
        with self.assertRaises(BureauLogError) as ctx:
            self.store.commit_order(tampered)
        self.assertEqual(ctx.exception.code, BureauLogErrorCode.ERR_CMD_PAYLOAD_CONFLICT)

    def test_optimistic_lock_rejects_stale_revision_on_commit_and_switch(self) -> None:
        # Current revision is 1; passing stale revision 99 fails on commit.
        with self.assertRaises(BureauLogError) as ctx:
            self.store.commit_order(self._order_req(cmd_no="BJ-REV-1"), expected_revision=99)
        self.assertEqual(ctx.exception.code, BureauLogErrorCode.ERR_REVISION_CONFLICT)

        # Advance revision to 2 via valid commit, then attempt timetable switch with old revision 1.
        self.store.commit_order(self._order_req(cmd_no="BJ-REV-1"), expected_revision=1)
        with self.assertRaises(BureauLogError) as ctx2:
            self.store.switch_timetable("BJ", "TT-V2", expected_revision=1)
        self.assertEqual(ctx2.exception.code, BureauLogErrorCode.ERR_REVISION_CONFLICT)
        self.assertEqual(ctx2.exception.actual_revision, 2)

    def test_overlapping_track_occupation_rejected_and_released_after_recall(self) -> None:
        self.store.commit_order(
            self._order_req(cmd_no="BJ-OCC-1", window_start="2026-11-18 01:00", window_end="2026-11-18 02:00")
        )
        with self.assertRaises(BureauLogError) as ctx:
            self.store.commit_order(
                self._order_req(cmd_no="BJ-OCC-2", window_start="2026-11-18 01:30", window_end="2026-11-18 02:30")
            )
        self.assertEqual(ctx.exception.code, BureauLogErrorCode.ERR_TRACK_CONFLICT)
        self.assertEqual(ctx.exception.conflicting_cmd, "BJ-OCC-1")

        # Emergency recall rolls back BJ-OCC-1 and frees the track slot.
        audit = self.store.recall_order("BJ", "BJ-OCC-1", reason="urgent_train_passage")
        self.assertEqual(audit.recalled_cmd_nos, ("BJ-OCC-1",))
        res = self.store.commit_order(
            self._order_req(cmd_no="BJ-OCC-2", window_start="2026-11-18 01:30", window_end="2026-11-18 02:30")
        )
        self.assertEqual(res.order.status, OrderCommitStatus.ACTIVE)

    def test_timetable_switch_with_recall_marks_active_orders_and_writes_audit(self) -> None:
        self.store.commit_order(self._order_req(cmd_no="BJ-SW-1"))
        rev = self.store.get_timetable("BJ").revision
        updated, audit = self.store.switch_timetable(
            "BJ",
            "TT-V2",
            expected_revision=rev,
            recall_active_orders=True,
            reason="emergency_diagram_cutover",
        )
        self.assertEqual(updated.rulebook_version, "TT-V2")
        self.assertEqual(updated.revision, rev + 1)
        self.assertEqual(audit.recalled_cmd_nos, ("BJ-SW-1",))
        self.assertEqual(self.store.list_active_reservations("BJ"), [])
        self.assertEqual(len(self.store.list_rollback_audits("BJ")), 1)

    def test_stale_rulebook_version_commit_rejected(self) -> None:
        with self.assertRaises(BureauLogError) as ctx:
            self.store.commit_order(self._order_req(cmd_no="BJ-OLD", rulebook_version="TT-V0"))
        self.assertEqual(ctx.exception.code, BureauLogErrorCode.ERR_STALE_RULEBOOK_VERSION)

    def test_legacy_quarantine_table_migrates_and_dedupes(self) -> None:
        legacy_path = Path(self._tmp.name) / "legacy.sqlite3"
        import sqlite3

        conn = sqlite3.connect(legacy_path)
        conn.execute(
            """
            CREATE TABLE quarantine_audit (
                audit_id INTEGER PRIMARY KEY AUTOINCREMENT, wire_id TEXT, bureau_id TEXT,
                error_code TEXT, rulebook_version TEXT, byte_start INTEGER, byte_end INTEGER,
                reason TEXT, raw_preview TEXT, created_at TEXT
            );
            """
        )
        conn.commit()
        conn.close()

        migrated = BureauLogStore(legacy_path)
        try:
            cols = {
                r["name"]
                for r in migrated._conn.execute("PRAGMA table_info(quarantine_audit);").fetchall()
            }
            self.assertIn("dedup_key", cols)
            first = migrated.record_quarantine(
                wire_id="w",
                bureau_id="BJ",
                error_code="ERR_X",
                rulebook_version="v",
                byte_start=1,
                byte_end=2,
                reason="r",
                raw_preview="p",
            )
            second = migrated.record_quarantine(
                wire_id="w",
                bureau_id="BJ",
                error_code="ERR_X",
                rulebook_version="v",
                byte_start=1,
                byte_end=2,
                reason="different reason",
                raw_preview="different",
            )
            self.assertEqual(first, second)
            self.assertEqual(len(migrated.list_quarantines(wire_id="w")), 1)
        finally:
            migrated.close()


if __name__ == "__main__":
    unittest.main()
