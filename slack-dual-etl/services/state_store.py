"""Persistent SQLite state checkpointing for Slack Historical Backfill & Real-time Streaming."""

import os
import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


class SlackStateStore:
    def __init__(self, db_path: str):
        self.db_path = db_path
        parent = os.path.dirname(db_path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        self._lock = threading.Lock()
        self._init_schema()

    @contextmanager
    def _conn(self):
        with self._lock:
            conn = sqlite3.connect(self.db_path, timeout=30.0)
            conn.row_factory = sqlite3.Row
            try:
                yield conn
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    def _init_schema(self) -> None:
        with self._conn() as conn:
            conn.executescript(
                """
                PRAGMA journal_mode=WAL;
                CREATE TABLE IF NOT EXISTS mode_status (
                    mode TEXT PRIMARY KEY,
                    status TEXT NOT NULL,
                    records_total INTEGER DEFAULT 0,
                    updated_at TEXT NOT NULL,
                    error_message TEXT
                );

                CREATE TABLE IF NOT EXISTS channel_checkpoints (
                    mode TEXT NOT NULL,
                    channel_id TEXT NOT NULL,
                    channel_name TEXT,
                    last_ts TEXT,
                    next_cursor TEXT,
                    batch_num INTEGER DEFAULT 0,
                    records_processed INTEGER DEFAULT 0,
                    status TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (mode, channel_id)
                );

                CREATE TABLE IF NOT EXISTS checkpoint_logs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    timestamp TEXT NOT NULL,
                    mode TEXT NOT NULL,
                    channel_id TEXT,
                    message TEXT NOT NULL
                );
                """
            )
            now = _utc_now()
            for mode in ("historical", "realtime"):
                conn.execute(
                    "INSERT OR IGNORE INTO mode_status (mode, status, records_total, updated_at) VALUES (?, 'idle', 0, ?)",
                    (mode, now),
                )

    def set_mode_status(self, mode: str, status: str, error_message: Optional[str] = None) -> None:
        with self._conn() as conn:
            conn.execute(
                "UPDATE mode_status SET status = ?, updated_at = ?, error_message = ? WHERE mode = ?",
                (status, _utc_now(), error_message, mode),
            )

    def set_channels_status(self, mode: str, status: str) -> None:
        with self._conn() as conn:
            conn.execute(
                "UPDATE channel_checkpoints SET status = ?, updated_at = ? WHERE mode = ?",
                (status, _utc_now(), mode),
            )

    def get_mode_status(self, mode: str) -> Dict[str, Any]:
        with self._conn() as conn:
            row = conn.execute("SELECT * FROM mode_status WHERE mode = ?", (mode,)).fetchone()
            cps = conn.execute(
                "SELECT * FROM channel_checkpoints WHERE mode = ? ORDER BY channel_id", (mode,)
            ).fetchall()
            data = dict(row) if row else {"mode": mode, "status": "idle", "records_total": 0}
            data["channels"] = [dict(c) for c in cps]
            return data

    def get_checkpoint(self, mode: str, channel_id: str) -> Optional[Dict[str, Any]]:
        with self._conn() as conn:
            row = conn.execute(
                "SELECT * FROM channel_checkpoints WHERE mode = ? AND channel_id = ?",
                (mode, channel_id),
            ).fetchone()
            return dict(row) if row else None

    def save_checkpoint(
        self,
        mode: str,
        channel_id: str,
        channel_name: Optional[str] = None,
        last_ts: Optional[str] = None,
        next_cursor: Optional[str] = None,
        clear_cursor: bool = False,
        batch_num: Optional[int] = None,
        records_processed: Optional[int] = None,
        status: str = "running",
    ) -> Dict[str, Any]:
        now = _utc_now()
        with self._conn() as conn:
            existing = conn.execute(
                "SELECT * FROM channel_checkpoints WHERE mode = ? AND channel_id = ?",
                (mode, channel_id),
            ).fetchone()
            if existing:
                cur_dict = dict(existing)
                eff_name = channel_name if channel_name is not None else cur_dict["channel_name"]
                eff_ts = last_ts if last_ts is not None else cur_dict["last_ts"]
                eff_cursor = None if clear_cursor else (next_cursor if next_cursor is not None else cur_dict["next_cursor"])
                eff_batch = batch_num if batch_num is not None else cur_dict["batch_num"]
                eff_recs = records_processed if records_processed is not None else cur_dict["records_processed"]
                conn.execute(
                    """
                    UPDATE channel_checkpoints
                    SET channel_name = ?, last_ts = ?, next_cursor = ?, batch_num = ?,
                        records_processed = ?, status = ?, updated_at = ?
                    WHERE mode = ? AND channel_id = ?
                    """,
                    (eff_name, eff_ts, eff_cursor, eff_batch, eff_recs, status, now, mode, channel_id),
                )
            else:
                conn.execute(
                    """
                    INSERT INTO channel_checkpoints
                    (mode, channel_id, channel_name, last_ts, next_cursor, batch_num, records_processed, status, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        mode,
                        channel_id,
                        channel_name,
                        last_ts,
                        None if clear_cursor else next_cursor,
                        batch_num or 0,
                        records_processed or 0,
                        status,
                        now,
                    ),
                )
            tot = conn.execute(
                "SELECT COALESCE(SUM(records_processed), 0) AS total FROM channel_checkpoints WHERE mode = ?",
                (mode,),
            ).fetchone()["total"]
            conn.execute(
                "UPDATE mode_status SET records_total = ?, updated_at = ? WHERE mode = ?",
                (int(tot), now, mode),
            )
        return self.get_checkpoint(mode, channel_id)

    def reset_mode(self, mode: str) -> None:
        with self._conn() as conn:
            conn.execute("DELETE FROM channel_checkpoints WHERE mode = ?", (mode,))
            conn.execute(
                "UPDATE mode_status SET status = 'idle', records_total = 0, error_message = NULL, updated_at = ? WHERE mode = ?",
                (_utc_now(), mode),
            )

    def add_log(self, mode: str, message: str, channel_id: Optional[str] = None) -> None:
        with self._conn() as conn:
            conn.execute(
                "INSERT INTO checkpoint_logs (timestamp, mode, channel_id, message) VALUES (?, ?, ?, ?)",
                (_utc_now(), mode, channel_id, message),
            )

    def get_logs(self, limit: int = 200) -> List[Dict[str, Any]]:
        with self._conn() as conn:
            rows = conn.execute(
                "SELECT * FROM checkpoint_logs ORDER BY id DESC LIMIT ?", (limit,)
            ).fetchall()
            return [dict(r) for r in reversed(rows)]
