"""SQLite-backed state store for Salesforce Bulk v2 sync jobs, object checkpoints, and logs."""

import json
import os
import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


class StateStore:
    """Thread-safe persistent job/checkpoint/log store backed by SQLite."""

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
                CREATE TABLE IF NOT EXISTS sync_jobs (
                    job_id TEXT PRIMARY KEY,
                    org_id TEXT NOT NULL,
                    status TEXT NOT NULL,
                    objects_json TEXT NOT NULL,
                    total_rows INTEGER DEFAULT 0,
                    retry_count INTEGER DEFAULT 0,
                    started_at TEXT NOT NULL,
                    finished_at TEXT,
                    execution_ms REAL DEFAULT 0,
                    error_message TEXT
                );

                CREATE TABLE IF NOT EXISTS object_tasks (
                    job_id TEXT NOT NULL,
                    object_name TEXT NOT NULL,
                    bulk_job_id TEXT,
                    locator TEXT,
                    batch_num INTEGER DEFAULT 0,
                    rows_extracted INTEGER DEFAULT 0,
                    retry_count INTEGER DEFAULT 0,
                    status TEXT NOT NULL,
                    minio_prefix TEXT,
                    duration_ms REAL DEFAULT 0,
                    last_error TEXT,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (job_id, object_name),
                    FOREIGN KEY (job_id) REFERENCES sync_jobs(job_id)
                );

                CREATE TABLE IF NOT EXISTS job_logs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    job_id TEXT NOT NULL,
                    timestamp TEXT NOT NULL,
                    level TEXT NOT NULL,
                    object_name TEXT,
                    message TEXT NOT NULL
                );
                """
            )

    def create_job(self, job_id: str, org_id: str, objects: List[str]) -> Dict[str, Any]:
        now = _utc_now()
        with self._conn() as conn:
            conn.execute(
                """
                INSERT INTO sync_jobs (job_id, org_id, status, objects_json, started_at)
                VALUES (?, ?, 'InProgress', ?, ?)
                """,
                (job_id, org_id, json.dumps(objects), now),
            )
            for obj in objects:
                conn.execute(
                    """
                    INSERT INTO object_tasks (job_id, object_name, status, updated_at)
                    VALUES (?, ?, 'Pending', ?)
                    """,
                    (job_id, obj, now),
                )
        return self.get_job(job_id)

    def update_job(
        self,
        job_id: str,
        status: Optional[str] = None,
        total_rows: Optional[int] = None,
        retry_count: Optional[int] = None,
        finished_at: Optional[str] = None,
        execution_ms: Optional[float] = None,
        error_message: Optional[str] = None,
    ) -> None:
        fields = []
        params: List[Any] = []
        for col, val in (
            ("status", status),
            ("total_rows", total_rows),
            ("retry_count", retry_count),
            ("finished_at", finished_at),
            ("execution_ms", execution_ms),
            ("error_message", error_message),
        ):
            if val is not None:
                fields.append(f"{col} = ?")
                params.append(val)
        if not fields:
            return
        params.append(job_id)
        with self._conn() as conn:
            conn.execute(f"UPDATE sync_jobs SET {', '.join(fields)} WHERE job_id = ?", params)

    def update_object_task(
        self,
        job_id: str,
        object_name: str,
        status: Optional[str] = None,
        bulk_job_id: Optional[str] = None,
        locator: Optional[str] = None,
        clear_locator: bool = False,
        batch_num: Optional[int] = None,
        rows_extracted: Optional[int] = None,
        retry_count: Optional[int] = None,
        minio_prefix: Optional[str] = None,
        duration_ms: Optional[float] = None,
        last_error: Optional[str] = None,
    ) -> None:
        fields = ["updated_at = ?"]
        params: List[Any] = [_utc_now()]
        for col, val in (
            ("status", status),
            ("bulk_job_id", bulk_job_id),
            ("batch_num", batch_num),
            ("rows_extracted", rows_extracted),
            ("retry_count", retry_count),
            ("minio_prefix", minio_prefix),
            ("duration_ms", duration_ms),
            ("last_error", last_error),
        ):
            if val is not None:
                fields.append(f"{col} = ?")
                params.append(val)
        if clear_locator:
            fields.append("locator = NULL")
        elif locator is not None:
            fields.append("locator = ?")
            params.append(locator)
        params.extend([job_id, object_name])
        with self._conn() as conn:
            conn.execute(
                f"UPDATE object_tasks SET {', '.join(fields)} WHERE job_id = ? AND object_name = ?",
                params,
            )

    def recalculate_job_totals(self, job_id: str) -> Dict[str, int]:
        with self._conn() as conn:
            row = conn.execute(
                "SELECT COALESCE(SUM(rows_extracted), 0) AS rows, COALESCE(SUM(retry_count), 0) AS retries "
                "FROM object_tasks WHERE job_id = ?",
                (job_id,),
            ).fetchone()
            total_rows = int(row["rows"])
            retry_count = int(row["retries"])
            conn.execute(
                "UPDATE sync_jobs SET total_rows = ?, retry_count = ? WHERE job_id = ?",
                (total_rows, retry_count, job_id),
            )
            return {"total_rows": total_rows, "retry_count": retry_count}

    def add_log(self, job_id: str, level: str, message: str, object_name: Optional[str] = None) -> None:
        with self._conn() as conn:
            conn.execute(
                "INSERT INTO job_logs (job_id, timestamp, level, object_name, message) VALUES (?, ?, ?, ?, ?)",
                (job_id, _utc_now(), level.upper(), object_name, message),
            )

    def get_job(self, job_id: str) -> Optional[Dict[str, Any]]:
        with self._conn() as conn:
            job = conn.execute("SELECT * FROM sync_jobs WHERE job_id = ?", (job_id,)).fetchone()
            if not job:
                return None
            tasks = conn.execute(
                "SELECT * FROM object_tasks WHERE job_id = ? ORDER BY object_name", (job_id,)
            ).fetchall()
            data = dict(job)
            data["objects"] = json.loads(data.pop("objects_json"))
            data["tasks"] = [dict(t) for t in tasks]
            return data

    def list_jobs(self, limit: int = 50) -> List[Dict[str, Any]]:
        with self._conn() as conn:
            rows = conn.execute(
                "SELECT * FROM sync_jobs ORDER BY started_at DESC LIMIT ?", (limit,)
            ).fetchall()
            result = []
            for row in rows:
                d = dict(row)
                d["objects"] = json.loads(d.pop("objects_json"))
                tasks = conn.execute(
                    "SELECT * FROM object_tasks WHERE job_id = ? ORDER BY object_name", (d["job_id"],)
                ).fetchall()
                d["tasks"] = [dict(t) for t in tasks]
                result.append(d)
            return result

    def get_logs(self, job_id: str, limit: int = 200) -> List[Dict[str, Any]]:
        with self._conn() as conn:
            rows = conn.execute(
                "SELECT * FROM job_logs WHERE job_id = ? ORDER BY id DESC LIMIT ?", (job_id, limit)
            ).fetchall()
            return [dict(r) for r in reversed(rows)]
