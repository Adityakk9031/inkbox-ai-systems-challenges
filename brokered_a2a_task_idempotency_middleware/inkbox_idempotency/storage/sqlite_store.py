"""
SQLite Persistent Deduplication Store with WAL Mode and ACID Guarantees.
"""

from __future__ import annotations

import asyncio
import json
import sqlite3
import time
from pathlib import Path
from typing import List, Optional

from inkbox_idempotency.schemas import (
    LeaseAcquireResult,
    StepCheckpoint,
    TaskRecord,
    TaskResult,
    TaskStatus,
)
from inkbox_idempotency.storage.base import BaseDeduplicationStore


class SQLiteDeduplicationStore(BaseDeduplicationStore):
    """
    SQLite-backed deduplication and state store with WAL mode and atomic lease transactions.
    Safe for multi-threaded and multi-process access across restarts.
    """

    def __init__(self, db_path: str = "inkbox_idempotency.db", timeout: float = 30.0):
        self.db_path = str(Path(db_path).resolve())
        self.timeout = timeout
        self._lock = asyncio.Lock()
        self._init_db()

    def _get_connection(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=self.timeout)
        conn.row_factory = sqlite3.Row
        # Enable WAL mode for high concurrency
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA busy_timeout=5000;")
        return conn

    def _init_db(self) -> None:
        Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        with self._get_connection() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS idempotency_tasks (
                    task_id TEXT PRIMARY KEY,
                    context_id TEXT NOT NULL,
                    status TEXT NOT NULL,
                    result_json TEXT,
                    error TEXT,
                    worker_id TEXT,
                    lease_expires_at REAL,
                    step_checkpoints_json TEXT,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                );
                """
            )
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_tasks_context ON idempotency_tasks(context_id);
                """
            )
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_tasks_status_lease ON idempotency_tasks(status, lease_expires_at);
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS idempotency_ledger_sync (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    cursor TEXT NOT NULL,
                    updated_at REAL NOT NULL
                );
                """
            )
            conn.commit()

    def _row_to_record(self, row: sqlite3.Row) -> TaskRecord:
        result = None
        if row["result_json"]:
            result = TaskResult.model_validate_json(row["result_json"])

        step_checkpoints = {}
        if row["step_checkpoints_json"]:
            raw_checkpoints = json.loads(row["step_checkpoints_json"])
            for name, cp_data in raw_checkpoints.items():
                step_checkpoints[name] = StepCheckpoint.model_validate(cp_data)

        return TaskRecord(
            task_id=row["task_id"],
            context_id=row["context_id"],
            status=TaskStatus(row["status"]),
            result=result,
            error=row["error"],
            worker_id=row["worker_id"],
            lease_expires_at=row["lease_expires_at"],
            step_checkpoints=step_checkpoints,
            created_at=row["created_at"],
            updated_at=row["updated_at"],
        )

    async def get(self, task_id: str) -> Optional[TaskRecord]:
        def _query() -> Optional[TaskRecord]:
            with self._get_connection() as conn:
                cur = conn.execute(
                    "SELECT * FROM idempotency_tasks WHERE task_id = ?",
                    (task_id,),
                )
                row = cur.fetchone()
                return self._row_to_record(row) if row else None

        return await asyncio.to_thread(_query)

    async def get_by_context(self, context_id: str) -> List[TaskRecord]:
        def _query() -> List[TaskRecord]:
            with self._get_connection() as conn:
                cur = conn.execute(
                    "SELECT * FROM idempotency_tasks WHERE context_id = ? ORDER BY created_at ASC",
                    (context_id,),
                )
                return [self._row_to_record(r) for r in cur.fetchall()]

        return await asyncio.to_thread(_query)

    async def try_acquire_lease(
        self,
        task_id: str,
        context_id: str,
        worker_id: str,
        lease_ttl_seconds: int,
    ) -> LeaseAcquireResult:
        def _transact() -> LeaseAcquireResult:
            now = time.time()
            lease_expires = now + lease_ttl_seconds

            with self._get_connection() as conn:
                conn.isolation_level = "EXCLUSIVE"
                cur = conn.execute(
                    "SELECT * FROM idempotency_tasks WHERE task_id = ?",
                    (task_id,),
                )
                row = cur.fetchone()

                if row is None:
                    # Brand new task
                    conn.execute(
                        """
                        INSERT INTO idempotency_tasks (
                            task_id, context_id, status, worker_id, lease_expires_at,
                            step_checkpoints_json, created_at, updated_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            task_id,
                            context_id,
                            TaskStatus.EXECUTING.value,
                            worker_id,
                            lease_expires,
                            json.dumps({}),
                            now,
                            now,
                        ),
                    )
                    conn.commit()
                    cur = conn.execute("SELECT * FROM idempotency_tasks WHERE task_id = ?", (task_id,))
                    return LeaseAcquireResult(
                        acquired=True,
                        status=TaskStatus.EXECUTING,
                        record=self._row_to_record(cur.fetchone()),
                    )

                record = self._row_to_record(row)

                # Case 1: Already completed
                if record.status == TaskStatus.COMPLETED:
                    return LeaseAcquireResult(
                        acquired=False,
                        status=TaskStatus.COMPLETED,
                        record=record,
                        reason="ALREADY_COMPLETED",
                    )

                # Case 2: Currently executing
                if record.status == TaskStatus.EXECUTING:
                    # Check lease expiration
                    if record.lease_expires_at and now < record.lease_expires_at and record.worker_id != worker_id:
                        return LeaseAcquireResult(
                            acquired=False,
                            status=TaskStatus.EXECUTING,
                            record=record,
                            reason="LOCKED_BY_ANOTHER_WORKER",
                        )

                    # Lease expired or owned by same worker resuming -> STEAL / RE-ACQUIRE LEASE
                    conn.execute(
                        """
                        UPDATE idempotency_tasks
                        SET status = ?, worker_id = ?, lease_expires_at = ?, updated_at = ?
                        WHERE task_id = ?
                        """,
                        (
                            TaskStatus.EXECUTING.value,
                            worker_id,
                            lease_expires,
                            now,
                            task_id,
                        ),
                    )
                    conn.commit()
                    cur = conn.execute("SELECT * FROM idempotency_tasks WHERE task_id = ?", (task_id,))
                    return LeaseAcquireResult(
                        acquired=True,
                        status=TaskStatus.EXECUTING,
                        record=self._row_to_record(cur.fetchone()),
                        reason="LEASE_RENEWED_OR_STOLEN",
                    )

                # Case 3: PENDING or previously FAILED (retry)
                conn.execute(
                    """
                    UPDATE idempotency_tasks
                    SET status = ?, worker_id = ?, lease_expires_at = ?, updated_at = ?
                    WHERE task_id = ?
                    """,
                    (
                        TaskStatus.EXECUTING.value,
                        worker_id,
                        lease_expires,
                        now,
                        task_id,
                    ),
                )
                conn.commit()
                cur = conn.execute("SELECT * FROM idempotency_tasks WHERE task_id = ?", (task_id,))
                return LeaseAcquireResult(
                    acquired=True,
                    status=TaskStatus.EXECUTING,
                    record=self._row_to_record(cur.fetchone()),
                )

        async with self._lock:
            return await asyncio.to_thread(_transact)

    async def renew_lease(
        self,
        task_id: str,
        worker_id: str,
        extend_seconds: int,
    ) -> bool:
        def _renew() -> bool:
            now = time.time()
            lease_expires = now + extend_seconds
            with self._get_connection() as conn:
                cur = conn.execute(
                    """
                    UPDATE idempotency_tasks
                    SET lease_expires_at = ?, updated_at = ?
                    WHERE task_id = ? AND worker_id = ? AND status = ?
                    """,
                    (lease_expires, now, task_id, worker_id, TaskStatus.EXECUTING.value),
                )
                conn.commit()
                return cur.rowcount > 0

        return await asyncio.to_thread(_renew)

    async def record_step_checkpoint(
        self,
        task_id: str,
        checkpoint: StepCheckpoint,
    ) -> bool:
        def _record() -> bool:
            now = time.time()
            with self._get_connection() as conn:
                cur = conn.execute(
                    "SELECT step_checkpoints_json FROM idempotency_tasks WHERE task_id = ?",
                    (task_id,),
                )
                row = cur.fetchone()
                if not row:
                    return False
                checkpoints = json.loads(row["step_checkpoints_json"] or "{}")
                checkpoints[checkpoint.step_name] = checkpoint.model_dump()

                conn.execute(
                    """
                    UPDATE idempotency_tasks
                    SET step_checkpoints_json = ?, updated_at = ?
                    WHERE task_id = ?
                    """,
                    (json.dumps(checkpoints), now, task_id),
                )
                conn.commit()
                return True

        async with self._lock:
            return await asyncio.to_thread(_record)

    async def mark_completed(
        self,
        task_id: str,
        result: TaskResult,
    ) -> bool:
        def _complete() -> bool:
            now = time.time()
            result_json = result.model_dump_json()
            with self._get_connection() as conn:
                cur = conn.execute(
                    """
                    UPDATE idempotency_tasks
                    SET status = ?, result_json = ?, error = NULL, lease_expires_at = NULL, updated_at = ?
                    WHERE task_id = ?
                    """,
                    (TaskStatus.COMPLETED.value, result_json, now, task_id),
                )
                conn.commit()
                return cur.rowcount > 0

        async with self._lock:
            return await asyncio.to_thread(_complete)

    async def mark_failed(
        self,
        task_id: str,
        error_message: str,
    ) -> bool:
        def _fail() -> bool:
            now = time.time()
            with self._get_connection() as conn:
                cur = conn.execute(
                    """
                    UPDATE idempotency_tasks
                    SET status = ?, error = ?, lease_expires_at = NULL, updated_at = ?
                    WHERE task_id = ?
                    """,
                    (TaskStatus.FAILED.value, error_message, now, task_id),
                )
                conn.commit()
                return cur.rowcount > 0

        async with self._lock:
            return await asyncio.to_thread(_fail)

    async def list_pending_or_stale(
        self,
        stale_threshold_seconds: Optional[int] = None,
    ) -> List[TaskRecord]:
        def _query() -> List[TaskRecord]:
            now = time.time()
            with self._get_connection() as conn:
                cur = conn.execute(
                    """
                    SELECT * FROM idempotency_tasks
                    WHERE status = ? OR (status = ? AND lease_expires_at IS NOT NULL AND lease_expires_at < ?)
                    ORDER BY created_at ASC
                    """,
                    (TaskStatus.PENDING.value, TaskStatus.EXECUTING.value, now),
                )
                return [self._row_to_record(r) for r in cur.fetchall()]

        return await asyncio.to_thread(_query)

    async def get_cursor(self) -> Optional[str]:
        def _get() -> Optional[str]:
            with self._get_connection() as conn:
                cur = conn.execute("SELECT cursor FROM idempotency_ledger_sync WHERE id = 1")
                row = cur.fetchone()
                return row["cursor"] if row else None

        return await asyncio.to_thread(_get)

    async def set_cursor(self, cursor: str) -> None:
        def _set() -> None:
            now = time.time()
            with self._get_connection() as conn:
                conn.execute(
                    """
                    INSERT INTO idempotency_ledger_sync (id, cursor, updated_at)
                    VALUES (1, ?, ?)
                    ON CONFLICT(id) DO UPDATE SET cursor = excluded.cursor, updated_at = excluded.updated_at
                    """,
                    (cursor, now),
                )
                conn.commit()

        await asyncio.to_thread(_set)

    async def close(self) -> None:
        # SQLite connection handles are short-lived per operation in this store
        pass
