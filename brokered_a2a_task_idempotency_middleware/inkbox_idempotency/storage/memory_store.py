"""
In-Memory Deduplication Store with Asyncio Locking.

Suitable for ephemeral test harnesses, unit tests, and single-session benchmarks.
"""

from __future__ import annotations

import asyncio
import time
from typing import Dict, List, Optional

from inkbox_idempotency.schemas import (
    LeaseAcquireResult,
    StepCheckpoint,
    TaskRecord,
    TaskResult,
    TaskStatus,
)
from inkbox_idempotency.storage.base import BaseDeduplicationStore


class InMemoryDeduplicationStore(BaseDeduplicationStore):
    """
    High-performance in-memory deduplication store.
    """

    def __init__(self):
        self._tasks: Dict[str, TaskRecord] = {}
        self._cursor: Optional[str] = None
        self._lock = asyncio.Lock()

    async def get(self, task_id: str) -> Optional[TaskRecord]:
        async with self._lock:
            record = self._tasks.get(task_id)
            return record.model_copy(deep=True) if record else None

    async def get_by_context(self, context_id: str) -> List[TaskRecord]:
        async with self._lock:
            return [
                rec.model_copy(deep=True)
                for rec in sorted(self._tasks.values(), key=lambda r: r.created_at)
                if rec.context_id == context_id
            ]

    async def try_acquire_lease(
        self,
        task_id: str,
        context_id: str,
        worker_id: str,
        lease_ttl_seconds: int,
    ) -> LeaseAcquireResult:
        async with self._lock:
            now = time.time()
            lease_expires = now + lease_ttl_seconds

            if task_id not in self._tasks:
                record = TaskRecord(
                    task_id=task_id,
                    context_id=context_id,
                    status=TaskStatus.EXECUTING,
                    worker_id=worker_id,
                    lease_expires_at=lease_expires,
                    created_at=now,
                    updated_at=now,
                )
                self._tasks[task_id] = record
                return LeaseAcquireResult(
                    acquired=True,
                    status=TaskStatus.EXECUTING,
                    record=record.model_copy(deep=True),
                )

            record = self._tasks[task_id]

            if record.status == TaskStatus.COMPLETED:
                return LeaseAcquireResult(
                    acquired=False,
                    status=TaskStatus.COMPLETED,
                    record=record.model_copy(deep=True),
                    reason="ALREADY_COMPLETED",
                )

            if record.status == TaskStatus.EXECUTING:
                if record.lease_expires_at and now < record.lease_expires_at and record.worker_id != worker_id:
                    return LeaseAcquireResult(
                        acquired=False,
                        status=TaskStatus.EXECUTING,
                        record=record.model_copy(deep=True),
                        reason="LOCKED_BY_ANOTHER_WORKER",
                    )

                # Lease expired or same worker
                record.status = TaskStatus.EXECUTING
                record.worker_id = worker_id
                record.lease_expires_at = lease_expires
                record.updated_at = now
                return LeaseAcquireResult(
                    acquired=True,
                    status=TaskStatus.EXECUTING,
                    record=record.model_copy(deep=True),
                    reason="LEASE_RENEWED_OR_STOLEN",
                )

            record.status = TaskStatus.EXECUTING
            record.worker_id = worker_id
            record.lease_expires_at = lease_expires
            record.updated_at = now
            return LeaseAcquireResult(
                acquired=True,
                status=TaskStatus.EXECUTING,
                record=record.model_copy(deep=True),
            )

    async def renew_lease(
        self,
        task_id: str,
        worker_id: str,
        extend_seconds: int,
    ) -> bool:
        async with self._lock:
            record = self._tasks.get(task_id)
            if not record:
                return False
            if record.worker_id == worker_id and record.status == TaskStatus.EXECUTING:
                record.lease_expires_at = time.time() + extend_seconds
                record.updated_at = time.time()
                return True
            return False

    async def record_step_checkpoint(
        self,
        task_id: str,
        checkpoint: StepCheckpoint,
    ) -> bool:
        async with self._lock:
            record = self._tasks.get(task_id)
            if not record:
                return False
            record.step_checkpoints[checkpoint.step_name] = checkpoint
            record.updated_at = time.time()
            return True

    async def mark_completed(
        self,
        task_id: str,
        result: TaskResult,
    ) -> bool:
        async with self._lock:
            record = self._tasks.get(task_id)
            if not record:
                return False
            record.status = TaskStatus.COMPLETED
            record.result = result
            record.error = None
            record.lease_expires_at = None
            record.updated_at = time.time()
            return True

    async def mark_failed(
        self,
        task_id: str,
        error_message: str,
    ) -> bool:
        async with self._lock:
            record = self._tasks.get(task_id)
            if not record:
                return False
            record.status = TaskStatus.FAILED
            record.error = error_message
            record.lease_expires_at = None
            record.updated_at = time.time()
            return True

    async def list_pending_or_stale(
        self,
        stale_threshold_seconds: Optional[int] = None,
    ) -> List[TaskRecord]:
        async with self._lock:
            now = time.time()
            results = []
            for rec in self._tasks.values():
                if rec.status == TaskStatus.PENDING:
                    results.append(rec.model_copy(deep=True))
                elif rec.status == TaskStatus.EXECUTING and rec.lease_expires_at and rec.lease_expires_at < now:
                    results.append(rec.model_copy(deep=True))
            return results

    async def get_cursor(self) -> Optional[str]:
        async with self._lock:
            return self._cursor

    async def set_cursor(self, cursor: str) -> None:
        async with self._lock:
            self._cursor = cursor

    async def close(self) -> None:
        pass
