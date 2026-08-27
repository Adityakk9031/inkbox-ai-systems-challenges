"""
JSON File-backed Deduplication Store with Atomic Writes.

Ideal for lightweight CLI single-process or ephemeral container environments.
"""

from __future__ import annotations

import asyncio
import json
import os
import tempfile
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

from inkbox_idempotency.schemas import (
    LeaseAcquireResult,
    StepCheckpoint,
    TaskRecord,
    TaskResult,
    TaskStatus,
)
from inkbox_idempotency.storage.base import BaseDeduplicationStore


class JsonFileDeduplicationStore(BaseDeduplicationStore):
    """
    Persistent JSON store utilizing atomic filesystem write-and-replace (tempfile -> rename).
    """

    def __init__(self, file_path: str = "inkbox_idempotency.json"):
        self.file_path = Path(file_path).resolve()
        self._lock = asyncio.Lock()
        self._init_file()

    def _init_file(self) -> None:
        self.file_path.parent.mkdir(parents=True, exist_ok=True)
        if not self.file_path.exists():
            initial_data = {"tasks": {}, "cursor": None}
            self._write_atomic(initial_data)

    def _read_data(self) -> Dict[str, Any]:
        if not self.file_path.exists():
            return {"tasks": {}, "cursor": None}
        try:
            with open(self.file_path, "r", encoding="utf-8") as f:
                return json.load(f)
        except (json.JSONDecodeError, FileNotFoundError):
            return {"tasks": {}, "cursor": None}

    def _write_atomic(self, data: Dict[str, Any]) -> None:
        parent = self.file_path.parent
        fd, tmp_path = tempfile.mkstemp(dir=parent, prefix="inkbox_idem_", suffix=".tmp")
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2)
        os.replace(tmp_path, self.file_path)

    def _raw_to_record(self, raw: Dict[str, Any]) -> TaskRecord:
        return TaskRecord.model_validate(raw)

    async def get(self, task_id: str) -> Optional[TaskRecord]:
        async with self._lock:
            data = await asyncio.to_thread(self._read_data)
            raw = data.get("tasks", {}).get(task_id)
            return self._raw_to_record(raw) if raw else None

    async def get_by_context(self, context_id: str) -> List[TaskRecord]:
        async with self._lock:
            data = await asyncio.to_thread(self._read_data)
            results = []
            for raw in data.get("tasks", {}).values():
                if raw.get("context_id") == context_id:
                    results.append(self._raw_to_record(raw))
            results.sort(key=lambda r: r.created_at)
            return results

    async def try_acquire_lease(
        self,
        task_id: str,
        context_id: str,
        worker_id: str,
        lease_ttl_seconds: int,
    ) -> LeaseAcquireResult:
        async with self._lock:
            data = await asyncio.to_thread(self._read_data)
            tasks = data.setdefault("tasks", {})
            now = time.time()
            lease_expires = now + lease_ttl_seconds

            if task_id not in tasks:
                record = TaskRecord(
                    task_id=task_id,
                    context_id=context_id,
                    status=TaskStatus.EXECUTING,
                    worker_id=worker_id,
                    lease_expires_at=lease_expires,
                    created_at=now,
                    updated_at=now,
                )
                tasks[task_id] = record.model_dump()
                await asyncio.to_thread(self._write_atomic, data)
                return LeaseAcquireResult(
                    acquired=True,
                    status=TaskStatus.EXECUTING,
                    record=record,
                )

            record = self._raw_to_record(tasks[task_id])

            # Case 1: COMPLETED
            if record.status == TaskStatus.COMPLETED:
                return LeaseAcquireResult(
                    acquired=False,
                    status=TaskStatus.COMPLETED,
                    record=record,
                    reason="ALREADY_COMPLETED",
                )

            # Case 2: EXECUTING
            if record.status == TaskStatus.EXECUTING:
                if record.lease_expires_at and now < record.lease_expires_at and record.worker_id != worker_id:
                    return LeaseAcquireResult(
                        acquired=False,
                        status=TaskStatus.EXECUTING,
                        record=record,
                        reason="LOCKED_BY_ANOTHER_WORKER",
                    )

                # Lease expired or same worker
                record.status = TaskStatus.EXECUTING
                record.worker_id = worker_id
                record.lease_expires_at = lease_expires
                record.updated_at = now
                tasks[task_id] = record.model_dump()
                await asyncio.to_thread(self._write_atomic, data)
                return LeaseAcquireResult(
                    acquired=True,
                    status=TaskStatus.EXECUTING,
                    record=record,
                    reason="LEASE_RENEWED_OR_STOLEN",
                )

            # Case 3: PENDING / FAILED
            record.status = TaskStatus.EXECUTING
            record.worker_id = worker_id
            record.lease_expires_at = lease_expires
            record.updated_at = now
            tasks[task_id] = record.model_dump()
            await asyncio.to_thread(self._write_atomic, data)
            return LeaseAcquireResult(
                acquired=True,
                status=TaskStatus.EXECUTING,
                record=record,
            )

    async def renew_lease(
        self,
        task_id: str,
        worker_id: str,
        extend_seconds: int,
    ) -> bool:
        async with self._lock:
            data = await asyncio.to_thread(self._read_data)
            tasks = data.get("tasks", {})
            if task_id not in tasks:
                return False
            raw = tasks[task_id]
            if raw.get("worker_id") == worker_id and raw.get("status") == TaskStatus.EXECUTING.value:
                raw["lease_expires_at"] = time.time() + extend_seconds
                raw["updated_at"] = time.time()
                await asyncio.to_thread(self._write_atomic, data)
                return True
            return False

    async def record_step_checkpoint(
        self,
        task_id: str,
        checkpoint: StepCheckpoint,
    ) -> bool:
        async with self._lock:
            data = await asyncio.to_thread(self._read_data)
            tasks = data.get("tasks", {})
            if task_id not in tasks:
                return False
            raw = tasks[task_id]
            checkpoints = raw.setdefault("step_checkpoints", {})
            checkpoints[checkpoint.step_name] = checkpoint.model_dump()
            raw["updated_at"] = time.time()
            await asyncio.to_thread(self._write_atomic, data)
            return True

    async def mark_completed(
        self,
        task_id: str,
        result: TaskResult,
    ) -> bool:
        async with self._lock:
            data = await asyncio.to_thread(self._read_data)
            tasks = data.get("tasks", {})
            if task_id not in tasks:
                return False
            raw = tasks[task_id]
            raw["status"] = TaskStatus.COMPLETED.value
            raw["result"] = result.model_dump()
            raw["error"] = None
            raw["lease_expires_at"] = None
            raw["updated_at"] = time.time()
            await asyncio.to_thread(self._write_atomic, data)
            return True

    async def mark_failed(
        self,
        task_id: str,
        error_message: str,
    ) -> bool:
        async with self._lock:
            data = await asyncio.to_thread(self._read_data)
            tasks = data.get("tasks", {})
            if task_id not in tasks:
                return False
            raw = tasks[task_id]
            raw["status"] = TaskStatus.FAILED.value
            raw["error"] = error_message
            raw["lease_expires_at"] = None
            raw["updated_at"] = time.time()
            await asyncio.to_thread(self._write_atomic, data)
            return True

    async def list_pending_or_stale(
        self,
        stale_threshold_seconds: Optional[int] = None,
    ) -> List[TaskRecord]:
        async with self._lock:
            data = await asyncio.to_thread(self._read_data)
            now = time.time()
            results = []
            for raw in data.get("tasks", {}).values():
                rec = self._raw_to_record(raw)
                if rec.status == TaskStatus.PENDING:
                    results.append(rec)
                elif rec.status == TaskStatus.EXECUTING and rec.lease_expires_at and rec.lease_expires_at < now:
                    results.append(rec)
            return results

    async def get_cursor(self) -> Optional[str]:
        async with self._lock:
            data = await asyncio.to_thread(self._read_data)
            return data.get("cursor")

    async def set_cursor(self, cursor: str) -> None:
        async with self._lock:
            data = await asyncio.to_thread(self._read_data)
            data["cursor"] = cursor
            await asyncio.to_thread(self._write_atomic, data)

    async def close(self) -> None:
        pass
