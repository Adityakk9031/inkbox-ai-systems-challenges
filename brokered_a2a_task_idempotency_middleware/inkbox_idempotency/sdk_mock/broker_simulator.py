"""
Inkbox A2A Broker Ledger Simulator.

Simulates the central Inkbox atomic ledger, webhook dispatch,
retry schedules (up to 24 hours), and cursor pagination.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any, Dict, List, Optional, Tuple

from inkbox_idempotency.schemas import TaskPayload, TaskResult, TaskStatus


class InkboxBrokerSimulator:
    """
    In-memory / persistent ledger simulator replicating Inkbox's cloud broker.
    """

    def __init__(self):
        self._tasks: Dict[str, Dict[str, Any]] = {}
        self._ledger_sequence: List[str] = []
        self._lock = asyncio.Lock()

    async def submit_task(
        self,
        task_id: str,
        context_id: str,
        caller_agent_id: str,
        target_agent_id: str,
        action: str,
        params: Dict[str, Any],
        lease_ttl_seconds: int = 30,
    ) -> TaskPayload:
        """Submit a new task to the central broker ledger."""
        async with self._lock:
            payload = TaskPayload(
                task_id=task_id,
                context_id=context_id,
                caller_agent_id=caller_agent_id,
                target_agent_id=target_agent_id,
                action=action,
                params=params,
                lease_ttl_seconds=lease_ttl_seconds,
                delivery_attempt=1,
                created_at=time.time(),
            )
            self._tasks[task_id] = {
                "payload": payload,
                "status": TaskStatus.PENDING,
                "result": None,
                "error": None,
                "delivery_attempt": 1,
                "heartbeat_until": 0.0,
                "ledger_index": len(self._ledger_sequence),
                "created_at": time.time(),
                "updated_at": time.time(),
            }
            self._ledger_sequence.append(task_id)
            return payload

    async def fetch_agent_ledger(
        self,
        agent_id: str,
        cursor: Optional[str] = None,
        limit: int = 50,
        status_filter: Optional[List[TaskStatus]] = None,
    ) -> Tuple[List[TaskPayload], Optional[str]]:
        """Cursor pagination for an agent querying its assigned ledger tasks."""
        async with self._lock:
            start_index = 0
            if cursor is not None:
                try:
                    start_index = int(cursor) + 1
                except ValueError:
                    start_index = 0

            if start_index >= len(self._ledger_sequence):
                return [], str(len(self._ledger_sequence) - 1) if self._ledger_sequence else None

            matching: List[TaskPayload] = []
            last_index = start_index

            for idx in range(start_index, len(self._ledger_sequence)):
                tid = self._ledger_sequence[idx]
                item = self._tasks.get(tid)
                if not item:
                    continue

                payload: TaskPayload = item["payload"]
                if payload.target_agent_id == agent_id:
                    status = item["status"]
                    if status_filter is None or status in status_filter:
                        # Copy payload with current delivery attempt
                        p_copy = payload.model_copy()
                        p_copy.delivery_attempt = item["delivery_attempt"]
                        matching.append(p_copy)

                last_index = idx
                if len(matching) >= limit:
                    break

            next_cursor = str(last_index)
            return matching, next_cursor

    async def acknowledge_task(self, task_id: str, result: TaskResult) -> bool:
        async with self._lock:
            item = self._tasks.get(task_id)
            if not item:
                return False
            item["status"] = TaskStatus.COMPLETED
            item["result"] = result
            item["updated_at"] = time.time()
            return True

    async def record_heartbeat(self, task_id: str, agent_id: str, lease_ttl_seconds: int) -> bool:
        async with self._lock:
            item = self._tasks.get(task_id)
            if not item:
                return False
            item["heartbeat_until"] = time.time() + lease_ttl_seconds
            item["status"] = TaskStatus.EXECUTING
            return True

    async def record_failure(self, task_id: str, error: str, retryable: bool) -> bool:
        async with self._lock:
            item = self._tasks.get(task_id)
            if not item:
                return False
            item["status"] = TaskStatus.FAILED if not retryable else TaskStatus.PENDING
            item["error"] = error
            item["delivery_attempt"] += 1
            item["updated_at"] = time.time()
            return True

    async def get_task_status(self, task_id: str) -> Optional[TaskStatus]:
        async with self._lock:
            item = self._tasks.get(task_id)
            return item["status"] if item else None

    async def get_task_result(self, task_id: str) -> Optional[TaskResult]:
        async with self._lock:
            item = self._tasks.get(task_id)
            return item.get("result") if item else None
