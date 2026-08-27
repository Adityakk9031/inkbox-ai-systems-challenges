"""
InkboxIdempotencyManager - Central A2A Task Deduplication and Replay Protection Engine.

Orchestrates distributed lease acquisition, double-delivery locking,
side-effect step memoization, and broker acknowledgment.
"""

from __future__ import annotations

import asyncio
import logging
import os
import socket
import time
import uuid
from typing import Any, Awaitable, Callable, Dict, Optional

from inkbox_idempotency.context import IdempotentExecutionContext
from inkbox_idempotency.schemas import (
    IdempotencyError,
    LeaseAcquireResult,
    TaskLockContentionError,
    TaskPayload,
    TaskRecord,
    TaskResult,
    TaskStatus,
)
from inkbox_idempotency.sdk_mock.client import InkboxClient
from inkbox_idempotency.storage.base import BaseDeduplicationStore
from inkbox_idempotency.storage.sqlite_store import SQLiteDeduplicationStore

logger = logging.getLogger("inkbox.idempotency")


class InkboxIdempotencyManager:
    """
    Manager for guaranteeing idempotent execution of Inkbox A2A tasks.
    Protects against duplicate webhook deliveries, worker crashes, and network partitions.
    """

    def __init__(
        self,
        store: Optional[BaseDeduplicationStore] = None,
        inkbox_client: Optional[InkboxClient] = None,
        worker_id: Optional[str] = None,
        default_lease_ttl: int = 30,
        lock_wait_timeout: float = 15.0,
        poll_interval: float = 0.2,
    ):
        self.store = store or SQLiteDeduplicationStore()
        self.inkbox_client = inkbox_client
        self.worker_id = worker_id or f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:6]}"
        self.default_lease_ttl = default_lease_ttl
        self.lock_wait_timeout = lock_wait_timeout
        self.poll_interval = poll_interval

        # Local completion events for in-process fast notification across coroutines
        self._completion_events: Dict[str, asyncio.Event] = {}
        self._lock = asyncio.Lock()

        # Telemetry metrics
        self.metrics = {
            "cache_hits": 0,
            "executions_started": 0,
            "executions_completed": 0,
            "executions_failed": 0,
            "lock_waits": 0,
            "leases_stolen": 0,
        }

    async def _get_or_create_event(self, task_id: str) -> asyncio.Event:
        async with self._lock:
            if task_id not in self._completion_events:
                self._completion_events[task_id] = asyncio.Event()
            return self._completion_events[task_id]

    async def _notify_completion(self, task_id: str) -> None:
        async with self._lock:
            event = self._completion_events.get(task_id)
            if event:
                event.set()

    async def handle_task(
        self,
        payload: TaskPayload,
        handler: Callable[[IdempotentExecutionContext], Awaitable[Any]],
    ) -> TaskResult:
        """
        Execute an incoming A2A task webhook with full idempotency guarantees.

        Three execution pathways:
        1. COMPLETED: Task was already processed. Return cached result immediately (0 side effects).
        2. EXECUTING (Double-delivery / Retry): Wait for in-flight worker to finish or lease to expire.
        3. PENDING / New: Acquire lease, run handler with step checkpointing, cache result & ack broker.
        """
        task_id = payload.task_id
        context_id = payload.context_id
        lease_ttl = payload.lease_ttl_seconds or self.default_lease_ttl

        logger.info(
            f"Ingesting task {task_id} (context: {context_id}, attempt: {payload.delivery_attempt}) "
            f"on worker {self.worker_id}"
        )

        start_time = time.time()

        # Step 1: Attempt to acquire task lease in deduplication store
        acquire_result = await self.store.try_acquire_lease(
            task_id=task_id,
            context_id=context_id,
            worker_id=self.worker_id,
            lease_ttl_seconds=lease_ttl,
        )

        # Case 1: Task already COMPLETED -> Immediate Cache Hit
        if not acquire_result.acquired and acquire_result.status == TaskStatus.COMPLETED:
            self.metrics["cache_hits"] += 1
            record = acquire_result.record
            if record and record.result:
                logger.info(f"Task {task_id} already COMPLETED. Returning cached result without re-execution.")
                cached_res = record.result.model_copy()
                cached_res.cached = True
                return cached_res
            # Fallback if record somehow has no result object
            return TaskResult(
                task_id=task_id,
                context_id=context_id,
                status=TaskStatus.COMPLETED,
                output=None,
                cached=True,
            )

        # Case 2: Task currently EXECUTING on another worker or thread (Double delivery)
        if not acquire_result.acquired and acquire_result.status == TaskStatus.EXECUTING:
            logger.warning(
                f"Task {task_id} is currently EXECUTING by another worker. "
                f"Locking execution and waiting up to {self.lock_wait_timeout}s..."
            )
            self.metrics["lock_waits"] += 1
            cached_result = await self._wait_for_in_flight_task(payload, lease_ttl)
            if cached_result:
                return cached_result
            # If wait timed out and lease expired, re-attempt acquisition
            acquire_result = await self.store.try_acquire_lease(
                task_id=task_id,
                context_id=context_id,
                worker_id=self.worker_id,
                lease_ttl_seconds=lease_ttl,
            )
            if not acquire_result.acquired:
                raise TaskLockContentionError(
                    f"Task {task_id} is locked by active worker {acquire_result.record.worker_id if acquire_result.record else 'unknown'}."
                )

        if acquire_result.reason == "LEASE_RENEWED_OR_STOLEN":
            self.metrics["leases_stolen"] += 1
            logger.warning(f"Lease for task {task_id} was expired or crashed. Stolen/resumed by worker {self.worker_id}.")

        # Case 3: We own the execution lease -> Execute handler with step context
        self.metrics["executions_started"] += 1
        record = acquire_result.record or await self.store.get(task_id)

        # Heartbeat bridge to broker
        async def _heartbeat_bridge(t_id: str, ttl: int) -> None:
            if self.inkbox_client:
                await self.inkbox_client.report_heartbeat(t_id, ttl)

        ctx = IdempotentExecutionContext(
            payload=payload,
            record=record,
            store=self.store,
            worker_id=self.worker_id,
            heartbeat_fn=_heartbeat_bridge,
        )

        event = await self._get_or_create_event(task_id)
        event.clear()

        try:
            handler_output = await handler(ctx)
            duration_ms = (time.time() - start_time) * 1000

            task_result = TaskResult(
                task_id=task_id,
                context_id=context_id,
                status=TaskStatus.COMPLETED,
                output=handler_output,
                completed_at=time.time(),
                execution_time_ms=duration_ms,
                step_checkpoints=ctx.step_checkpoints,
                cached=False,
            )

            # Persist to local deduplication store
            await self.store.mark_completed(task_id, task_result)

            # Acknowledge to central Inkbox ledger
            if self.inkbox_client:
                await self.inkbox_client.acknowledge_task(task_id, task_result)

            self.metrics["executions_completed"] += 1
            logger.info(f"Task {task_id} COMPLETED successfully in {duration_ms:.2f}ms.")
            return task_result

        except Exception as exc:
            duration_ms = (time.time() - start_time) * 1000
            error_msg = f"{type(exc).__name__}: {str(exc)}"
            logger.error(f"Task {task_id} FAILED after {duration_ms:.2f}ms: {error_msg}")

            await self.store.mark_failed(task_id, error_msg)
            if self.inkbox_client:
                await self.inkbox_client.report_failure(task_id, error_msg, retryable=True)

            self.metrics["executions_failed"] += 1
            raise

        finally:
            await self._notify_completion(task_id)

    async def _wait_for_in_flight_task(
        self,
        payload: TaskPayload,
        lease_ttl: int,
    ) -> Optional[TaskResult]:
        """
        Wait for a concurrent execution to finish.
        Returns cached TaskResult if completed, or None if lease expired / timed out.
        """
        task_id = payload.task_id
        deadline = time.time() + self.lock_wait_timeout

        event = await self._get_or_create_event(task_id)

        while time.time() < deadline:
            try:
                # Wait for in-process event or poll interval
                await asyncio.wait_for(event.wait(), timeout=self.poll_interval)
            except asyncio.TimeoutError:
                pass

            # Check store status
            record = await self.store.get(task_id)
            if not record:
                return None

            if record.status == TaskStatus.COMPLETED and record.result:
                self.metrics["cache_hits"] += 1
                res = record.result.model_copy()
                res.cached = True
                return res

            if record.status == TaskStatus.FAILED:
                # Prior execution failed; caller should re-acquire and retry
                return None

            if record.is_lease_expired():
                # Lease expired on executing worker; return None so caller can steal lease
                return None

        # Lock wait timed out
        return None

    async def get_task_state(self, task_id: str) -> Optional[TaskRecord]:
        """Query local deduplication store for a task."""
        return await self.store.get(task_id)

    async def close(self) -> None:
        """Close store and resources."""
        await self.store.close()
