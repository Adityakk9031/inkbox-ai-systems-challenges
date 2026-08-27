"""
Idempotent Execution Context for Inkbox A2A tasks.

Provides step-level checkpointing and side-effect memoization.
If a worker crashes mid-task, previously executed steps are safely skipped
and their recorded results returned on replay, preventing duplicate external side-effects.
"""

from __future__ import annotations

import inspect
import time
from typing import Any, Awaitable, Callable, Dict, Optional

from inkbox_idempotency.schemas import StepCheckpoint, TaskPayload, TaskRecord, TaskStatus


class StepContext:
    """Context manager wrapper for step execution."""

    def __init__(self, execution_context: "IdempotentExecutionContext", step_name: str):
        self.ctx = execution_context
        self.step_name = step_name
        self.output: Optional[Any] = None
        self.skipped: bool = False
        self.start_time: float = 0.0

    def set_output(self, value: Any) -> None:
        self.output = value

    async def __aenter__(self) -> "StepContext":
        self.start_time = time.time()
        # Check if already completed in store
        existing = self.ctx.get_step_checkpoint(self.step_name)
        if existing and existing.status == TaskStatus.COMPLETED:
            self.skipped = True
            self.output = existing.output
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> bool:
        if exc_type is not None:
            # Step raised an error
            checkpoint = StepCheckpoint(
                step_name=self.step_name,
                status=TaskStatus.FAILED,
                error=str(exc_val),
                duration_ms=(time.time() - self.start_time) * 1000,
            )
            await self.ctx.record_step(checkpoint)
            return False  # bubble exception

        if not self.skipped:
            duration_ms = (time.time() - self.start_time) * 1000
            checkpoint = StepCheckpoint(
                step_name=self.step_name,
                status=TaskStatus.COMPLETED,
                output=self.output,
                duration_ms=duration_ms,
            )
            await self.ctx.record_step(checkpoint)
        return True


class IdempotentExecutionContext:
    """
    Execution context provided to task handlers.
    Exposes task metadata, step checkpointing, and lease heartbeats.
    """

    def __init__(
        self,
        payload: TaskPayload,
        record: TaskRecord,
        store: Any,  # BaseDeduplicationStore
        worker_id: str,
        heartbeat_fn: Optional[Callable[[str, int], Awaitable[None]]] = None,
    ):
        self.payload = payload
        self.record = record
        self.store = store
        self.worker_id = worker_id
        self.heartbeat_fn = heartbeat_fn
        self.step_checkpoints: Dict[str, StepCheckpoint] = dict(record.step_checkpoints)

    @property
    def task_id(self) -> str:
        return self.payload.task_id

    @property
    def context_id(self) -> str:
        return self.payload.context_id

    @property
    def action(self) -> str:
        return self.payload.action

    @property
    def params(self) -> Dict[str, Any]:
        return self.payload.params

    def get_step_checkpoint(self, step_name: str) -> Optional[StepCheckpoint]:
        """Retrieve existing checkpoint for a step name."""
        return self.step_checkpoints.get(step_name)

    async def record_step(self, checkpoint: StepCheckpoint) -> None:
        """Save a step checkpoint locally and in the backing store."""
        self.step_checkpoints[checkpoint.step_name] = checkpoint
        await self.store.record_step_checkpoint(self.task_id, checkpoint)

    def step(self, step_name: str) -> StepContext:
        """
        Context manager for guarding a discrete sub-step.

        Example:
            async with ctx.step("process_payment") as s:
                if not s.skipped:
                    result = await payment_gateway.charge(...)
                    s.set_output(result)
        """
        return StepContext(self, step_name)

    async def run_step(
        self,
        step_name: str,
        func: Callable[..., Any],
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        """
        Execute a callable guarded by step-level idempotency memoization.

        If the step was previously executed, returns cached output without calling func.
        """
        existing = self.get_step_checkpoint(step_name)
        if existing and existing.status == TaskStatus.COMPLETED:
            return existing.output

        start_time = time.time()
        try:
            if inspect.iscoroutinefunction(func):
                result = await func(*args, **kwargs)
            else:
                result = func(*args, **kwargs)

            duration_ms = (time.time() - start_time) * 1000
            checkpoint = StepCheckpoint(
                step_name=step_name,
                status=TaskStatus.COMPLETED,
                output=result,
                duration_ms=duration_ms,
            )
            await self.record_step(checkpoint)
            return result
        except Exception as exc:
            duration_ms = (time.time() - start_time) * 1000
            checkpoint = StepCheckpoint(
                step_name=step_name,
                status=TaskStatus.FAILED,
                error=str(exc),
                duration_ms=duration_ms,
            )
            await self.record_step(checkpoint)
            raise

    async def heartbeat(self, extend_seconds: Optional[int] = None) -> None:
        """Renew the worker execution lease to prevent timeout during long operations."""
        ttl = extend_seconds or self.payload.lease_ttl_seconds
        await self.store.renew_lease(self.task_id, self.worker_id, ttl)
        if self.heartbeat_fn:
            await self.heartbeat_fn(self.task_id, ttl)
