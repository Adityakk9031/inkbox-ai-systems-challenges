"""
Abstract Base Deduplication Store Interface.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Dict, List, Optional
from inkbox_idempotency.schemas import LeaseAcquireResult, StepCheckpoint, TaskRecord, TaskResult, TaskStatus


class BaseDeduplicationStore(ABC):
    """
    Abstract contract for storing and querying A2A task deduplication state.
    Implementations must guarantee thread and process safety for lease acquisition.
    """

    @abstractmethod
    async def get(self, task_id: str) -> Optional[TaskRecord]:
        """Fetch task record by unique task_id."""
        pass

    @abstractmethod
    async def get_by_context(self, context_id: str) -> List[TaskRecord]:
        """Fetch all task records associated with a context_id."""
        pass

    @abstractmethod
    async def try_acquire_lease(
        self,
        task_id: str,
        context_id: str,
        worker_id: str,
        lease_ttl_seconds: int,
    ) -> LeaseAcquireResult:
        """
        Atomically attempt to acquire the execution lease for a task.

        Returns:
            LeaseAcquireResult with acquired=True if newly locked or lease stolen from dead worker.
            If already COMPLETED, returns acquired=False with record containing the cached TaskResult.
            If EXECUTING by another live worker, returns acquired=False with reason='LOCKED'.
        """
        pass

    @abstractmethod
    async def renew_lease(
        self,
        task_id: str,
        worker_id: str,
        extend_seconds: int,
    ) -> bool:
        """Extend the lease expiration for an actively executing task."""
        pass

    @abstractmethod
    async def record_step_checkpoint(
        self,
        task_id: str,
        checkpoint: StepCheckpoint,
    ) -> bool:
        """Atomically persist a completed or failed sub-step checkpoint."""
        pass

    @abstractmethod
    async def mark_completed(
        self,
        task_id: str,
        result: TaskResult,
    ) -> bool:
        """Mark task as COMPLETED and persist final result output."""
        pass

    @abstractmethod
    async def mark_failed(
        self,
        task_id: str,
        error_message: str,
    ) -> bool:
        """Mark task as FAILED with error message."""
        pass

    @abstractmethod
    async def list_pending_or_stale(
        self,
        stale_threshold_seconds: Optional[int] = None,
    ) -> List[TaskRecord]:
        """List tasks that are PENDING or EXECUTING with an expired worker lease."""
        pass

    @abstractmethod
    async def get_cursor(self) -> Optional[str]:
        """Get last synchronized broker ledger cursor."""
        pass

    @abstractmethod
    async def set_cursor(self, cursor: str) -> None:
        """Update the synchronized broker ledger cursor."""
        pass

    @abstractmethod
    async def close(self) -> None:
        """Cleanly close database handles / connection pools."""
        pass
