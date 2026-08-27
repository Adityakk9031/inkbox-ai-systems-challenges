"""
Inkbox A2A Task Idempotency Schemas and Type Definitions.

Defines the core data contracts for Agent-to-Agent (A2A) tasks,
idempotency records, execution states, lease tokens, and ledger updates.
"""

from __future__ import annotations

import enum
import time
from typing import Any, Dict, Optional
from pydantic import BaseModel, Field


class TaskStatus(str, enum.Enum):
    """Execution state of an Inkbox A2A Task."""
    PENDING = "PENDING"
    EXECUTING = "EXECUTING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


class StepCheckpoint(BaseModel):
    """Record of an individually memoized side-effect step within a multi-step task."""
    step_name: str
    status: TaskStatus = TaskStatus.COMPLETED
    output: Optional[Any] = None
    error: Optional[str] = None
    executed_at: float = Field(default_factory=time.time)
    duration_ms: float = 0.0


class TaskPayload(BaseModel):
    """
    Standard payload delivered via Inkbox A2A webhook from the central broker.
    """
    task_id: str = Field(..., description="Unique globally brokered task identifier")
    context_id: str = Field(..., description="A2A session/conversation context identifier")
    caller_agent_id: str = Field(..., description="DID or identifier of invoking agent")
    target_agent_id: str = Field(..., description="DID or identifier of recipient agent")
    action: str = Field(..., description="Action/tool name to invoke")
    params: Dict[str, Any] = Field(default_factory=dict, description="Action arguments")
    lease_ttl_seconds: int = Field(default=30, description="Task lease duration for crash recovery")
    delivery_attempt: int = Field(default=1, description="Webhook delivery attempt number (1..N)")
    created_at: float = Field(default_factory=time.time, description="Creation timestamp in ledger")
    signature: Optional[str] = Field(default=None, description="HMAC SHA-256 broker signature")


class TaskResult(BaseModel):
    """
    Result contract acknowledged back to Inkbox ledger upon task resolution.
    """
    task_id: str
    context_id: str
    status: TaskStatus
    output: Optional[Any] = None
    error: Optional[str] = None
    completed_at: float = Field(default_factory=time.time)
    execution_time_ms: float = 0.0
    step_checkpoints: Dict[str, StepCheckpoint] = Field(default_factory=dict)
    cached: bool = Field(default=False, description="True if served from idempotency deduplication cache")


class TaskRecord(BaseModel):
    """
    Internal persistence model stored in the local Deduplication Store.
    """
    task_id: str
    context_id: str
    status: TaskStatus
    result: Optional[TaskResult] = None
    error: Optional[str] = None
    worker_id: Optional[str] = None
    lease_expires_at: Optional[float] = None
    step_checkpoints: Dict[str, StepCheckpoint] = Field(default_factory=dict)
    created_at: float = Field(default_factory=time.time)
    updated_at: float = Field(default_factory=time.time)

    def is_lease_expired(self, current_time: Optional[float] = None) -> bool:
        """Check if worker lease on this task has expired (indicating dead worker)."""
        if self.status != TaskStatus.EXECUTING:
            return False
        if self.lease_expires_at is None:
            return True
        now = current_time or time.time()
        return now > self.lease_expires_at


class LeaseAcquireResult(BaseModel):
    """Outcome of attempting to acquire/lock a task execution lease."""
    acquired: bool
    status: TaskStatus
    record: Optional[TaskRecord] = None
    reason: Optional[str] = None


class InkboxIdentity(BaseModel):
    """Identity credentials for an Inkbox Agent."""
    agent_id: str
    api_key: str
    endpoint_url: Optional[str] = None
    metadata: Dict[str, Any] = Field(default_factory=dict)


# --- Custom Exception Hierarchy ---

class IdempotencyError(Exception):
    """Base exception for all idempotency and deduplication failures."""
    pass


class TaskLockContentionError(IdempotencyError):
    """Raised when a concurrent worker is already executing the task and lock wait timed out."""
    pass


class InvalidTaskStateError(IdempotencyError):
    """Raised when attempting an illegal task transition."""
    pass


class LeaseExpiredError(IdempotencyError):
    """Raised when the worker's execution lease expired mid-flight."""
    pass
