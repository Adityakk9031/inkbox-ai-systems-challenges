"""
InkboxIdempotencyManager - Brokered A2A Task Idempotency & Ephemeral Reconnection Middleware.

Guarantees safe, idempotent task execution and state reconciliation for ephemeral worker agents.
"""

from inkbox_idempotency.context import IdempotentExecutionContext, StepContext
from inkbox_idempotency.manager import InkboxIdempotencyManager
from inkbox_idempotency.middleware.fastapi_interceptor import (
    create_inkbox_webhook_router,
    idempotent_task_webhook,
)
from inkbox_idempotency.reconciliation.reconciler import (
    ReconciliationSummary,
    reconcile_pending_tasks,
)
from inkbox_idempotency.schemas import (
    IdempotencyError,
    InkboxIdentity,
    InvalidTaskStateError,
    LeaseAcquireResult,
    LeaseExpiredError,
    StepCheckpoint,
    TaskLockContentionError,
    TaskPayload,
    TaskRecord,
    TaskResult,
    TaskStatus,
)
from inkbox_idempotency.sdk_mock.client import InkboxClient, create_identity
from inkbox_idempotency.storage.base import BaseDeduplicationStore
from inkbox_idempotency.storage.json_store import JsonFileDeduplicationStore
from inkbox_idempotency.storage.memory_store import InMemoryDeduplicationStore
from inkbox_idempotency.storage.redis_store import RedisDeduplicationStore
from inkbox_idempotency.storage.sqlite_store import SQLiteDeduplicationStore

__version__ = "1.0.0"

__all__ = [
    # Core Manager & Context
    "InkboxIdempotencyManager",
    "IdempotentExecutionContext",
    "StepContext",
    # Stores
    "BaseDeduplicationStore",
    "SQLiteDeduplicationStore",
    "JsonFileDeduplicationStore",
    "InMemoryDeduplicationStore",
    "RedisDeduplicationStore",
    # Schemas & Models
    "TaskStatus",
    "TaskPayload",
    "TaskResult",
    "TaskRecord",
    "StepCheckpoint",
    "LeaseAcquireResult",
    "InkboxIdentity",
    # Exceptions
    "IdempotencyError",
    "TaskLockContentionError",
    "InvalidTaskStateError",
    "LeaseExpiredError",
    # SDK Helpers
    "InkboxClient",
    "create_identity",
    # Middleware
    "create_inkbox_webhook_router",
    "idempotent_task_webhook",
    # Reconciliation
    "reconcile_pending_tasks",
    "ReconciliationSummary",
]
