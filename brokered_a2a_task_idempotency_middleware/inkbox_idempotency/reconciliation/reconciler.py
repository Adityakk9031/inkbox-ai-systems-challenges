"""
Boot-Time Crash Recovery and Ledger Reconciler.

Scans the Inkbox central broker ledger upon worker startup,
identifies unfinished or unacknowledged tasks, reconciles local session state,
and resumes interrupted execution without duplicate side effects.
"""

from __future__ import annotations

import logging
from typing import Any, Awaitable, Callable, Dict, Optional

from inkbox_idempotency.context import IdempotentExecutionContext
from inkbox_idempotency.manager import InkboxIdempotencyManager
from inkbox_idempotency.schemas import TaskStatus
from inkbox_idempotency.sdk_mock.client import InkboxClient

logger = logging.getLogger("inkbox.reconciliation")

HandlerType = Callable[[IdempotentExecutionContext], Awaitable[Any]]


class ReconciliationSummary:
    """Summary statistics for a boot-time reconciliation pass."""

    def __init__(self):
        self.scanned_tasks: int = 0
        self.resumed_tasks: int = 0
        self.acknowledged_cached_tasks: int = 0
        self.failed_tasks: int = 0
        self.skipped_tasks: int = 0
        self.last_cursor: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "scanned_tasks": self.scanned_tasks,
            "resumed_tasks": self.resumed_tasks,
            "acknowledged_cached_tasks": self.acknowledged_cached_tasks,
            "failed_tasks": self.failed_tasks,
            "skipped_tasks": self.skipped_tasks,
            "last_cursor": self.last_cursor,
        }


async def reconcile_pending_tasks(
    inkbox_client: InkboxClient,
    idempotency_manager: InkboxIdempotencyManager,
    handlers: Optional[Dict[str, HandlerType]] = None,
    batch_size: int = 50,
    resume_interrupted: bool = True,
) -> ReconciliationSummary:
    """
    Boot-time reconciliation routine.

    Queries the central Inkbox A2A ledger cursor API, inspects local deduplication state,
    and reconciles incomplete or unacknowledged tasks.
    """
    summary = ReconciliationSummary()
    store = idempotency_manager.store

    logger.info(f"Starting boot-time reconciliation for agent '{inkbox_client.identity.agent_id}'...")

    # Step 1: Query stored cursor position
    cursor = await store.get_cursor()
    logger.info(f"Last recorded broker ledger cursor: {cursor or 'START_OF_LEDGER'}")

    has_more = True
    while has_more:
        tasks, next_cursor = await inkbox_client.fetch_tasks_ledger(
            cursor=cursor,
            limit=batch_size,
        )

        if not tasks:
            break

        for payload in tasks:
            summary.scanned_tasks += 1
            task_id = payload.task_id
            local_record = await store.get(task_id)

            # Scenario A: Task already completed locally, but broker may need acknowledgment
            if local_record and local_record.status == TaskStatus.COMPLETED and local_record.result:
                logger.info(f"Reconciliation: Task {task_id} completed locally. Re-acknowledging broker.")
                await inkbox_client.acknowledge_task(task_id, local_record.result)
                summary.acknowledged_cached_tasks += 1
                continue

            # Scenario B: Task was interrupted mid-flight (EXECUTING with dead lease or PENDING) or new
            if resume_interrupted and handlers:
                handler = handlers.get(payload.action) or handlers.get("*")
                if not handler:
                    logger.warning(
                        f"Reconciliation: No handler found for action '{payload.action}' (task: {task_id}). Skipping."
                    )
                    summary.skipped_tasks += 1
                    continue

                try:
                    logger.info(f"Reconciliation: Safely resuming interrupted task {task_id} ('{payload.action}')...")
                    res = await idempotency_manager.handle_task(payload, handler)
                    summary.resumed_tasks += 1
                    logger.info(f"Reconciliation: Task {task_id} successfully resolved.")
                except Exception as exc:
                    logger.exception(f"Reconciliation: Error resuming task {task_id}: {exc}")
                    summary.failed_tasks += 1
            else:
                summary.skipped_tasks += 1

        if next_cursor:
            cursor = next_cursor
            await store.set_cursor(next_cursor)
            summary.last_cursor = next_cursor
        else:
            has_more = False

    logger.info(
        f"Reconciliation finished. Scanned: {summary.scanned_tasks}, "
        f"Resumed: {summary.resumed_tasks}, Acked: {summary.acknowledged_cached_tasks}, "
        f"Failed: {summary.failed_tasks}"
    )
    return summary
