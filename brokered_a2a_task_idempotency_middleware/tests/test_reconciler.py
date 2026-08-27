"""
Tests for Boot-Time Ledger Reconciler.
"""

import pytest

from inkbox_idempotency.context import IdempotentExecutionContext
from inkbox_idempotency.manager import InkboxIdempotencyManager
from inkbox_idempotency.reconciliation.reconciler import reconcile_pending_tasks
from inkbox_idempotency.schemas import TaskStatus
from inkbox_idempotency.sdk_mock.broker_simulator import InkboxBrokerSimulator
from inkbox_idempotency.sdk_mock.client import InkboxClient, create_identity
from inkbox_idempotency.storage.memory_store import InMemoryDeduplicationStore


@pytest.mark.asyncio
async def test_boot_time_reconciliation():
    store = InMemoryDeduplicationStore()
    broker = InkboxBrokerSimulator()
    identity = create_identity("agent_worker_recon", "sk_recon_key")
    client = InkboxClient(identity, broker_simulator=broker)
    manager = InkboxIdempotencyManager(store=store, inkbox_client=client)

    # 1. Broker has 2 pending tasks submitted while worker was offline
    await broker.submit_task(
        task_id="task_recon_1",
        context_id="ctx_1",
        caller_agent_id="caller",
        target_agent_id="agent_worker_recon",
        action="action_recon",
        params={"val": 10},
    )

    await broker.submit_task(
        task_id="task_recon_2",
        context_id="ctx_2",
        caller_agent_id="caller",
        target_agent_id="agent_worker_recon",
        action="action_recon",
        params={"val": 20},
    )

    executed_items = []

    async def handle_recon(ctx: IdempotentExecutionContext):
        executed_items.append(ctx.params["val"])
        return {"processed_val": ctx.params["val"] * 2}

    # 2. Worker boots up and runs reconciliation
    summary = await reconcile_pending_tasks(
        inkbox_client=client,
        idempotency_manager=manager,
        handlers={"action_recon": handle_recon},
    )

    assert summary.scanned_tasks == 2
    assert summary.resumed_tasks == 2
    assert executed_items == [10, 20]

    # Verify both tasks marked COMPLETED in broker ledger
    assert await broker.get_task_status("task_recon_1") == TaskStatus.COMPLETED
    assert await broker.get_task_status("task_recon_2") == TaskStatus.COMPLETED

    # 3. Running reconciliation again should find 0 pending tasks
    summary2 = await reconcile_pending_tasks(
        inkbox_client=client,
        idempotency_manager=manager,
        handlers={"action_recon": handle_recon},
    )
    assert summary2.scanned_tasks == 0
    assert summary2.resumed_tasks == 0
